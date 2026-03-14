package prtg

import (
	"context"
	"encoding/json" // 导入 encoding/json 包，用于 JSON 数据的编解码
	"fmt"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/weixin"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"reflect"
	"strings"
	"sync"
)

type (
	prtgInParams struct {
		fx.In
		AppConfig *config.AppConfig
		CfgMgr    *config.ConfigManager
		Logger    *zap.Logger
		Nc        *nats.Conn
		Ctx       context.Context
		WeixinSvc *weixin.Service
	}

	Service struct {
		mu        sync.RWMutex
		cfg       *config.PrtgConfig
		log       *zap.SugaredLogger
		nc        *nats.Conn
		micro     micro.Service
		ctx       context.Context
		weixinSvc *weixin.Service
	}

	AlertMessage struct {
		EventTime     string `json:"event_time" desc:"事件发生时间"`
		Action        string `json:"action" desc:"告警动作"`
		ProbeDevice   string `json:"probe_device" desc:"探针设备"`
		DeviceGroup   string `json:"device_group" desc:"设备群组"`
		Node          string `json:"node" desc:"节点设备"`
		SensorName    string `json:"sensor_name" desc:"探针名称"`
		CurrentStatus string `json:"current_status" desc:"当前状态"`
		DownTime      string `json:"down_time" desc:"停机时间"`
		AttachedMsg   string `json:"attached_msg" desc:"附加信息"`
		SensorID      string `json:"sensor_id" desc:"探针ID"`
	}
)

// NewService 创建并返回一个新的 Service 实例
// cfg: 应用程序配置，用于初始化 Service
func NewService(in prtgInParams) (*Service, error) {
	log := in.Logger.With(zap.Namespace("[PrtgAlert]")).Sugar()
	prtgCfgGroup, err := in.CfgMgr.GetGroup(in.AppConfig.AppName, in.AppConfig.Env, "prtg")
	if err != nil {
		return nil, fmt.Errorf("获取 PRTG 配置组失败: %w", err)
	}

	// 反序列化到结构体
	var conf config.PrtgConfig
	if err := prtgCfgGroup.Unmarshal(&conf); err != nil {
		log.Warn("解析配置失败", zap.Error(err))
	}

	service := &Service{
		cfg:       &conf,
		log:       log,
		nc:        in.Nc,
		ctx:       in.Ctx,
		weixinSvc: in.WeixinSvc,
	}

	// 监听配置变更
	prtgCfgGroup.OnChange(func() {
		log.Info("PRTG 配置已更新，正在应用变更...")
		var newConf config.PrtgConfig
		if err := prtgCfgGroup.Unmarshal(&newConf); err != nil {
			log.Error("解析新 PRTG 配置失败", zap.Error(err))
			return
		}

		service.mu.Lock()
		oldSubject := service.cfg.Subject
		service.cfg = &newConf
		service.mu.Unlock()

		if oldSubject != newConf.Subject {
			log.Info("PRTG Subject 变更，正在重新启动 micro service...", zap.String("old", oldSubject), zap.String("new", newConf.Subject))
			_ = service.Stop()
			err := service.Start()
			if err != nil {
				log.Error("重启 PRTG micro service 失败", zap.Error(err))
			} else {
				log.Info("PRTG micro service 重启成功")
			}
		} else {
			log.Info("PRTG 配置已更新 (Subject 未变更)")
		}
	})

	return service, nil
}

func (s *Service) Start() error {
	s.log.Info("[NewService] 即将创建 micro service")

	s.mu.RLock()
	nc := s.nc
	subject := s.cfg.Subject
	s.mu.RUnlock()

	// 创建 NATS micro service
	svr, err := micro.AddService(nc, micro.Config{
		Name:        "PRTGAlertToWexinWebhookService",
		Version:     "25.12.28",
		Description: "PRTG告警消息转发至企业微信服务",
	})
	if err != nil {
		s.log.Errorf("创建 micro service 失败: %v", err)
		return err
	}

	var microGrp, microEndpoiont string
	lastDot := strings.LastIndex(subject, ".")
	if lastDot == -1 {
		s.log.Warnf("系统配置不包含结构化设计, subject: %s", subject)
		microGrp = subject
		microEndpoiont = subject
	} else {
		microGrp = subject[:lastDot]
		microEndpoiont = subject[lastDot+1:]
	}

	alertgrp := svr.AddGroup(microGrp)
	// 添加 Endpoint
	err = alertgrp.AddEndpoint(microEndpoiont, micro.HandlerFunc(s.HandleAlert))
	if err != nil {
		s.log.Errorf("添加 endpoint 失败: %v", err)
		svr.Stop()
		return err
	}

	s.log.Info("NATS micro service 创建成功")
	s.mu.Lock()
	s.micro = svr
	s.mu.Unlock()

	return nil
}
func (s *Service) Stop() error {
	s.mu.RLock()
	ms := s.micro
	s.mu.RUnlock()
	if ms == nil {
		return nil
	}
	return ms.Stop()
}

// HandleAlert 处理告警消息（micro 的 Handler）
func (s *Service) HandleAlert(req micro.Request) {
	s.log.Infof("收到告警消息, subject: %s", req.Subject())

	// 解析消息
	var alertMsg AlertMessage
	if err := json.Unmarshal(req.Data(), &alertMsg); err != nil {
		s.log.Errorf("解析消息失败: %v", err)
		req.Error("400", "Invalid JSON", nil)
		return
	}

	// 处理业务逻辑
	s.processAlert(&alertMsg)

	// 响应成功
	req.Respond([]byte(`{"status":"ok"}`))
}

// processAlert 处理告警
func (s *Service) processAlert(msg *AlertMessage) {
	var sb strings.Builder
	sb.WriteString("【PRTG 企业微信通知】\n")

	val := reflect.ValueOf(*msg)
	typ := val.Type()

	// 遍历结构体字段
	for i := 0; i < val.NumField(); i++ {
		field := val.Field(i)
		fieldTyp := typ.Field(i)
		descTag := fieldTyp.Tag.Get("desc")

		if descTag != "" {
			sb.WriteString(fmt.Sprintf("【%s】：%v\n", descTag, field.Interface()))
		}
	}

	// 发送到微信
	content := map[string]string{
		"content": sb.String(),
	}

	wxMsg := weixin.WHTxMessage{
		MsgType: "text",
		Content: content,
	}

	s.sendWXWHMsg(&wxMsg)
}

/*
func (s *Service) OnRxMessage(msg *AlertMessage) {
	sb := strings.Builder{}
	sb.WriteString("【PTRG 企业微信通知】\n")

	val := reflect.ValueOf(*msg)
	typ := val.Type()

	// 遍历结构体字段
	for i := 0; i < val.NumField(); i++ {
		field := val.Field(i)
		fieldTyp := typ.Field(i)

		// 获取字段值
		fieldValue := field.Interface()

		// 获取字段的标签
		descTag := fieldTyp.Tag.Get("desc")

		sb.WriteString(fmt.Sprintf("【%s】：%s\n", descTag, fieldValue))
		// 打印字段信息
	}

	var content = make(map[string]string)
	content["content"] = sb.String()

	txMsg := weixin.WHTxMessage{
		MsgType: "text",
		Content: content,
	}
	s.txWHMsgChan <- &txMsg
}
*/

func (s *Service) sendWXWHMsg(msg *weixin.WHTxMessage) {
	if s.weixinSvc == nil {
		s.log.Error("[SendWXWHMsg] 无法发送消息：weixinSvc 未初始化")
		return
	}

	err := s.weixinSvc.SendWebHookMessage(msg)
	if err != nil {
		s.log.Errorf("[SendWXWHMsg] 发送 WebHookMessage 错误: %v", err)
		return
	}
	s.log.Info("[SendWXWHMsg] 发送 WebHookMessage 成功")
}
