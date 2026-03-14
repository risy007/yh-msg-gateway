package qqbot

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/allegro/bigcache/v3"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/channelmapper"
	"github.com/risy007/yh-msg-gateway/internal/natsmq"
	"github.com/risy007/yh-msg-gateway/internal/openclaw"
	"github.com/risy007/yh-msg-gateway/internal/qqbot/model"
	"github.com/tencent-connect/botgo"
	"github.com/tencent-connect/botgo/openapi"
	"github.com/tencent-connect/botgo/token"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"golang.org/x/oauth2"
)

type (
	qqbotInParams struct {
		fx.In
		Logger        *zap.Logger
		AppConfig     *config.AppConfig
		CfgMgr        *config.ConfigManager
		Ctx           context.Context
		NC            *nats.Conn
		NatsMqService *natsmq.Service
		OpenclawSvc   *openclaw.OpenclawService `optional:"true"`
		ChannelMapper *channelmapper.ChannelMapper
	}

	// QQBotService QQ机器人服务
	QQBotService struct {
		mu            sync.RWMutex
		log           *zap.Logger
		cfg           config.QQBotConfig
		ctx           context.Context
		nc            *nats.Conn
		natsMqService *natsmq.Service
		openclawSvc   *openclaw.OpenclawService
		channelMapper *channelmapper.ChannelMapper

		// botgo 相关
		apiMap         map[string]openapi.OpenAPI    // user_id -> OpenAPI
		tokenSourceMap map[string]oauth2.TokenSource // user_id -> TokenSource

		// 会话管理
		cache      *bigcache.BigCache
		sessionMap map[string]*model.SessionInfo // session_id -> SessionInfo

		// NATS micro
		micro micro.Service
	}
)

// NewQQBotService 创建QQ机器人服务
func NewQQBotService(in qqbotInParams) (*QQBotService, error) {
	log := in.Logger.With(zap.Namespace("[QQBotService]"))

	// 从配置中心获取配置
	cfgGroup, err := in.CfgMgr.GetGroup(in.AppConfig.AppName, in.AppConfig.Env, "qqbot")
	if err != nil {
		return nil, fmt.Errorf("获取qqbot配置组失败: %w", err)
	}

	var cfg config.QQBotConfig
	if err := cfgGroup.Unmarshal(&cfg); err != nil {
		log.Warn("解析qqbot配置失败，使用默认配置", zap.Error(err))
		cfg = getDefaultConfig()
	}

	if !cfg.Enabled {
		log.Info("QQBot服务未启用")
		return &QQBotService{cfg: cfg, log: log}, nil
	}

	// 设置默认值
	if cfg.WebhookPath == "" {
		cfg.WebhookPath = "/qqbot"
	}
	if cfg.SessionPrefix == "" {
		cfg.SessionPrefix = "qqbot"
	}
	if cfg.MicroServiceName == "" {
		cfg.MicroServiceName = "qqbot"
	}
	if cfg.MicroVersion == "" {
		cfg.MicroVersion = "1.0.0"
	}
	if cfg.AckMessage == "" {
		cfg.AckMessage = "我已经收到了您发来的消息，正抓紧时间处理，等有结果了再报告您！"
	}
	if cfg.TimeoutMessage == "" {
		cfg.TimeoutMessage = "后端执行任务超时了，请稍后重试或联系管理员。"
	}
	if cfg.UnknownCmdMsg == "" {
		cfg.UnknownCmdMsg = "抱歉，我不理解您的指令。"
	}

	// 初始化缓存
	cacheCfg := bigcache.DefaultConfig(30 * time.Minute)
	cache, err := bigcache.New(in.Ctx, cacheCfg)
	if err != nil {
		return nil, fmt.Errorf("初始化BigCache失败: %w", err)
	}

	service := &QQBotService{
		log:            log,
		cfg:            cfg,
		ctx:            in.Ctx,
		nc:             in.NC,
		natsMqService:  in.NatsMqService,
		openclawSvc:    in.OpenclawSvc,
		channelMapper:  in.ChannelMapper,
		apiMap:         make(map[string]openapi.OpenAPI),
		tokenSourceMap: make(map[string]oauth2.TokenSource),
		cache:          cache,
		sessionMap:     make(map[string]*model.SessionInfo),
	}

	// 初始化所有用户配置的机器人
	if err := service.initBots(); err != nil {
		return nil, fmt.Errorf("初始化QQ机器人失败: %w", err)
	}

	// 监听配置变更
	cfgGroup.OnChange(func() {
		log.Info("QQBot配置已更新，正在应用变更...")
		var newCfg config.QQBotConfig
		if err := cfgGroup.Unmarshal(&newCfg); err != nil {
			log.Error("解析新QQBot配置失败", zap.Error(err))
			return
		}
		service.mu.Lock()
		service.cfg = newCfg
		service.mu.Unlock()

		// 重新初始化bots
		if err := service.initBots(); err != nil {
			log.Error("重新初始化QQ机器人失败", zap.Error(err))
		}
	})

	log.Info("QQBot服务初始化完成",
		zap.Bool("enabled", cfg.Enabled),
		zap.Bool("enable_micro", cfg.EnableMicro),
		zap.Bool("enable_openclaw", cfg.EnableOpenClaw),
		zap.Bool("session_shared", cfg.SessionShared),
		zap.Int("user_count", len(cfg.Users)))

	return service, nil
}

// getDefaultConfig 返回默认配置
func getDefaultConfig() config.QQBotConfig {
	return config.QQBotConfig{
		Enabled:          false,
		WebhookPath:      "/qqbot",
		SessionPrefix:    "qqbot",
		MicroServiceName: "qqbot",
		MicroVersion:     "1.0.0",
		AckMessage:       "我已经收到了您发来的消息，正抓紧时间处理，等有结果了再报告您！",
		TimeoutMessage:   "后端执行任务超时了，请稍后重试或联系管理员。",
		UnknownCmdMsg:    "抱歉，我不理解您的指令。",
	}
}

// initBots 初始化所有用户配置的机器人
func (s *QQBotService) initBots() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 清空现有配置 - token刷新会在context取消时自动停止
	s.apiMap = make(map[string]openapi.OpenAPI)
	s.tokenSourceMap = make(map[string]oauth2.TokenSource)

	// 如果有全局配置，使用全局配置作为default
	if s.cfg.AppID != "" && s.cfg.AppSecret != "" {
		if err := s.initBot("default", s.cfg.AppID, s.cfg.AppSecret, s.cfg.Token); err != nil {
			s.log.Error("初始化默认QQBot失败", zap.Error(err))
		}
	}

	// 初始化每个用户的机器人
	for _, userCfg := range s.cfg.Users {
		if !userCfg.Enabled {
			continue
		}
		if err := s.initBot(userCfg.UserID, userCfg.AppID, userCfg.AppSecret, userCfg.Token); err != nil {
			s.log.Error("初始化用户QQBot失败",
				zap.String("user_id", userCfg.UserID),
				zap.Error(err))
		}
	}

	return nil
}

// initBot 初始化单个机器人
func (s *QQBotService) initBot(userID, appID, appSecret, tokenStr string) error {
	if appID == "" || appSecret == "" {
		return fmt.Errorf("app_id或app_secret为空")
	}

	// 创建token source
	cred := &token.QQBotCredentials{
		AppID:     appID,
		AppSecret: appSecret,
	}
	ts := token.NewQQBotTokenSource(cred)

	// 启动自动刷新access token协程
	if err := token.StartRefreshAccessToken(s.ctx, ts); err != nil {
		return fmt.Errorf("启动token刷新失败: %w", err)
	}

	// 初始化openapi
	api := botgo.NewOpenAPI(appID, ts).WithTimeout(10 * time.Second)

	s.apiMap[userID] = api
	s.tokenSourceMap[userID] = ts

	s.log.Info("QQBot初始化成功",
		zap.String("user_id", userID),
		zap.String("app_id", appID))

	return nil
}

// Start 启动服务
func (s *QQBotService) Start() error {
	if !s.cfg.Enabled {
		s.log.Info("QQBot服务未启用，跳过启动")
		return nil
	}

	s.log.Info("启动QQBot服务")

	// 如果启用了NATS micro，注册端点
	if s.cfg.EnableMicro && s.nc != nil {
		if err := s.registerMicroService(); err != nil {
			s.log.Error("注册NATS micro服务失败", zap.Error(err))
			return err
		}
	}

	return nil
}

// Stop 停止服务
func (s *QQBotService) Stop() error {
	s.log.Info("停止QQBot服务")

	// token source的刷新协程会在context取消时自动停止
	// 停止micro服务
	if s.micro != nil {
		return s.micro.Stop()
	}

	return nil
}

// GetConfig 获取配置
func (s *QQBotService) GetConfig() config.QQBotConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg
}

// GetWebhookPath 获取webhook路径
func (s *QQBotService) GetWebhookPath() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg.WebhookPath
}

// GetAPI 获取指定用户的API客户端
func (s *QQBotService) GetAPI(userID string) (openapi.OpenAPI, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// 先尝试获取指定用户的API
	if api, ok := s.apiMap[userID]; ok {
		return api, true
	}

	// 尝试获取default
	if api, ok := s.apiMap["default"]; ok {
		return api, true
	}

	return nil, false
}

// GetUserConfig 获取用户配置
func (s *QQBotService) GetUserConfig(userID string) (config.QQBotUserConfig, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for _, user := range s.cfg.Users {
		if user.UserID == userID {
			return user, true
		}
	}

	return config.QQBotUserConfig{}, false
}

// GetOpenClawBotID 获取用户对应的OpenClaw Bot ID
// channelUserID 是渠道用户ID（QQ用户ID）
func (s *QQBotService) GetOpenClawBotID(channelUserID string) (string, bool) {
	if s.channelMapper == nil {
		return "", false
	}
	return s.channelMapper.GetOpenClawBotID("qq", channelUserID)
}
