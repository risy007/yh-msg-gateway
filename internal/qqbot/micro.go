package qqbot

import (
	"encoding/json"
	"fmt"

	"github.com/nats-io/nats.go/micro"
	"github.com/risy007/yh-msg-gateway/internal/qqbot/model"
	"go.uber.org/zap"
)

// registerMicroService 注册NATS micro服务
func (s *QQBotService) registerMicroService() error {
	s.log.Info("注册NATS micro服务", zap.String("name", s.cfg.MicroServiceName))

	srv, err := micro.AddService(s.nc, micro.Config{
		Name:        s.cfg.MicroServiceName,
		Version:     s.cfg.MicroVersion,
		Description: s.cfg.MicroDescription,
	})
	if err != nil {
		return fmt.Errorf("创建micro service失败: %w", err)
	}

	s.micro = srv

	// 注册端点
	grp := srv.AddGroup("qqbot")

	// 消息发送端点
	grp.AddEndpoint("msg.send", micro.HandlerFunc(s.HandleSendMessage))
	grp.AddEndpoint("msg.send_c2c", micro.HandlerFunc(s.HandleSendC2CMessage))
	grp.AddEndpoint("msg.send_group", micro.HandlerFunc(s.HandleSendGroupMessage))
	grp.AddEndpoint("msg.send_channel", micro.HandlerFunc(s.HandleSendChannelMessage))

	// 信息查询端点
	grp.AddEndpoint("bot.info", micro.HandlerFunc(s.HandleGetBotInfo))
	grp.AddEndpoint("guild.list", micro.HandlerFunc(s.HandleListGuilds))
	grp.AddEndpoint("channel.list", micro.HandlerFunc(s.HandleListChannels))
	grp.AddEndpoint("member.list", micro.HandlerFunc(s.HandleListMembers))

	s.log.Info("NATS micro服务注册成功")
	return nil
}

// HandleSendMessage 处理发送消息请求
func (s *QQBotService) HandleSendMessage(req micro.Request) {
	var msg model.QQTxMessage
	if err := json.Unmarshal(req.Data(), &msg); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if err := s.SendMessage(&msg); err != nil {
		s.log.Error("发送消息失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(model.Response{Code: 0, Message: "success"})
}

// HandleSendC2CMessage 处理发送C2C消息请求
func (s *QQBotService) HandleSendC2CMessage(req micro.Request) {
	var params struct {
		UserID  string `json:"user_id"`
		OpenID  string `json:"open_id"`
		Content string `json:"content"`
		MsgID   string `json:"msg_id,omitempty"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if err := s.sendC2CMessage(params.UserID, params.OpenID, params.Content, params.MsgID); err != nil {
		s.log.Error("发送C2C消息失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(model.Response{Code: 0, Message: "success"})
}

// HandleSendGroupMessage 处理发送群消息请求
func (s *QQBotService) HandleSendGroupMessage(req micro.Request) {
	var params struct {
		UserID  string `json:"user_id"`
		GroupID string `json:"group_id"`
		Content string `json:"content"`
		MsgID   string `json:"msg_id,omitempty"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if err := s.sendGroupMessage(params.UserID, params.GroupID, params.Content, params.MsgID); err != nil {
		s.log.Error("发送群消息失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(model.Response{Code: 0, Message: "success"})
}

// HandleSendChannelMessage 处理发送频道消息请求
func (s *QQBotService) HandleSendChannelMessage(req micro.Request) {
	var params struct {
		UserID    string `json:"user_id"`
		ChannelID string `json:"channel_id"`
		Content   string `json:"content"`
		MsgID     string `json:"msg_id,omitempty"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if err := s.sendChannelMessage(params.UserID, params.ChannelID, params.Content, params.MsgID); err != nil {
		s.log.Error("发送频道消息失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(model.Response{Code: 0, Message: "success"})
}

// HandleGetBotInfo 处理获取机器人信息请求
func (s *QQBotService) HandleGetBotInfo(req micro.Request) {
	botInfo := model.BotInfo{
		AppID:     s.cfg.AppID,
		Username:  "QQBot",
		BotStatus: 1,
	}
	req.RespondJSON(model.Response{Code: 0, Data: botInfo})
}

// HandleListGuilds 处理列出频道请求
func (s *QQBotService) HandleListGuilds(req micro.Request) {
	// TODO: 实现频道列表查询
	req.RespondJSON(model.Response{Code: 0, Data: []model.GuildInfo{}})
}

// HandleListChannels 处理列出子频道请求
func (s *QQBotService) HandleListChannels(req micro.Request) {
	var params struct {
		GuildID string `json:"guild_id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	// TODO: 实现子频道列表查询
	req.RespondJSON(model.Response{Code: 0, Data: []model.ChannelInfo{}})
}

// HandleListMembers 处理列出成员请求
func (s *QQBotService) HandleListMembers(req micro.Request) {
	var params struct {
		GuildID string `json:"guild_id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	// TODO: 实现成员列表查询
	req.RespondJSON(model.Response{Code: 0, Data: []model.MemberInfo{}})
}
