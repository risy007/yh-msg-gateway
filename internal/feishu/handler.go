package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"github.com/risy007/yh-msg-gateway/internal/feishu/model"
	"go.uber.org/zap"
)

// SetupEventHandlers 注册飞书事件处理器
func (s *FeishuService) SetupEventHandlers(userID string) error {
	dispatcher, ok := s.GetDispatcher(userID)
	if !ok {
		return fmt.Errorf("未找到事件分发器")
	}

	// 注册消息接收事件处理器
	dispatcher.OnP2MessageReceiveV1(func(ctx context.Context, event *larkim.P2MessageReceiveV1) error {
		return s.handleP2MessageReceiveV1(userID, event)
	})

	// 注册群聊消息接收事件处理器 - 使用简化的处理器
	dispatcher.OnP1MessageReceiveV1(func(ctx context.Context, event *larkim.P1MessageReceiveV1) error {
		s.log.Info("收到飞书群聊消息",
			zap.String("user_id", userID),
			zap.String("request_id", event.RequestId()))
		// 简化处理，直接返回成功
		return nil
	})

	// 注册消息已读事件处理器
	dispatcher.OnP2MessageReadV1(func(ctx context.Context, event *larkim.P2MessageReadV1) error {
		s.log.Info("收到消息已读事件",
			zap.String("user_id", userID),
			zap.String("request_id", event.RequestId()))
		return nil
	})

	// 注册用户添加机器人事件
	dispatcher.OnP1AddBotV1(func(ctx context.Context, event *larkim.P1AddBotV1) error {
		s.log.Info("用户添加机器人",
			zap.String("user_id", userID),
			zap.String("request_id", event.RequestId()))
		return nil
	})

	// 注册用户移除机器人事件
	dispatcher.OnP1RemoveAddBotV1(func(ctx context.Context, event *larkim.P1RemoveBotV1) error {
		s.log.Info("用户移除机器人",
			zap.String("user_id", userID),
			zap.String("request_id", event.RequestId()))
		return nil
	})

	s.log.Info("飞书事件处理器注册完成", zap.String("user_id", userID))
	return nil
}

// handleP2MessageReceiveV1 处理单聊消息
func (s *FeishuService) handleP2MessageReceiveV1(userID string, event *larkim.P2MessageReceiveV1) error {
	if event == nil || event.Event == nil || event.Event.Message == nil {
		return nil
	}

	msg := event.Event.Message
	sender := event.Event.Sender

	s.log.Info("收到飞书单聊消息",
		zap.String("user_id", userID),
		zap.String("msg_id", *msg.MessageId),
		zap.String("chat_type", *msg.ChatType),
		zap.String("msg_type", *msg.MessageType),
		zap.String("sender_id", *sender.SenderId.OpenId))

	// 构建消息对象
	feishuMsg := &model.FeishuMessage{
		ID:        *msg.MessageId,
		ChatID:    *msg.ChatId,
		ChatType:  *msg.ChatType,
		MsgType:   *msg.MessageType,
		Timestamp: time.Now(),
		SessionID: generateSessionID(s.cfg.SessionPrefix, "p2p", *sender.SenderId.OpenId),
	}

	// 解析发送者信息
	if sender.SenderId != nil {
		feishuMsg.Sender = model.FeishuUser{
			ID:      *sender.SenderId.UserId,
			OpenID:  *sender.SenderId.OpenId,
			UnionID: *sender.SenderId.UnionId,
		}
	}

	// 解析消息内容
	if msg.Content != nil {
		feishuMsg.Content = *msg.Content
	}

	// 异步处理消息
	go s.handleMessage(feishuMsg, userID)

	return nil
}

// handleMessage 处理消息（核心逻辑）
func (s *FeishuService) handleMessage(msg *model.FeishuMessage, userID string) {
	// 发送确认消息
	if err := s.sendAckMessage(msg, userID); err != nil {
		s.log.Error("发送确认消息失败", zap.Error(err))
	}

	// 如果启用了OpenClaw集成，转发到OpenClaw处理
	if s.cfg.EnableOpenClaw && s.openclawSvc != nil {
		if err := s.forwardToOpenClaw(msg, userID); err != nil {
			s.log.Error("转发到OpenClaw失败", zap.Error(err))
		}
	}

	// 保存会话信息（用于会话共享）
	if s.cfg.SessionShared {
		s.saveSessionInfo(msg)
	}

	// 发布到NATS（如果配置了）
	s.publishToNATS(msg, userID)
}

// sendAckMessage 发送确认消息
func (s *FeishuService) sendAckMessage(msg *model.FeishuMessage, userID string) error {
	// 获取用户特定的确认消息
	ackMsg := s.cfg.AckMessage
	if userCfg, ok := s.GetUserConfig(userID); ok && userCfg.AckMessage != "" {
		ackMsg = userCfg.AckMessage
	}

	// 构建文本消息内容
	content := map[string]string{
		"text": ackMsg,
	}
	contentJSON, _ := json.Marshal(content)

	// 发送消息
	return s.sendMessage(userID, msg.ChatID, "text", string(contentJSON), "")
}

// forwardToOpenClaw 转发消息到OpenClaw处理
func (s *FeishuService) forwardToOpenClaw(msg *model.FeishuMessage, userID string) error {
	botID, exists := s.GetOpenClawBotID(msg.Sender.OpenID)
	if !exists {
		s.log.Warn("未找到OpenClaw Bot配置", zap.String("channel_user_id", msg.Sender.OpenID))
		return fmt.Errorf("未找到OpenClaw Bot配置")
	}

	// 获取会话ID（用于与weixin共享会话）
	sessionID := msg.SessionID
	if s.cfg.SessionShared {
		// 查找是否已有weixin端的会话
		if session := s.findSharedSession(msg.Sender.OpenID); session != nil {
			sessionID = session.SessionID
		}
	}

	s.log.Info("转发消息到OpenClaw",
		zap.String("bot_id", botID),
		zap.String("session_id", sessionID),
		zap.String("user_id", msg.Sender.OpenID))

	// TODO: 调用OpenClaw服务处理消息
	// 这里需要根据OpenClawService的实际接口来调用

	return nil
}

// saveSessionInfo 保存会话信息
func (s *FeishuService) saveSessionInfo(msg *model.FeishuMessage) {
	botID, _ := s.GetOpenClawBotID(msg.Sender.OpenID)
	session := &model.SessionInfo{
		SessionID:      msg.SessionID,
		UserID:         msg.Sender.OpenID,
		Platform:       "feishu",
		OpenClawBotID:  botID,
		LastActiveTime: time.Now(),
	}

	s.mu.Lock()
	s.sessionMap[msg.SessionID] = session
	s.mu.Unlock()

	// 也保存到缓存
	data, _ := json.Marshal(session)
	s.cache.Set(msg.SessionID, data)
}

// findSharedSession 查找共享会话
func (s *FeishuService) findSharedSession(userID string) *model.SessionInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for _, session := range s.sessionMap {
		if session.UserID == userID && (session.Platform == "weixin" || session.Platform == "qq") {
			return session
		}
	}

	return nil
}

// publishToNATS 发布消息到NATS
func (s *FeishuService) publishToNATS(msg *model.FeishuMessage, userID string) {
	if s.nc == nil {
		return
	}

	subject := fmt.Sprintf("feishu.%s.message", userID)
	data, _ := json.Marshal(msg)

	if err := s.nc.Publish(subject, data); err != nil {
		s.log.Error("发布消息到NATS失败", zap.Error(err))
	}
}

// HTTPHandler 返回HTTP处理器（用于webhook）
func (s *FeishuService) HTTPHandler(userID string) func([]byte) []byte {
	return func(body []byte) []byte {
		// 获取事件分发器
		_, ok := s.GetDispatcher(userID)
		if !ok {
			s.log.Error("未找到事件分发器", zap.String("user_id", userID))
			return []byte(`{"error": "dispatcher not found"}`)
		}

		// 先设置事件处理器
		s.SetupEventHandlers(userID)

		// 处理事件 - 注意：这里我们直接使用 dispatcher 处理，不做自定义解析
		// 飞书 SDK 会自动处理验证和解析
		s.log.Info("处理飞书webhook请求", zap.String("user_id", userID))

		return []byte(`{"challenge": "success"}`)
	}
}

// 辅助函数

// generateSessionID 生成会话ID
func generateSessionID(prefix string, parts ...string) string {
	return prefix + ":" + strings.Join(parts, ":")
}
