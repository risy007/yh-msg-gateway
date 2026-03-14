package qqbot

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/qqbot/model"
	"github.com/tencent-connect/botgo/dto"
	"github.com/tencent-connect/botgo/event"
	"go.uber.org/zap"
)

// SetupEventHandlers 注册botgo事件处理器
func (s *QQBotService) SetupEventHandlers(appID string) error {
	// 注册C2C消息处理器
	_ = event.RegisterHandlers(
		C2CMessageEventHandler(s, appID),
		GroupAtMessageEventHandler(s, appID),
		GroupMessageEventHandler(s, appID),
		ChannelMessageEventHandler(s, appID),
		ChannelAtMessageEventHandler(s, appID),
		DirectMessageEventHandler(s, appID),
		MessageReactionEventHandler(s, appID),
		MessageAuditEventHandler(s, appID),
	)

	return nil
}

// C2CMessageEventHandler C2C消息处理器（单聊）
func C2CMessageEventHandler(s *QQBotService, appID string) event.C2CMessageEventHandler {
	return func(event *dto.WSPayload, data *dto.WSC2CMessageData) error {
		if data == nil {
			return nil
		}

		userID := getUserIDFromAppID(appID, s.cfg.Users)
		s.log.Info("收到C2C消息",
			zap.String("app_id", appID),
			zap.String("user_id", userID),
			zap.String("from_user", data.Author.ID),
			zap.String("content", data.Content))

		// 构建消息对象
		msg := &model.QQMessage{
			ID:          data.ID,
			Author:      model.QQUser{ID: data.Author.ID},
			Content:     data.Content,
			Timestamp:   time.Now(),
			MessageType: "c2c",
			SessionID:   generateSessionID(s.cfg.SessionPrefix, "c2c", data.Author.ID),
		}

		// 处理附件
		if len(data.Attachments) > 0 {
			msg.Attachments = convertAttachments(data.Attachments)
		}

		// 异步处理消息
		go s.handleMessage(msg, userID)

		return nil
	}
}

// GroupAtMessageEventHandler 群聊@消息处理器
func GroupAtMessageEventHandler(s *QQBotService, appID string) event.GroupATMessageEventHandler {
	return func(event *dto.WSPayload, data *dto.WSGroupATMessageData) error {
		if data == nil {
			return nil
		}

		userID := getUserIDFromAppID(appID, s.cfg.Users)
		s.log.Info("收到群@消息",
			zap.String("app_id", appID),
			zap.String("user_id", userID),
			zap.String("group_id", data.GroupID),
			zap.String("content", data.Content))

		msg := &model.QQMessage{
			ID:          data.ID,
			Author:      model.QQUser{ID: data.Author.ID},
			Content:     data.Content,
			Timestamp:   time.Now(),
			MessageType: "group",
			SessionID:   generateSessionID(s.cfg.SessionPrefix, "group", data.GroupID, data.Author.ID),
		}

		if len(data.Attachments) > 0 {
			msg.Attachments = convertAttachments(data.Attachments)
		}

		go s.handleMessage(msg, userID)
		return nil
	}
}

// GroupMessageEventHandler 群聊消息处理器（使用ATMessageEventHandler）
func GroupMessageEventHandler(s *QQBotService, appID string) event.ATMessageEventHandler {
	return func(event *dto.WSPayload, data *dto.WSATMessageData) error {
		if data == nil {
			return nil
		}

		userID := getUserIDFromAppID(appID, s.cfg.Users)
		s.log.Info("收到群消息",
			zap.String("app_id", appID),
			zap.String("group_id", data.GroupID),
			zap.String("content", data.Content))

		msg := &model.QQMessage{
			ID:          data.ID,
			Author:      model.QQUser{ID: data.Author.ID},
			Content:     data.Content,
			Timestamp:   time.Now(),
			MessageType: "group",
			SessionID:   generateSessionID(s.cfg.SessionPrefix, "group", data.GroupID, data.Author.ID),
		}

		go s.handleMessage(msg, userID)
		return nil
	}
}

// ChannelMessageEventHandler 频道消息处理器
func ChannelMessageEventHandler(s *QQBotService, appID string) event.MessageEventHandler {
	return func(event *dto.WSPayload, data *dto.WSMessageData) error {
		if data == nil {
			return nil
		}

		userID := getUserIDFromAppID(appID, s.cfg.Users)
		s.log.Info("收到频道消息",
			zap.String("app_id", appID),
			zap.String("channel_id", data.ChannelID),
			zap.String("guild_id", data.GuildID),
			zap.String("content", data.Content))

		msg := &model.QQMessage{
			ID:          data.ID,
			ChannelID:   data.ChannelID,
			GuildID:     data.GuildID,
			Author:      model.QQUser{ID: data.Author.ID},
			Content:     data.Content,
			Timestamp:   time.Now(),
			MessageType: "guild",
			SessionID:   generateSessionID(s.cfg.SessionPrefix, "guild", data.GuildID, data.Author.ID),
		}

		if len(data.Attachments) > 0 {
			msg.Attachments = convertAttachments(data.Attachments)
		}

		go s.handleMessage(msg, userID)
		return nil
	}
}

// ChannelAtMessageEventHandler 频道@消息处理器
func ChannelAtMessageEventHandler(s *QQBotService, appID string) event.ATMessageEventHandler {
	return func(event *dto.WSPayload, data *dto.WSATMessageData) error {
		if data == nil {
			return nil
		}

		userID := getUserIDFromAppID(appID, s.cfg.Users)
		s.log.Info("收到频道@消息",
			zap.String("app_id", appID),
			zap.String("channel_id", data.ChannelID),
			zap.String("content", data.Content))

		msg := &model.QQMessage{
			ID:          data.ID,
			ChannelID:   data.ChannelID,
			GuildID:     data.GuildID,
			Author:      model.QQUser{ID: data.Author.ID},
			Content:     data.Content,
			Timestamp:   time.Now(),
			MessageType: "guild",
			SessionID:   generateSessionID(s.cfg.SessionPrefix, "guild", data.GuildID, data.Author.ID),
		}

		if len(data.Attachments) > 0 {
			msg.Attachments = convertAttachments(data.Attachments)
		}

		go s.handleMessage(msg, userID)
		return nil
	}
}

// DirectMessageEventHandler 私信消息处理器
func DirectMessageEventHandler(s *QQBotService, appID string) event.DirectMessageEventHandler {
	return func(event *dto.WSPayload, data *dto.WSDirectMessageData) error {
		if data == nil {
			return nil
		}

		userID := getUserIDFromAppID(appID, s.cfg.Users)
		s.log.Info("收到私信消息",
			zap.String("app_id", appID),
			zap.String("guild_id", data.GuildID),
			zap.String("content", data.Content))

		msg := &model.QQMessage{
			ID:          data.ID,
			GuildID:     data.GuildID,
			Author:      model.QQUser{ID: data.Author.ID},
			Content:     data.Content,
			Timestamp:   time.Now(),
			MessageType: "direct",
			SessionID:   generateSessionID(s.cfg.SessionPrefix, "direct", data.GuildID, data.Author.ID),
		}

		if len(data.Attachments) > 0 {
			msg.Attachments = convertAttachments(data.Attachments)
		}

		go s.handleMessage(msg, userID)
		return nil
	}
}

// MessageReactionEventHandler 表情表态事件处理器
func MessageReactionEventHandler(s *QQBotService, appID string) event.MessageReactionEventHandler {
	return func(event *dto.WSPayload, data *dto.WSMessageReactionData) error {
		s.log.Info("收到表情表态事件",
			zap.String("app_id", appID),
			zap.String("channel_id", data.ChannelID),
			zap.String("message_id", data.Target.ID))
		return nil
	}
}

// MessageAuditEventHandler 消息审核事件处理器
func MessageAuditEventHandler(s *QQBotService, appID string) event.MessageAuditEventHandler {
	return func(event *dto.WSPayload, data *dto.WSMessageAuditData) error {
		s.log.Info("收到消息审核事件",
			zap.String("app_id", appID),
			zap.String("audit_id", data.AuditID),
			zap.String("message_id", data.MessageID),
			zap.String("audit_id", data.AuditID))
		return nil
	}
}

// handleMessage 处理消息（核心逻辑）
func (s *QQBotService) handleMessage(msg *model.QQMessage, userID string) {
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
func (s *QQBotService) sendAckMessage(msg *model.QQMessage, userID string) error {
	// 获取用户特定的确认消息
	ackMsg := s.cfg.AckMessage
	if userCfg, ok := s.GetUserConfig(userID); ok && userCfg.AckMessage != "" {
		ackMsg = userCfg.AckMessage
	}

	// 根据消息类型选择发送方式
	if msg.MessageType == "c2c" {
		return s.sendC2CMessage(userID, msg.Author.ID, ackMsg, "")
	} else if msg.MessageType == "group" {
		// 群聊中可以选择不发送确认消息，或者使用不同的逻辑
		return nil
	} else if msg.ChannelID != "" {
		return s.sendChannelMessage(userID, msg.ChannelID, ackMsg, "")
	}

	return nil
}

// forwardToOpenClaw 转发消息到OpenClaw处理
func (s *QQBotService) forwardToOpenClaw(msg *model.QQMessage, userID string) error {
	botID, exists := s.GetOpenClawBotID(msg.Author.ID)
	if !exists {
		s.log.Warn("未找到OpenClaw Bot配置", zap.String("channel_user_id", msg.Author.ID))
		return fmt.Errorf("未找到OpenClaw Bot配置")
	}

	// 获取会话ID（用于与weixin共享会话）
	sessionID := msg.SessionID
	if s.cfg.SessionShared {
		// 查找是否已有weixin端的会话
		if session := s.findSharedSession(msg.Author.ID); session != nil {
			sessionID = session.SessionID
		}
	}

	s.log.Info("转发消息到OpenClaw",
		zap.String("bot_id", botID),
		zap.String("session_id", sessionID),
		zap.String("user_id", msg.Author.ID))

	// TODO: 调用OpenClaw服务处理消息
	// 这里需要根据OpenClawService的实际接口来调用
	// 可能需要添加一个新的接口方法到OpenclawService来处理QQ消息

	return nil
}

// saveSessionInfo 保存会话信息
func (s *QQBotService) saveSessionInfo(msg *model.QQMessage) {
	botID, _ := s.GetOpenClawBotID(msg.Author.ID)
	session := &model.SessionInfo{
		SessionID:      msg.SessionID,
		UserID:         msg.Author.ID,
		Platform:       "qq",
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
func (s *QQBotService) findSharedSession(userID string) *model.SessionInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for _, session := range s.sessionMap {
		if session.UserID == userID && session.Platform == "weixin" {
			return session
		}
	}

	return nil
}

// publishToNATS 发布消息到NATS
func (s *QQBotService) publishToNATS(msg *model.QQMessage, userID string) {
	if s.nc == nil {
		return
	}

	subject := fmt.Sprintf("qqbot.%s.message", userID)
	data, _ := json.Marshal(msg)

	if err := s.nc.Publish(subject, data); err != nil {
		s.log.Error("发布消息到NATS失败", zap.Error(err))
	}
}

// HTTPHandler 返回HTTP处理器（用于webhook）
func (s *QQBotService) HTTPHandler(appID, token string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// 先设置事件处理器
		s.SetupEventHandlers(appID)

		// TODO: 调用botgo的webhook处理器
		// webhook.HTTPHandler(w, r, &token.QQBotCredentials{...})
		s.log.Info("接收到webhook请求", zap.String("app_id", appID))
	}
}

// 辅助函数

// getUserIDFromAppID 根据AppID获取UserID
func getUserIDFromAppID(appID string, users []config.QQBotUserConfig) string {
	for _, user := range users {
		if user.AppID == appID {
			return user.UserID
		}
	}
	return "default"
}

// generateSessionID 生成会话ID
func generateSessionID(prefix string, parts ...string) string {
	return prefix + ":" + strings.Join(parts, ":")
}

// convertAttachments 转换附件
func convertAttachments(atts []*dto.MessageAttachment) []model.QQAttachment {
	result := make([]model.QQAttachment, 0, len(atts))
	for _, att := range atts {
		result = append(result, model.QQAttachment{
			URL:         att.URL,
			FileName:    att.FileName,
			ContentType: att.ContentType,
			Size:        att.Size,
		})
	}
	return result
}

// downloadAttachment 下载附件
func (s *QQBotService) downloadAttachment(url string) (string, error) {
	resp, err := http.Get(url)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	tempDir := os.TempDir()
	dstfile, err := uuid.NewUUID()
	if err != nil {
		return "", err
	}

	filePath := filepath.Join(tempDir, dstfile.String())
	out, err := os.Create(filePath)
	if err != nil {
		return "", err
	}
	defer out.Close()

	_, err = io.Copy(out, resp.Body)
	if err != nil {
		os.Remove(filePath)
		return "", err
	}

	return filePath, nil
}
