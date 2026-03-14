package qqbot

import (
	"context"
	"fmt"
	"time"

	"github.com/risy007/yh-msg-gateway/internal/qqbot/model"
	"github.com/tencent-connect/botgo/dto"
	"go.uber.org/zap"
)

// SendMessage 发送消息（通用接口）
func (s *QQBotService) SendMessage(msg *model.QQTxMessage) error {
	switch msg.MsgType {
	case "text":
		if msg.ChannelID != "" {
			return s.sendChannelMessage(msg.UserID, msg.ChannelID, msg.Content, msg.MsgID)
		}
		return s.sendC2CMessage(msg.UserID, msg.UserID, msg.Content, msg.MsgID)
	case "markdown":
		return s.sendMarkdownMessage(msg)
	case "image":
		return s.sendImageMessage(msg)
	case "file":
		return s.sendFileMessage(msg)
	default:
		return fmt.Errorf("不支持的消息类型: %s", msg.MsgType)
	}
}

// sendC2CMessage 发送C2C消息
func (s *QQBotService) sendC2CMessage(userID, openID, content, msgID string) error {
	api, ok := s.GetAPI(userID)
	if !ok {
		return fmt.Errorf("未找到API客户端")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	message := &dto.MessageToCreate{
		Content: content,
	}
	if msgID != "" {
		message.MsgID = msgID
	}

	_, err := api.PostC2CMessage(ctx, openID, message)
	if err != nil {
		s.log.Error("发送C2C消息失败",
			zap.String("user_id", userID),
			zap.String("open_id", openID),
			zap.Error(err))
		return err
	}

	s.log.Info("发送C2C消息成功",
		zap.String("user_id", userID),
		zap.String("open_id", openID))
	return nil
}

// sendGroupMessage 发送群聊消息
func (s *QQBotService) sendGroupMessage(userID, groupID, content, msgID string) error {
	api, ok := s.GetAPI(userID)
	if !ok {
		return fmt.Errorf("未找到API客户端")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	message := &dto.MessageToCreate{
		Content: content,
	}
	if msgID != "" {
		message.MsgID = msgID
	}

	_, err := api.PostGroupMessage(ctx, groupID, message)
	if err != nil {
		s.log.Error("发送群消息失败",
			zap.String("user_id", userID),
			zap.String("group_id", groupID),
			zap.Error(err))
		return err
	}

	s.log.Info("发送群消息成功",
		zap.String("user_id", userID),
		zap.String("group_id", groupID))
	return nil
}

// sendChannelMessage 发送频道消息
func (s *QQBotService) sendChannelMessage(userID, channelID, content, msgID string) error {
	api, ok := s.GetAPI(userID)
	if !ok {
		return fmt.Errorf("未找到API客户端")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	message := &dto.MessageToCreate{
		Content: content,
	}
	if msgID != "" {
		message.MsgID = msgID
	}

	_, err := api.PostMessage(ctx, channelID, message)
	if err != nil {
		s.log.Error("发送频道消息失败",
			zap.String("user_id", userID),
			zap.String("channel_id", channelID),
			zap.Error(err))
		return err
	}

	s.log.Info("发送频道消息成功",
		zap.String("user_id", userID),
		zap.String("channel_id", channelID))
	return nil
}

// sendMarkdownMessage 发送Markdown消息
func (s *QQBotService) sendMarkdownMessage(msg *model.QQTxMessage) error {
	api, ok := s.GetAPI(msg.UserID)
	if !ok {
		return fmt.Errorf("未找到API客户端")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	markdown := &dto.Markdown{
		Content: msg.Content,
	}
	if msg.Markdown != nil {
		if msg.Markdown.Content != "" {
			markdown.Content = msg.Markdown.Content
		}
		if msg.Markdown.CustomTemplateID != "" {
			markdown.CustomTemplateID = msg.Markdown.CustomTemplateID
		}
	}

	message := &dto.MessageToCreate{
		Markdown: markdown,
		MsgID:    msg.MsgID,
	}

	var err error
	if msg.ChannelID != "" {
		_, err = api.PostMessage(ctx, msg.ChannelID, message)
	} else {
		// 使用text方式发送markdown（如果API不支持直接发送markdown）
		message.Content = msg.Content
		_, err = api.PostC2CMessage(ctx, msg.UserID, message)
	}

	if err != nil {
		s.log.Error("发送Markdown消息失败", zap.Error(err))
		return err
	}

	return nil
}

// sendImageMessage 发送图片消息
func (s *QQBotService) sendImageMessage(msg *model.QQTxMessage) error {
	// TODO: 实现图片上传和发送
	s.log.Warn("发送图片消息功能暂未实现")
	return fmt.Errorf("发送图片消息功能暂未实现")
}

// sendFileMessage 发送文件消息
func (s *QQBotService) sendFileMessage(msg *model.QQTxMessage) error {
	// TODO: 实现文件上传和发送
	s.log.Warn("发送文件消息功能暂未实现")
	return fmt.Errorf("发送文件消息功能暂未实现")
}
