package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"go.uber.org/zap"
)

// sendMessage 发送消息
func (s *FeishuService) sendMessage(userID, receiveID, msgType, content, uuid string) error {
	client, ok := s.GetClient(userID)
	if !ok {
		return fmt.Errorf("未找到飞书客户端")
	}

	// 构建请求
	req := larkim.NewCreateMessageReqBuilder().
		ReceiveIdType("chat_id").
		Body(larkim.NewCreateMessageReqBodyBuilder().
			ReceiveId(receiveID).
			MsgType(msgType).
			Content(content).
			Uuid(uuid).
			Build()).
		Build()

	// 发送消息
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.Im.V1.Message.Create(ctx, req)
	if err != nil {
		s.log.Error("发送飞书消息失败",
			zap.String("user_id", userID),
			zap.String("receive_id", receiveID),
			zap.Error(err))
		return err
	}

	if resp.Code != 0 {
		s.log.Error("发送飞书消息失败",
			zap.String("user_id", userID),
			zap.String("receive_id", receiveID),
			zap.Int("code", resp.Code),
			zap.String("msg", resp.Msg))
		return fmt.Errorf("发送消息失败: %s", resp.Msg)
	}

	s.log.Info("发送飞书消息成功",
		zap.String("user_id", userID),
		zap.String("receive_id", receiveID),
		zap.String("msg_type", msgType))
	return nil
}

// SendTextMessage 发送文本消息
func (s *FeishuService) SendTextMessage(userID, receiveID, text string) error {
	content := map[string]string{
		"text": text,
	}
	contentJSON, _ := json.Marshal(content)
	return s.sendMessage(userID, receiveID, "text", string(contentJSON), "")
}

// SendMarkdownMessage 发送Markdown消息
func (s *FeishuService) SendMarkdownMessage(userID, receiveID, markdown string) error {
	content := map[string]string{
		"content": markdown,
	}
	contentJSON, _ := json.Marshal(content)
	return s.sendMessage(userID, receiveID, "interactive", string(contentJSON), "")
}

// SendImageMessage 发送图片消息
func (s *FeishuService) SendImageMessage(userID, receiveID, imageKey string) error {
	content := map[string]string{
		"image_key": imageKey,
	}
	contentJSON, _ := json.Marshal(content)
	return s.sendMessage(userID, receiveID, "image", string(contentJSON), "")
}

// SendFileMessage 发送文件消息
func (s *FeishuService) SendFileMessage(userID, receiveID, fileKey string) error {
	content := map[string]string{
		"file_key": fileKey,
	}
	contentJSON, _ := json.Marshal(content)
	return s.sendMessage(userID, receiveID, "file", string(contentJSON), "")
}
