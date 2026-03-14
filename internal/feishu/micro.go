package feishu

import (
	"encoding/json"

	"github.com/nats-io/nats.go/micro"
	"github.com/risy007/yh-msg-gateway/internal/feishu/model"
	"go.uber.org/zap"
)

// registerMicroService 注册NATS micro服务
func (s *FeishuService) registerMicroService() error {
	s.log.Info("注册 Feishu NATS micro 服务")

	srv, err := micro.AddService(s.nc, micro.Config{
		Name:        s.cfg.MicroServiceName,
		Version:     s.cfg.MicroVersion,
		Description: s.cfg.MicroDescription,
	})
	if err != nil {
		return err
	}

	s.micro = srv
	grp := srv.AddGroup("feishu")

	// 注册端点
	grp.AddEndpoint("msg.send", micro.HandlerFunc(s.HandleSendMessage))
	grp.AddEndpoint("msg.send_text", micro.HandlerFunc(s.HandleSendTextMessage))
	grp.AddEndpoint("msg.send_markdown", micro.HandlerFunc(s.HandleSendMarkdownMessage))
	grp.AddEndpoint("msg.send_image", micro.HandlerFunc(s.HandleSendImageMessage))
	grp.AddEndpoint("msg.send_file", micro.HandlerFunc(s.HandleSendFileMessage))

	s.log.Info("Feishu NATS micro 服务注册成功")
	return nil
}

// HandleSendMessage 处理发送消息请求
func (s *FeishuService) HandleSendMessage(req micro.Request) {
	var msg model.FeishuTxMessage
	if err := json.Unmarshal(req.Data(), &msg); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if err := s.sendMessage(msg.UserID, msg.ReceiveID, msg.MsgType, msg.Content, msg.UUID); err != nil {
		s.log.Error("发送消息失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(map[string]interface{}{"code": 0, "message": "success"})
}

// HandleSendTextMessage 处理发送文本消息请求
func (s *FeishuService) HandleSendTextMessage(req micro.Request) {
	var params struct {
		UserID    string `json:"user_id"`
		ReceiveID string `json:"receive_id"`
		Text      string `json:"text"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if err := s.SendTextMessage(params.UserID, params.ReceiveID, params.Text); err != nil {
		s.log.Error("发送文本消息失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(map[string]interface{}{"code": 0, "message": "success"})
}

// HandleSendMarkdownMessage 处理发送Markdown消息请求
func (s *FeishuService) HandleSendMarkdownMessage(req micro.Request) {
	var params struct {
		UserID    string `json:"user_id"`
		ReceiveID string `json:"receive_id"`
		Markdown  string `json:"markdown"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if err := s.SendMarkdownMessage(params.UserID, params.ReceiveID, params.Markdown); err != nil {
		s.log.Error("发送Markdown消息失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(map[string]interface{}{"code": 0, "message": "success"})
}

// HandleSendImageMessage 处理发送图片消息请求
func (s *FeishuService) HandleSendImageMessage(req micro.Request) {
	var params struct {
		UserID    string `json:"user_id"`
		ReceiveID string `json:"receive_id"`
		ImageKey  string `json:"image_key"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if err := s.SendImageMessage(params.UserID, params.ReceiveID, params.ImageKey); err != nil {
		s.log.Error("发送图片消息失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(map[string]interface{}{"code": 0, "message": "success"})
}

// HandleSendFileMessage 处理发送文件消息请求
func (s *FeishuService) HandleSendFileMessage(req micro.Request) {
	var params struct {
		UserID    string `json:"user_id"`
		ReceiveID string `json:"receive_id"`
		FileKey   string `json:"file_key"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if err := s.SendFileMessage(params.UserID, params.ReceiveID, params.FileKey); err != nil {
		s.log.Error("发送文件消息失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(map[string]interface{}{"code": 0, "message": "success"})
}
