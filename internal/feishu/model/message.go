package model

import "time"

// FeishuMessage 飞书消息结构
type FeishuMessage struct {
	ID        string          `json:"id"`
	ChatID    string          `json:"chat_id"`
	ChatType  string          `json:"chat_type"` // p2p, group
	Sender    FeishuUser      `json:"sender"`
	Content   string          `json:"content"`
	MsgType   string          `json:"msg_type"` // text, image, file, etc.
	Timestamp time.Time       `json:"timestamp"`
	Mentions  []FeishuMention `json:"mentions,omitempty"`
	SessionID string          `json:"session_id"`
}

// FeishuUser 飞书用户信息
type FeishuUser struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	OpenID  string `json:"open_id"`
	UnionID string `json:"union_id"`
}

// FeishuMention @提及信息
type FeishuMention struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	OpenID string `json:"open_id"`
}

// FeishuTxMessage 发送消息请求
type FeishuTxMessage struct {
	UserID    string `json:"user_id"`        // 用户ID（用于多用户配置）
	ReceiveID string `json:"receive_id"`     // 接收方ID
	MsgType   string `json:"msg_type"`       // text, image, file, interactive, etc.
	Content   string `json:"content"`        // JSON格式消息内容
	UUID      string `json:"uuid,omitempty"` // 防重放UUID
}

// SessionInfo 会话信息（用于feishu和weixin会话共享）
type SessionInfo struct {
	SessionID      string    `json:"session_id"`
	UserID         string    `json:"user_id"`
	Platform       string    `json:"platform"` // feishu, weixin, qq
	OpenClawBotID  string    `json:"openclaw_bot_id"`
	LastActiveTime time.Time `json:"last_active_time"`
	ContextData    string    `json:"context_data"`
}
