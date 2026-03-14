package model

import "time"

// QQMessage QQ消息结构
type QQMessage struct {
	ID          string         `json:"id"`
	ChannelID   string         `json:"channel_id"`
	GuildID     string         `json:"guild_id"`
	Author      QQUser         `json:"author"`
	Content     string         `json:"content"`
	Timestamp   time.Time      `json:"timestamp"`
	Attachments []QQAttachment `json:"attachments,omitempty"`
	MessageType string         `json:"message_type"` // c2c, guild, group
	MsgSeq      int            `json:"msg_seq"`
	SessionID   string         `json:"session_id"` // 用于会话共享
}

// QQUser QQ用户信息
type QQUser struct {
	ID       string `json:"id"`
	Username string `json:"username"`
	Avatar   string `json:"avatar"`
	Bot      bool   `json:"bot"`
}

// QQAttachment 附件信息
type QQAttachment struct {
	URL         string `json:"url"`
	FileName    string `json:"file_name"`
	ContentType string `json:"content_type"`
	Size        int    `json:"size"`
}

// QQTxMessage 发送消息请求
type QQTxMessage struct {
	MsgType   string      `json:"msg_type"` // text, markdown, image, file, ark
	Content   string      `json:"content"`  // 文本内容
	Markdown  *QQMarkdown `json:"markdown,omitempty"`
	Image     string      `json:"image,omitempty"` // 图片URL
	File      *QQFile     `json:"file,omitempty"`
	Ark       *QQArk      `json:"ark,omitempty"`
	MsgID     string      `json:"msg_id,omitempty"` // 回复消息ID
	UserID    string      `json:"user_id"`          // 目标用户ID
	ChannelID string      `json:"channel_id,omitempty"`
	GuildID   string      `json:"guild_id,omitempty"`
}

// QQMarkdown Markdown消息
type QQMarkdown struct {
	TemplateID       int               `json:"template_id,omitempty"`
	CustomTemplateID string            `json:"custom_template_id,omitempty"`
	Params           map[string]string `json:"params,omitempty"`
	Content          string            `json:"content,omitempty"`
}

// QQFile 文件消息
type QQFile struct {
	URL  string `json:"url"`
	Name string `json:"name"`
	Size int    `json:"size"`
}

// QQArk Ark消息
type QQArk struct {
	TemplateID int       `json:"template_id"`
	Kv         []QQArkKV `json:"kv"`
}

// QQArkKV Ark键值对
type QQArkKV struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// SessionInfo 会话信息（用于qqbot和weixin会话共享）
type SessionInfo struct {
	SessionID      string    `json:"session_id"`
	UserID         string    `json:"user_id"`
	Platform       string    `json:"platform"` // qq, weixin
	OpenClawBotID  string    `json:"openclaw_bot_id"`
	LastActiveTime time.Time `json:"last_active_time"`
	ContextData    string    `json:"context_data"` // 存储对话上下文
}
