package model

// Response 通用响应结构
type Response struct {
	Code    int         `json:"code"`
	Message string      `json:"message"`
	Data    interface{} `json:"data,omitempty"`
}

// BotInfo 机器人信息
type BotInfo struct {
	AppID     string `json:"app_id"`
	Username  string `json:"username"`
	Avatar    string `json:"avatar"`
	BotStatus int    `json:"bot_status"`
}

// GuildInfo 频道信息
type GuildInfo struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Icon    string `json:"icon"`
	OwnerID string `json:"owner_id"`
}

// ChannelInfo 子频道信息
type ChannelInfo struct {
	ID      string `json:"id"`
	GuildID string `json:"guild_id"`
	Name    string `json:"name"`
	Type    int    `json:"type"`
}

// MemberInfo 成员信息
type MemberInfo struct {
	User     QQUser   `json:"user"`
	Nick     string   `json:"nick"`
	Roles    []string `json:"roles"`
	JoinedAt string   `json:"joined_at"`
}

// MessageSendResult 消息发送结果
type MessageSendResult struct {
	ID        string `json:"id"`
	Timestamp string `json:"timestamp"`
}
