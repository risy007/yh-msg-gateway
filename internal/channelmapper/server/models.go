package server

import "time"

// UserMapping 渠道用户映射（服务端数据结构）
type UserMapping struct {
	SystemUserID  string            `json:"system_user_id"`  // 系统唯一用户ID
	Channel       string            `json:"channel"`         // 渠道名称: weixin, qqbot, feishu
	ChannelUserID string            `json:"channel_user_id"` // 渠道用户ID
	OpenClawBotID string            `json:"openclaw_bot_id"` // 关联的 OpenClaw Bot ID
	CreatedAt     time.Time         `json:"created_at"`
	UpdatedAt     time.Time         `json:"updated_at"`
	Metadata      map[string]string `json:"metadata,omitempty"` // 扩展信息
}

// LookupRequest 查询请求
type LookupRequest struct {
	Channel       string `json:"channel"`         // 渠道名称
	ChannelUserID string `json:"channel_user_id"` // 渠道用户ID
}

// LookupResponse 查询响应
type LookupResponse struct {
	Found        bool         `json:"found"`
	SystemUserID string       `json:"system_user_id,omitempty"`
	Mapping      *UserMapping `json:"mapping,omitempty"`
}

// BindRequest 绑定请求
type BindRequest struct {
	SystemUserID  string            `json:"system_user_id"`
	Channel       string            `json:"channel"`
	ChannelUserID string            `json:"channel_user_id"`
	Metadata      map[string]string `json:"metadata,omitempty"`
}

// BindResponse 绑定响应
type BindResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message,omitempty"`
}

// UnbindRequest 解绑请求
type UnbindRequest struct {
	Channel       string `json:"channel"`
	ChannelUserID string `json:"channel_user_id"`
}

// UnbindResponse 解绑响应
type UnbindResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message,omitempty"`
}

// ListMappingsRequest 列出映射请求
type ListMappingsRequest struct {
	SystemUserID string `json:"system_user_id,omitempty"`
	Channel      string `json:"channel,omitempty"`
	Page         int    `json:"page,omitempty"`
	PageSize     int    `json:"page_size,omitempty"`
}

// ListMappingsResponse 列出映射响应
type ListMappingsResponse struct {
	Total    int            `json:"total"`
	Mappings []*UserMapping `json:"mappings"`
}

// GetOrCreateRequest 获取或创建请求
type GetOrCreateRequest struct {
	Channel       string `json:"channel"`
	ChannelUserID string `json:"channel_user_id"`
}

// GetOrCreateResponse 获取或创建响应
type GetOrCreateResponse struct {
	SystemUserID string `json:"system_user_id"`
}

// GetOpenClawBotIDRequest 获取 OpenClaw Bot ID 请求
type GetOpenClawBotIDRequest struct {
	Channel       string `json:"channel"`
	ChannelUserID string `json:"channel_user_id"`
}

// GetOpenClawBotIDResponse 获取 OpenClaw Bot ID 响应
type GetOpenClawBotIDResponse struct {
	Found         bool   `json:"found"`
	SystemUserID  string `json:"system_user_id,omitempty"`
	OpenClawBotID string `json:"openclaw_bot_id,omitempty"`
}

// SetOpenClawBotIDRequest 设置 OpenClaw Bot ID 请求
type SetOpenClawBotIDRequest struct {
	SystemUserID  string `json:"system_user_id"`
	OpenClawBotID string `json:"openclaw_bot_id"`
}

// SetOpenClawBotIDResponse 设置 OpenClaw Bot ID 响应
type SetOpenClawBotIDResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message,omitempty"`
}
