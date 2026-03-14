package qqbot

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/tencent-connect/botgo/openapi"
	"golang.org/x/oauth2"
)

// TenantStatus 租户状态
type TenantStatus int

const (
	TenantStatusActive   TenantStatus = iota // 正常服务
	TenantStatusPaused                       // 暂停服务（不接收消息）
	TenantStatusDisabled                     // 已禁用
)

func (s TenantStatus) String() string {
	switch s {
	case TenantStatusActive:
		return "active"
	case TenantStatusPaused:
		return "paused"
	case TenantStatusDisabled:
		return "disabled"
	default:
		return "unknown"
	}
}

// Tenant 租户信息
type Tenant struct {
	mu sync.RWMutex

	// 基础信息
	UserID    string    `json:"user_id"`
	AppID     string    `json:"app_id"`
	AppSecret string    `json:"app_secret"`
	Token     string    `json:"token"`
	Enabled   bool      `json:"enabled"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`

	// 状态管理
	Status       TenantStatus `json:"status"`
	PausedAt     *time.Time   `json:"paused_at,omitempty"`
	ResumedAt    *time.Time   `json:"resumed_at,omitempty"`
	PausedReason string       `json:"paused_reason,omitempty"`

	// BotGo 客户端
	API         openapi.OpenAPI
	TokenSource oauth2.TokenSource

	// 生命周期控制
	ctx        context.Context
	cancelFunc context.CancelFunc

	// 路由信息
	routePath       string
	routeRegistered bool
}

// TenantManager 租户管理器
type TenantManager struct {
	mu      sync.RWMutex
	tenants map[string]*Tenant // user_id -> Tenant
}

// NewTenantManager 创建租户管理器
func NewTenantManager() *TenantManager {
	return &TenantManager{
		tenants: make(map[string]*Tenant),
	}
}

// Get 获取租户
func (tm *TenantManager) Get(userID string) (*Tenant, bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	tenant, ok := tm.tenants[userID]
	return tenant, ok
}

// GetActive 获取活跃租户
func (tm *TenantManager) GetActive(userID string) (*Tenant, bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	tenant, ok := tm.tenants[userID]
	if !ok || tenant.Status != TenantStatusActive {
		return nil, false
	}
	return tenant, true
}

// List 列出所有租户
func (tm *TenantManager) List() []*Tenant {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	list := make([]*Tenant, 0, len(tm.tenants))
	for _, tenant := range tm.tenants {
		list = append(list, tenant)
	}
	return list
}

// ListByStatus 按状态列出租户
func (tm *TenantManager) ListByStatus(status TenantStatus) []*Tenant {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	list := make([]*Tenant, 0)
	for _, tenant := range tm.tenants {
		if tenant.Status == status {
			list = append(list, tenant)
		}
	}
	return list
}

// Add 添加租户
func (tm *TenantManager) Add(tenant *Tenant) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if _, exists := tm.tenants[tenant.UserID]; exists {
		return fmt.Errorf("租户 %s 已存在", tenant.UserID)
	}

	tm.tenants[tenant.UserID] = tenant
	return nil
}

// Remove 移除租户
func (tm *TenantManager) Remove(userID string) (*Tenant, bool) {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	tenant, ok := tm.tenants[userID]
	if !ok {
		return nil, false
	}

	// 停止租户服务
	if tenant.cancelFunc != nil {
		tenant.cancelFunc()
	}

	delete(tm.tenants, userID)
	return tenant, true
}

// UpdateStatus 更新租户状态
func (tm *TenantManager) UpdateStatus(userID string, status TenantStatus, reason string) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	tenant, ok := tm.tenants[userID]
	if !ok {
		return fmt.Errorf("租户 %s 不存在", userID)
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	oldStatus := tenant.Status
	tenant.Status = status
	tenant.UpdatedAt = time.Now()

	now := time.Now()
	switch status {
	case TenantStatusPaused:
		tenant.PausedAt = &now
		tenant.PausedReason = reason
	case TenantStatusActive:
		if oldStatus == TenantStatusPaused {
			tenant.ResumedAt = &now
		}
		tenant.PausedReason = ""
	}

	return nil
}

// Exists 检查租户是否存在
func (tm *TenantManager) Exists(userID string) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	_, ok := tm.tenants[userID]
	return ok
}

// Count 获取租户数量
func (tm *TenantManager) Count() int {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return len(tm.tenants)
}

// CountByStatus 按状态统计
func (tm *TenantManager) CountByStatus(status TenantStatus) int {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	count := 0
	for _, tenant := range tm.tenants {
		if tenant.Status == status {
			count++
		}
	}
	return count
}

// IsActive 检查租户是否活跃
func (t *Tenant) IsActive() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.Status == TenantStatusActive && t.Enabled
}

// IsPaused 检查租户是否暂停
func (t *Tenant) IsPaused() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.Status == TenantStatusPaused
}

// CanReceiveMessage 检查是否可以接收消息
func (t *Tenant) CanReceiveMessage() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.Status == TenantStatusActive && t.Enabled && t.API != nil
}
