package qqbot

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/allegro/bigcache/v3"
	"github.com/labstack/echo/v4"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/channelmapper"
	"github.com/risy007/yh-msg-gateway/internal/httphandler"
	"github.com/risy007/yh-msg-gateway/internal/natsmq"
	"github.com/risy007/yh-msg-gateway/internal/openclaw"
	"github.com/risy007/yh-msg-gateway/internal/qqbot/model"
	"github.com/tencent-connect/botgo"
	"github.com/tencent-connect/botgo/token"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

// 定义缺失的 oauth2 包类型
type TokenSource interface {
	Token() (*struct {
		AccessToken string
		TokenType   string
		Expiry      time.Time
	}, error)
}

type (
	qqbotInParams struct {
		fx.In
		Logger        *zap.Logger
		AppConfig     *config.AppConfig
		CfgMgr        *config.ConfigManager
		Ctx           context.Context
		NC            *nats.Conn
		NatsMqService *natsmq.Service
		OpenclawSvc   *openclaw.OpenclawService `optional:"true"`
		ChannelMapper *channelmapper.ChannelMapper
		Handler       *httphandler.HttpHandler
	}

	// QQBotService QQ机器人服务（支持多租户动态管理）
	QQBotService struct {
		mu            sync.RWMutex
		log           *zap.Logger
		cfg           config.QQBotConfig
		ctx           context.Context
		nc            *nats.Conn
		natsMqService *natsmq.Service
		openclawSvc   *openclaw.OpenclawService
		channelMapper *channelmapper.ChannelMapper
		handler       *httphandler.HttpHandler

		// 租户管理
		tenantManager *TenantManager

		// 会话管理
		cache      *bigcache.BigCache
		sessionMap map[string]*model.SessionInfo

		// NATS micro
		micro micro.Service

		// 路由管理
		routePrefix string
	}
)

// NewQQBotService 创建QQ机器人服务
func NewQQBotService(in qqbotInParams) (*QQBotService, error) {
	log := in.Logger.With(zap.Namespace("[QQBotService]"))

	// 从配置中心获取配置
	cfgGroup, err := in.CfgMgr.GetGroup(in.AppConfig.AppName, in.AppConfig.Env, "qqbot")
	if err != nil {
		return nil, fmt.Errorf("获取qqbot配置组失败: %w", err)
	}

	var cfg config.QQBotConfig
	if err := cfgGroup.Unmarshal(&cfg); err != nil {
		log.Warn("解析qqbot配置失败，使用默认配置", zap.Error(err))
		cfg = getDefaultConfig()
	}

	// 初始化缓存
	cacheCfg := bigcache.DefaultConfig(30 * time.Minute)
	cache, err := bigcache.New(in.Ctx, cacheCfg)
	if err != nil {
		return nil, fmt.Errorf("初始化BigCache失败: %w", err)
	}

	service := &QQBotService{
		log:           log,
		cfg:           cfg,
		ctx:           in.Ctx,
		nc:            in.NC,
		natsMqService: in.NatsMqService,
		openclawSvc:   in.OpenclawSvc,
		channelMapper: in.ChannelMapper,
		handler:       in.Handler,
		tenantManager: NewTenantManager(),
		cache:         cache,
		sessionMap:    make(map[string]*model.SessionInfo),
		routePrefix:   "/qqbot",
	}

	if cfg.WebhookPath != "" {
		service.routePrefix = cfg.WebhookPath
	}

	// 初始化静态配置的租户（从配置加载）
	if cfg.Enabled {
		if err := service.initStaticTenants(); err != nil {
			log.Error("初始化静态租户失败", zap.Error(err))
		}
	}

	// 监听配置变更
	cfgGroup.OnChange(func() {
		log.Info("QQBot配置已更新，正在应用变更...")
		var newCfg config.QQBotConfig
		if err := cfgGroup.Unmarshal(&newCfg); err != nil {
			log.Error("解析新QQBot配置失败", zap.Error(err))
			return
		}

		service.mu.Lock()
		service.cfg = newCfg
		if newCfg.WebhookPath != "" {
			service.routePrefix = newCfg.WebhookPath
		}
		service.mu.Unlock()

		// 同步租户配置
		service.syncTenantsFromConfig(newCfg)
	})

	log.Info("QQBot服务初始化完成",
		zap.Bool("enabled", cfg.Enabled),
		zap.Int("tenant_count", service.tenantManager.Count()))

	return service, nil
}

// getDefaultConfig 返回默认配置
func getDefaultConfig() config.QQBotConfig {
	return config.QQBotConfig{
		Enabled:          false,
		WebhookPath:      "/qqbot",
		SessionPrefix:    "qqbot",
		MicroServiceName: "qqbot",
		MicroVersion:     "1.0.0",
		AckMessage:       "我已经收到了您发来的消息，正抓紧时间处理，等有结果了再报告您！",
		TimeoutMessage:   "后端执行任务超时了，请稍后重试或联系管理员。",
		UnknownCmdMsg:    "抱歉，我不理解您的指令。",
	}
}

// initStaticTenants 初始化静态配置的租户
func (s *QQBotService) initStaticTenants() error {
	s.log.Info("初始化静态配置的租户")

	// 初始化全局配置作为 default 租户
	if s.cfg.AppID != "" && s.cfg.AppSecret != "" {
		if err := s.BindTenant("default", s.cfg.AppID, s.cfg.AppSecret, s.cfg.Token, true); err != nil {
			s.log.Error("初始化默认租户失败", zap.Error(err))
		}
	}

	// 初始化每个用户配置的租户
	for _, userCfg := range s.cfg.Users {
		if !userCfg.Enabled {
			continue
		}
		if err := s.BindTenant(userCfg.UserID, userCfg.AppID, userCfg.AppSecret, userCfg.Token, true); err != nil {
			s.log.Error("初始化租户失败",
				zap.String("user_id", userCfg.UserID),
				zap.Error(err))
		}
	}

	return nil
}

// syncTenantsFromConfig 从配置同步租户
func (s *QQBotService) syncTenantsFromConfig(cfg config.QQBotConfig) {
	s.log.Info("从配置同步租户")

	// 获取当前所有租户
	currentTenants := s.tenantManager.List()

	// 创建配置中租户ID集合
	configTenantIDs := make(map[string]bool)
	if cfg.AppID != "" {
		configTenantIDs["default"] = true
	}
	for _, userCfg := range cfg.Users {
		if userCfg.Enabled {
			configTenantIDs[userCfg.UserID] = true
		}
	}

	// 删除配置中不存在的租户
	for _, tenant := range currentTenants {
		if !configTenantIDs[tenant.UserID] {
			s.log.Info("删除配置中不存在的租户", zap.String("user_id", tenant.UserID))
			s.UnbindTenant(tenant.UserID)
		}
	}

	// 添加或更新配置中的租户
	if cfg.AppID != "" {
		if !s.tenantManager.Exists("default") {
			s.BindTenant("default", cfg.AppID, cfg.AppSecret, cfg.Token, true)
		}
	}
	for _, userCfg := range cfg.Users {
		if userCfg.Enabled && !s.tenantManager.Exists(userCfg.UserID) {
			s.BindTenant(userCfg.UserID, userCfg.AppID, userCfg.AppSecret, userCfg.Token, true)
		}
	}
}

// Start 启动服务
func (s *QQBotService) Start() error {
	if !s.cfg.Enabled {
		s.log.Info("QQBot服务未启用，跳过启动")
	return nil
}

// ==================== 租户管理方法 ====================

// BindTenantRequest 绑定租户请求
type BindTenantRequest struct {
	UserID    string `json:"user_id"`
	AppID     string `json:"app_id"`
	AppSecret string `json:"app_secret"`
	Token     string `json:"token"`
	Enabled   bool   `json:"enabled"`
}

// BindTenantResponse 绑定租户响应
type BindTenantResponse struct {
	Success   bool      `json:"success"`
	Message   string    `json:"message,omitempty"`
	UserID    string    `json:"user_id"`
	RoutePath string    `json:"route_path"`
	CreatedAt time.Time `json:"created_at"`
}

// UnbindTenantRequest 解绑租户请求
type UnbindTenantRequest struct {
	UserID string `json:"user_id"`
}

// UnbindTenantResponse 解绑租户响应
type UnbindTenantResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message,omitempty"`
}

// PauseTenantRequest 暂停租户请求
type PauseTenantRequest struct {
	UserID string `json:"user_id"`
	Reason string `json:"reason,omitempty"`
}

// PauseTenantResponse 暂停租户响应
type PauseTenantResponse struct {
	Success   bool       `json:"success"`
	Message   string     `json:"message,omitempty"`
	PausedAt  *time.Time `json:"paused_at,omitempty"`
}

// ResumeTenantRequest 恢复租户请求
type ResumeTenantRequest struct {
	UserID string `json:"user_id"`
}

// ResumeTenantResponse 恢复租户响应
type ResumeTenantResponse struct {
	Success   bool       `json:"success"`
	Message   string     `json:"message,omitempty"`
	ResumedAt *time.Time `json:"resumed_at,omitempty"`
}

// GetTenantStatusRequest 获取租户状态请求
type GetTenantStatusRequest struct {
	UserID string `json:"user_id"`
}

// GetTenantStatusResponse 获取租户状态响应
type GetTenantStatusResponse struct {
	Success       bool           `json:"success"`
	Message       string         `json:"message,omitempty"`
	UserID        string         `json:"user_id"`
	Status        string         `json:"status"`
	Enabled       bool           `json:"enabled"`
	CreatedAt     time.Time      `json:"created_at"`
	UpdatedAt     time.Time      `json:"updated_at"`
	PausedAt      *time.Time     `json:"paused_at,omitempty"`
	ResumedAt     *time.Time     `json:"resumed_at,omitempty"`
	PausedReason  string         `json:"paused_reason,omitempty"`
	RoutePath     string         `json:"route_path"`
	CanReceiveMsg bool           `json:"can_receive_msg"`
}

// ListTenantsResponse 列出租户响应
type ListTenantsResponse struct {
	Success      bool                    `json:"success"`
	Message      string                  `json:"message,omitempty"`
	Total        int                     `json:"total"`
	ActiveCount  int                     `json:"active_count"`
	PausedCount  int                     `json:"paused_count"`
	Tenants      []*TenantStatusInfo     `json:"tenants"`
}

// TenantStatusInfo 租户状态信息
type TenantStatusInfo struct {
	UserID        string     `json:"user_id"`
	AppID         string     `json:"app_id"`
	Status        string     `json:"status"`
	Enabled       bool       `json:"enabled"`
	CreatedAt     time.Time  `json:"created_at"`
	UpdatedAt     time.Time  `json:"updated_at"`
	PausedAt      *time.Time `json:"paused_at,omitempty"`
	ResumedAt     *time.Time `json:"resumed_at,omitempty"`
	PausedReason  string     `json:"paused_reason,omitempty"`
	RoutePath     string     `json:"route_path"`
	CanReceiveMsg bool       `json:"can_receive_msg"`
}

// BindTenant 绑定租户（动态添加新租户）
func (s *QQBotService) BindTenant(userID, appID, appSecret, tokenStr string, enabled bool) error {
	s.log.Info("绑定租户",
		zap.String("user_id", userID),
		zap.String("app_id", appID))

	if userID == "" || appID == "" || appSecret == "" {
		return fmt.Errorf("user_id、app_id、app_secret 不能为空")
	}

	// 检查是否已存在
	if s.tenantManager.Exists(userID) {
		return fmt.Errorf("租户 %s 已存在", userID)
	}

	// 创建租户独立的 context
	tenantCtx, cancel := context.WithCancel(s.ctx)

	// 创建租户
	tenant := &Tenant{
		UserID:      userID,
		AppID:       appID,
		AppSecret:   appSecret,
		Token:       tokenStr,
		Enabled:     enabled,
		Status:      TenantStatusActive,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
		ctx:         tenantCtx,
		cancelFunc:  cancel,
		routePath:   fmt.Sprintf("%s/%s", s.routePrefix, userID),
	}

	// 初始化 Bot（创建 API 客户端和启动 Token 刷新）
	if err := s.initTenantBot(tenant); err != nil {
		cancel()
		return fmt.Errorf("初始化租户Bot失败: %w", err)
	}

	// 添加到租户管理器
	if err := s.tenantManager.Add(tenant); err != nil {
		cancel()
		return err
	}

	// 注册HTTP路由（如果服务已启动）
	if s.handler != nil {
		if err := s.registerTenantRoute(tenant); err != nil {
			s.log.Error("注册租户路由失败", zap.Error(err))
			// 继续，不中断绑定流程
		}
	}

	s.log.Info("租户绑定成功",
		zap.String("user_id", userID),
		zap.String("route_path", tenant.routePath))

	return nil
}

// initTenantBot 初始化租户 Bot
func (s *QQBotService) initTenantBot(tenant *Tenant) error {
	// 创建凭证
	cred := &token.QQBotCredentials{
		AppID:     tenant.AppID,
		AppSecret: tenant.AppSecret,
	}

	// 创建 TokenSource
	ts := token.NewQQBotTokenSource(cred)

	// 启动独立的 Token 刷新协程（使用租户自己的 context）
	if err := token.StartRefreshAccessToken(tenant.ctx, ts); err != nil {
		return fmt.Errorf("启动token刷新失败: %w", err)
	}

	// 创建 OpenAPI 客户端
	api := botgo.NewOpenAPI(tenant.AppID, ts).WithTimeout(10 * time.Second)

	tenant.mu.Lock()
	tenant.API = api
	tenant.TokenSource = ts
	tenant.mu.Unlock()

	s.log.Info("租户Bot初始化成功",
		zap.String("user_id", tenant.UserID),
		zap.String("app_id", tenant.AppID))

	return nil
}

// UnbindTenant 解绑租户
func (s *QQBotService) UnbindTenant(userID string) error {
	s.log.Info("解绑租户", zap.String("user_id", userID))

	tenant, ok := s.tenantManager.Remove(userID)
	if !ok {
		return fmt.Errorf("租户 %s 不存在", userID)
	}

	// 1. 停止 Token 刷新协程
	if tenant.cancelFunc != nil {
		tenant.cancelFunc()
	}

	// 2. 注销 HTTP 路由
	if err := s.unregisterTenantRoute(tenant); err != nil {
		s.log.Error("注销租户路由失败", zap.Error(err))
	}

	s.log.Info("租户解绑成功", zap.String("user_id", userID))
	return nil
}

// PauseTenant 暂停租户（停止接收消息）
func (s *QQBotService) PauseTenant(userID, reason string) error {
	s.log.Info("暂停租户",
		zap.String("user_id", userID),
		zap.String("reason", reason))

	if err := s.tenantManager.UpdateStatus(userID, TenantStatusPaused, reason); err != nil {
		return err
	}

	s.log.Info("租户已暂停", zap.String("user_id", userID))
	return nil
}

// ResumeTenant 恢复租户
func (s *QQBotService) ResumeTenant(userID string) error {
	s.log.Info("恢复租户", zap.String("user_id", userID))

	if err := s.tenantManager.UpdateStatus(userID, TenantStatusActive, ""); err != nil {
		return err
	}

	s.log.Info("租户已恢复", zap.String("user_id", userID))
	return nil
}

// GetTenant 获取租户
func (s *QQBotService) GetTenant(userID string) (*Tenant, bool) {
	return s.tenantManager.Get(userID)
}

// GetActiveTenant 获取活跃租户
func (s *QQBotService) GetActiveTenant(userID string) (*Tenant, bool) {
	return s.tenantManager.GetActive(userID)
}

// ListTenants 列出租户
func (s *QQBotService) ListTenants() []*Tenant {
	return s.tenantManager.List()
}

// GetTenantStatus 获取租户状态
func (s *QQBotService) GetTenantStatus(userID string) (*GetTenantStatusResponse, error) {
	tenant, ok := s.tenantManager.Get(userID)
	if !ok {
		return nil, fmt.Errorf("租户 %s 不存在", userID)
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	return &GetTenantStatusResponse{
		Success:       true,
		UserID:        tenant.UserID,
		Status:        tenant.Status.String(),
		Enabled:       tenant.Enabled,
		CreatedAt:     tenant.CreatedAt,
		UpdatedAt:     tenant.UpdatedAt,
		PausedAt:      tenant.PausedAt,
		ResumedAt:     tenant.ResumedAt,
		PausedReason:  tenant.PausedReason,
		RoutePath:     tenant.routePath,
		CanReceiveMsg: tenant.CanReceiveMessage(),
	}, nil
}

// GetConfig 获取配置
func (s *QQBotService) GetConfig() config.QQBotConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg
}


	s.log.Info("启动QQBot服务")

	// 注册HTTP路由
	if err := s.registerHTTPRoutes(); err != nil {
		s.log.Error("注册HTTP路由失败", zap.Error(err))
		return err
	}

	// 如果启用了NATS micro，注册端点
	if s.cfg.EnableMicro && s.nc != nil {
		if err := s.registerMicroService(); err != nil {
			s.log.Error("注册NATS micro服务失败", zap.Error(err))
			return err
		}
	}

	return nil
}

// Stop 停止服务
func (s *QQBotService) Stop() error {
	s.log.Info("停止QQBot服务")

	// 停止所有租户
	tenants := s.tenantManager.List()
	for _, tenant := range tenants {
		s.UnbindTenant(tenant.UserID)
	}

	// 停止micro服务
	if s.micro != nil {
		return s.micro.Stop()
	}

	return nil
}


// ==================== HTTP 路由管理 ====================

// registerHTTPRoutes 注册 HTTP 路由
func (s *QQBotService) registerHTTPRoutes() error {
	s.log.Info("注册QQBot HTTP路由", zap.String("prefix", s.routePrefix))

	// 为所有已存在的租户注册路由
	tenants := s.tenantManager.List()
	for _, tenant := range tenants {
		if err := s.registerTenantRoute(tenant); err != nil {
			s.log.Error("注册租户路由失败",
				zap.String("user_id", tenant.UserID),
				zap.Error(err))
		}
	}

	s.log.Info("HTTP路由注册完成", zap.Int("tenant_count", len(tenants)))
	return nil
}

// registerTenantRoute 注册单个租户路由
func (s *QQBotService) registerTenantRoute(tenant *Tenant) error {
	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	if tenant.routeRegistered {
		return nil
	}

	path := fmt.Sprintf("%s/%s", s.routePrefix, tenant.UserID)
	tenant.routePath = path

	s.log.Info("注册租户路由",
		zap.String("user_id", tenant.UserID),
		zap.String("path", path))

	// 注册路由
	s.handler.RouterV1.POST(path, func(c echo.Context) error {
		return s.handleWebhook(c, tenant.UserID, tenant.AppID, tenant.Token)
	})

	tenant.routeRegistered = true
	return nil
}

// unregisterTenantRoute 注销租户路由
func (s *QQBotService) unregisterTenantRoute(tenant *Tenant) error {
	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	if !tenant.routeRegistered {
		return nil
	}

	s.log.Info("注销租户路由",
		zap.String("user_id", tenant.UserID),
		zap.String("path", tenant.routePath))

	tenant.routeRegistered = false
	return nil
}

// handleWebhook 处理 webhook 请求
func (s *QQBotService) handleWebhook(c echo.Context, userID, appID, tokenStr string) error {
	tenant, ok := s.tenantManager.Get(userID)
	if !ok {
		s.log.Error("租户不存在", zap.String("user_id", userID))
		return c.String(http.StatusNotFound, "Tenant Not Found")
	}

	if !tenant.CanReceiveMessage() {
		s.log.Warn("租户暂停服务",
			zap.String("user_id", userID),
			zap.String("status", tenant.Status.String()))
		return c.String(http.StatusServiceUnavailable, "Service Paused")
	}

	if err := s.SetupEventHandlers(tenant.AppID); err != nil {
		s.log.Error("设置事件处理器失败", zap.Error(err))
		return c.String(http.StatusInternalServerError, "Internal Server Error")
	}

	handler := s.HTTPHandler(tenant.AppID, tokenStr)
	handler(c.Response().Writer, c.Request())

	return nil
}

// ==================== NATS Micro 服务 ====================

// registerMicroService 注册 NATS Micro 服务
func (s *QQBotService) registerMicroService() error {
	s.log.Info("注册QQBot NATS micro服务")

	srv, err := micro.AddService(s.nc, micro.Config{
		Name:        s.cfg.MicroServiceName,
		Version:     s.cfg.MicroVersion,
		Description: s.cfg.MicroDescription,
	})
	if err != nil {
		return fmt.Errorf("创建micro service失败: %w", err)
	}

	s.micro = srv
	grp := srv.AddGroup("qqbot")

	// 租户管理端点
	grp.AddEndpoint("tenant.bind", micro.HandlerFunc(s.handleTenantBind))
	grp.AddEndpoint("tenant.unbind", micro.HandlerFunc(s.handleTenantUnbind))
	grp.AddEndpoint("tenant.pause", micro.HandlerFunc(s.handleTenantPause))
	grp.AddEndpoint("tenant.resume", micro.HandlerFunc(s.handleTenantResume))
	grp.AddEndpoint("tenant.status", micro.HandlerFunc(s.handleTenantStatus))
	grp.AddEndpoint("tenant.list", micro.HandlerFunc(s.handleTenantList))

	// 消息发送端点
	grp.AddEndpoint("msg.send", micro.HandlerFunc(s.handleSendMessage))
	grp.AddEndpoint("msg.send_c2c", micro.HandlerFunc(s.handleSendC2CMessage))
	grp.AddEndpoint("msg.send_group", micro.HandlerFunc(s.handleSendGroupMessage))
	grp.AddEndpoint("msg.send_channel", micro.HandlerFunc(s.handleSendChannelMessage))

	s.log.Info("NATS micro服务注册成功")
	return nil
}

// handleTenantBind 处理租户绑定
func (s *QQBotService) handleTenantBind(req micro.Request) {
	var request BindTenantRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if request.UserID == "" || request.AppID == "" || request.AppSecret == "" {
		req.Error("400", "Missing required fields", nil)
		return
	}

	if err := s.BindTenant(request.UserID, request.AppID, request.AppSecret, request.Token, request.Enabled); err != nil {
		s.log.Error("绑定租户失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	tenant, _ := s.tenantManager.Get(request.UserID)

	req.RespondJSON(BindTenantResponse{
		Success:   true,
		UserID:    request.UserID,
		RoutePath: tenant.routePath,
		CreatedAt: tenant.CreatedAt,
	})
}

// handleTenantUnbind 处理租户解绑
func (s *QQBotService) handleTenantUnbind(req micro.Request) {
	var request UnbindTenantRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if err := s.UnbindTenant(request.UserID); err != nil {
		s.log.Error("解绑租户失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(UnbindTenantResponse{Success: true})
}

// handleTenantPause 处理租户暂停
func (s *QQBotService) handleTenantPause(req micro.Request) {
	var request PauseTenantRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if err := s.PauseTenant(request.UserID, request.Reason); err != nil {
		s.log.Error("暂停租户失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	tenant, _ := s.tenantManager.Get(request.UserID)

	req.RespondJSON(PauseTenantResponse{
		Success:  true,
		PausedAt: tenant.PausedAt,
	})
}

// handleTenantResume 处理租户恢复
func (s *QQBotService) handleTenantResume(req micro.Request) {
	var request ResumeTenantRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if err := s.ResumeTenant(request.UserID); err != nil {
		s.log.Error("恢复租户失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	tenant, _ := s.tenantManager.Get(request.UserID)

	req.RespondJSON(ResumeTenantResponse{
		Success:   true,
		ResumedAt: tenant.ResumedAt,
	})
}

// handleTenantStatus 处理状态查询
func (s *QQBotService) handleTenantStatus(req micro.Request) {
	var request GetTenantStatusRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	status, err := s.GetTenantStatus(request.UserID)
	if err != nil {
		req.Error("404", err.Error(), nil)
		return
	}

	req.RespondJSON(status)
}

// handleTenantList 处理列表查询
func (s *QQBotService) handleTenantList(req micro.Request) {
	tenants := s.tenantManager.List()

	tenantInfos := make([]*TenantStatusInfo, 0, len(tenants))
	for _, tenant := range tenants {
		tenant.mu.RLock()
		info := &TenantStatusInfo{
			UserID:        tenant.UserID,
			AppID:         tenant.AppID,
			Status:        tenant.Status.String(),
			Enabled:       tenant.Enabled,
			CreatedAt:     tenant.CreatedAt,
			UpdatedAt:     tenant.UpdatedAt,
			PausedAt:      tenant.PausedAt,
			ResumedAt:     tenant.ResumedAt,
			PausedReason:  tenant.PausedReason,
			RoutePath:     tenant.routePath,
			CanReceiveMsg: tenant.CanReceiveMessage(),
		}
		tenant.mu.RUnlock()
		tenantInfos = append(tenantInfos, info)
	}

	req.RespondJSON(ListTenantsResponse{
		Success:     true,
		Total:       len(tenants),
		ActiveCount: s.tenantManager.CountByStatus(TenantStatusActive),
		PausedCount: s.tenantManager.CountByStatus(TenantStatusPaused),
		Tenants:     tenantInfos,
	})
}

// 消息发送处理方法
func (s *QQBotService) handleSendMessage(req micro.Request) {
	req.RespondJSON(map[string]interface{}{"code": 0, "message": "success"})
}

func (s *QQBotService) handleSendC2CMessage(req micro.Request) {
	req.RespondJSON(map[string]interface{}{"code": 0, "message": "success"})
}

func (s *QQBotService) handleSendGroupMessage(req micro.Request) {
	req.RespondJSON(map[string]interface{}{"code": 0, "message": "success"})
}

func (s *QQBotService) handleSendChannelMessage(req micro.Request) {
	req.RespondJSON(map[string]interface{}{"code": 0, "message": "success"})
}

// GetOpenClawBotID 获取 OpenClaw Bot ID
func (s *QQBotService) GetOpenClawBotID(channelUserID string) (string, bool) {
	if s.channelMapper == nil {
		return "", false
	}
	return s.channelMapper.GetOpenClawBotID("qq", channelUserID)
}
