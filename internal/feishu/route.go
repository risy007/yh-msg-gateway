package feishu

import (
	"fmt"
	"net/http"

	"github.com/labstack/echo/v4"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/httphandler"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

type (
	routeInParams struct {
		fx.In
		Logger    *zap.Logger
		Handler   *httphandler.HttpHandler
		FeishuSvc *FeishuService
		AppConfig *config.AppConfig
		CfgMgr    *config.ConfigManager
	}

	FeishuRoute struct {
		log       *zap.SugaredLogger
		handler   *httphandler.HttpHandler
		feishuSvc *FeishuService
		cfg       config.FeishuConfig
	}
)

// NewFeishuRoute 创建Feishu路由
func NewFeishuRoute(in routeInParams) *FeishuRoute {
	log := in.Logger.With(zap.Namespace("[FeishuRoute]")).Sugar()

	// 获取配置
	cfgGroup, err := in.CfgMgr.GetGroup(in.AppConfig.AppName, in.AppConfig.Env, "feishu")
	if err != nil {
		log.Warn("获取feishu配置失败", zap.Error(err))
	}

	var cfg config.FeishuConfig
	if err := cfgGroup.Unmarshal(&cfg); err != nil {
		log.Warn("解析feishu配置失败", zap.Error(err))
	}

	route := &FeishuRoute{
		log:       log,
		handler:   in.Handler,
		feishuSvc: in.FeishuSvc,
		cfg:       cfg,
	}

	return route
}

// Setup 注册HTTP路由
func (r *FeishuRoute) Setup() {
	if !r.cfg.Enabled {
		r.log.Info("Feishu服务未启用，跳过注册路由")
		return
	}

	r.log.Info("注册Feishu HTTP路由", zap.String("path", r.cfg.WebhookPath))

	// 获取webhook路径
	webhookPath := r.cfg.WebhookPath
	if webhookPath == "" {
		webhookPath = "/feishu"
	}

	// 注册路由 - 支持所有用户配置的bot
	api := r.handler.RouterV1.Group(webhookPath)

	// 为每个用户配置注册webhook处理
	for _, userCfg := range r.cfg.Users {
		if !userCfg.Enabled {
			continue
		}

		r.registerWebhookHandler(api, userCfg)
	}

	// 如果没有用户配置但有全局配置，使用全局配置
	if len(r.cfg.Users) == 0 && r.cfg.AppID != "" {
		r.registerDefaultWebhookHandler(api)
	}

	r.log.Info("Feishu HTTP路由注册完成")
}

// registerWebhookHandler 为特定用户注册webhook处理器
func (r *FeishuRoute) registerWebhookHandler(api *echo.Group, userCfg config.FeishuUserConfig) {
	path := fmt.Sprintf("/%s", userCfg.UserID)

	r.log.Info("注册webhook处理器",
		zap.String("user_id", userCfg.UserID),
		zap.String("path", path))

	api.POST(path, func(c echo.Context) error {
		return r.handleWebhook(c, userCfg.UserID)
	})
}

// registerDefaultWebhookHandler 注册默认webhook处理器
func (r *FeishuRoute) registerDefaultWebhookHandler(api *echo.Group) {
	r.log.Info("注册默认webhook处理器")

	api.POST("", func(c echo.Context) error {
		return r.handleWebhook(c, "default")
	})

	// 也注册根路径
	api.POST("/", func(c echo.Context) error {
		return r.handleWebhook(c, "default")
	})
}

// handleWebhook 处理webhook请求
func (r *FeishuRoute) handleWebhook(c echo.Context, userID string) error {
	if r.feishuSvc == nil {
		r.log.Error("Feishu服务未初始化")
		return c.String(http.StatusServiceUnavailable, "Service Unavailable")
	}

	// 读取请求体
	body, err := c.Request().GetBody()
	if err != nil {
		r.log.Error("读取请求体失败", zap.Error(err))
		return c.String(http.StatusBadRequest, "Bad Request")
	}
	defer body.Close()

	bodyBytes := make([]byte, c.Request().ContentLength)
	_, err = body.Read(bodyBytes)
	if err != nil {
		r.log.Error("读取请求体失败", zap.Error(err))
		return c.String(http.StatusBadRequest, "Bad Request")
	}

	// 设置事件处理器
	if err := r.feishuSvc.SetupEventHandlers(userID); err != nil {
		r.log.Error("设置事件处理器失败", zap.Error(err))
		return c.String(http.StatusInternalServerError, "Internal Server Error")
	}

	// 调用飞书处理器
	handler := r.feishuSvc.HTTPHandler(userID)
	resp := handler(bodyBytes)

	return c.String(http.StatusOK, string(resp))
}
