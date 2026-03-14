package qqbot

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
		QQBotSvc  *QQBotService
		AppConfig *config.AppConfig
		CfgMgr    *config.ConfigManager
	}

	QQBotRoute struct {
		log      *zap.SugaredLogger
		handler  *httphandler.HttpHandler
		qqbotSvc *QQBotService
		cfg      config.QQBotConfig
	}
)

// NewQQBotRoute 创建QQBot路由
func NewQQBotRoute(in routeInParams) *QQBotRoute {
	log := in.Logger.With(zap.Namespace("[QQBotRoute]")).Sugar()

	// 获取配置
	cfgGroup, err := in.CfgMgr.GetGroup(in.AppConfig.AppName, in.AppConfig.Env, "qqbot")
	if err != nil {
		log.Warn("获取qqbot配置失败", zap.Error(err))
	}

	var cfg config.QQBotConfig
	if err := cfgGroup.Unmarshal(&cfg); err != nil {
		log.Warn("解析qqbot配置失败", zap.Error(err))
	}

	route := &QQBotRoute{
		log:      log,
		handler:  in.Handler,
		qqbotSvc: in.QQBotSvc,
		cfg:      cfg,
	}

	return route
}

// Setup 注册HTTP路由
func (r *QQBotRoute) Setup() {
	if !r.cfg.Enabled {
		r.log.Info("QQBot服务未启用，跳过注册路由")
		return
	}

	r.log.Info("注册QQBot HTTP路由", zap.String("path", r.cfg.WebhookPath))

	// 获取webhook路径
	webhookPath := r.cfg.WebhookPath
	if webhookPath == "" {
		webhookPath = "/qqbot"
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

	r.log.Info("QQBot HTTP路由注册完成")
}

// registerWebhookHandler 为特定用户注册webhook处理器
func (r *QQBotRoute) registerWebhookHandler(api *echo.Group, userCfg config.QQBotUserConfig) {
	path := fmt.Sprintf("/%s", userCfg.UserID)

	r.log.Info("注册webhook处理器",
		zap.String("user_id", userCfg.UserID),
		zap.String("path", path))

	api.POST(path, func(c echo.Context) error {
		return r.handleWebhook(c, userCfg.UserID, userCfg.AppID, userCfg.Token)
	})
}

// registerDefaultWebhookHandler 注册默认webhook处理器
func (r *QQBotRoute) registerDefaultWebhookHandler(api *echo.Group) {
	r.log.Info("注册默认webhook处理器")

	api.POST("", func(c echo.Context) error {
		return r.handleWebhook(c, "default", r.cfg.AppID, r.cfg.Token)
	})

	// 也注册根路径
	api.POST("/", func(c echo.Context) error {
		return r.handleWebhook(c, "default", r.cfg.AppID, r.cfg.Token)
	})
}

// handleWebhook 处理webhook请求
func (r *QQBotRoute) handleWebhook(c echo.Context, userID, appID, token string) error {
	if r.qqbotSvc == nil {
		r.log.Error("QQBot服务未初始化")
		return c.String(http.StatusServiceUnavailable, "Service Unavailable")
	}

	// 设置事件处理器
	if err := r.qqbotSvc.SetupEventHandlers(appID); err != nil {
		r.log.Error("设置事件处理器失败", zap.Error(err))
		return c.String(http.StatusInternalServerError, "Internal Server Error")
	}

	// 调用botgo的webhook处理器
	handler := r.qqbotSvc.HTTPHandler(appID, token)
	handler(c.Response().Writer, c.Request())

	return nil
}
