package routes

import (
	"github.com/labstack/echo/v4"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/httphandler"
	"github.com/risy007/yh-msg-gateway/internal/weixin"
	"github.com/xen0n/go-workwx/v2"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

type (
	wxInParams struct {
		fx.In
		Logger     *zap.Logger
		AppConfig  *config.AppConfig
		CfgMgr     *config.ConfigManager
		Handler    *httphandler.HttpHandler
		AppService *weixin.AppService
	}
	WeixinAppCallbackRoute struct {
		log     *zap.SugaredLogger
		handler *httphandler.HttpHandler
		service *weixin.AppService
	}
)

func NewWeixinAppCallbackRoute(in wxInParams) *WeixinAppCallbackRoute {
	log := in.Logger.With(zap.Namespace("[WeixinAppCallbackRoute]")).Sugar()
	route := WeixinAppCallbackRoute{
		log:     log,
		handler: in.Handler,
		service: in.AppService,
	}

	return &route
}
func (r WeixinAppCallbackRoute) Setup() {
	r.log.Info("注册 企业微信App Http 路由")
	if r.service == nil {
		r.log.Error("企业微信App服务未初始化，无法注册路由")
		return
	}
	cfg := r.service.GetConfig()
	hh, err := workwx.NewHTTPHandler(cfg.App.Token, cfg.App.EncodingAESKey, r.service)
	if err != nil {
		r.log.Error("创建企业微信回调处理器失败", zap.Error(err))
		return
	}
	api := r.handler.RouterV1.Group("/")
	{
		api.Any("wxcallback", echo.WrapHandler(hh))
	}
}
