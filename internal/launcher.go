package internal

import (
	"context"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/channelmapper"
	channelmapperServer "github.com/risy007/yh-msg-gateway/internal/channelmapper/server"
	"github.com/risy007/yh-msg-gateway/internal/dify"
	"github.com/risy007/yh-msg-gateway/internal/feishu"
	"github.com/risy007/yh-msg-gateway/internal/fuiou"
	"github.com/risy007/yh-msg-gateway/internal/httphandler"
	"github.com/risy007/yh-msg-gateway/internal/middlewares"
	"github.com/risy007/yh-msg-gateway/internal/natsmq"
	"github.com/risy007/yh-msg-gateway/internal/openclaw"
	"github.com/risy007/yh-msg-gateway/internal/prtg"
	"github.com/risy007/yh-msg-gateway/internal/qqbot"
	"github.com/risy007/yh-msg-gateway/internal/routes"
	"github.com/risy007/yh-msg-gateway/internal/weixin"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

var Module = fx.Options(
	httphandler.Module,
	natsmq.Module,
	openclaw.Module,
	dify.Module,
	weixin.Module,
	prtg.Module,
	fuiou.Module,
	qqbot.Module,
	feishu.Module,
	channelmapper.Module,       // ChannelMapper 客户端
	channelmapperServer.Module, // ChannelMapper 服务端
	middlewares.Module,
	routes.Module,
	fx.Invoke(launcher),
)

func launcher(
	lifecycle fx.Lifecycle,
	logger *zap.Logger,
	mqService *natsmq.Service,
	//natsClient *nats.Conn,
	prtgService *prtg.Service,
	wxService *weixin.Service,
	appConfig *config.AppConfig,
	cfgMgr *config.ConfigManager,
	difyService *dify.DifyService,
	openclawService *openclaw.OpenclawService,
	fuiouService *fuiou.PushNotifyService,
	middlewares middlewares.Middlewares,
	routes routes.Routes,
	handler *httphandler.HttpHandler,
) {
	difyEnabled := false
	if difyService != nil {
		difyCfgGroup, err := cfgMgr.GetGroup(appConfig.AppName, appConfig.Env, "dify")
		if err != nil {
			logger.Warn("[Launcher] 获取 Dify 配置失败", zap.Error(err))
		} else {
			var difyConfig config.DifyConfig
			if err := difyCfgGroup.Unmarshal(&difyConfig); err == nil && difyConfig.BaseURL != "" && difyConfig.HandleWorkwxMsg {
				difyEnabled = true
			}
		}
	}
	openclawEnabled := false
	if openclawService != nil {
		weixinCfgGroup, err := cfgMgr.GetGroup("common", appConfig.Env, "weixin")
		if err != nil {
			logger.Warn("[Launcher] 获取企业微信配置失败", zap.Error(err))
		} else {
			var wxConfig config.WeixinConfig
			if err := weixinCfgGroup.Unmarshal(&wxConfig); err == nil {
				openclawConfig := wxConfig.Bots
				if openclawConfig.HandleWorkwxMsg {
					hasDefault := false
					for _, bot := range openclawConfig.List {
						if bot.UserID == "default" && bot.BaseURL != "" {
							hasDefault = true
							break
						}
					}
					openclawEnabled = hasDefault
				}
			}
		}
	}
	lifecycle.Append(fx.Hook{
		OnStart: func(context.Context) error {
			log := logger.With(zap.Namespace("[AppLauncher]")).Sugar()
			log.Info("启动应用......")
			go func() {
				err := prtgService.Start()
				if err != nil {
					logger.Error("[Launcher] 启动 PRTG 告警接收 服务", zap.String("error", err.Error()))
				}
			}()
			go func() {
				if wxService == nil {
					logger.Error("[Launcher] 企业微信服务未初始化")
					return
				}
				err := wxService.Start()
				if err != nil {
					logger.Error("[Launcher] 启动 企业微信 服务", zap.String("error", err.Error()))
				}
			}()
			go func() {
				if difyService == nil || !difyEnabled {
					logger.Warn("[Launcher] Dify服务未启用或未配置")
					return
				}
				err := difyService.Start()
				if err != nil {
					logger.Error("[Launcher] 启动 Dify接口 服务", zap.String("error", err.Error()))
				}
			}()
			go func() {
				if openclawService == nil || !openclawEnabled {
					logger.Warn("[Launcher] Openclaw服务未启用或未配置")
					return
				}
				err := openclawService.Start()
				if err != nil {
					logger.Error("[Launcher] 启动 Openclaw接口 服务", zap.String("error", err.Error()))
				}
			}()
			go func() {
				if fuiouService == nil {
					logger.Error("[Launcher] Fuiou服务未初始化")
					return
				}
				err := fuiouService.Start()
				if err != nil {
					logger.Error("[Launcher] 启动 Fuiou支付通知服务", zap.String("error", err.Error()))
				}
			}()
			go func() {
				if middlewares == nil || routes == nil || handler == nil {
					logger.Error("[Launcher] 中间件/路由/处理器未初始化")
					return
				}
				middlewares.Setup()
				routes.Setup()
				handler.Start()
			}()
			return nil
		},
		OnStop: func(context.Context) error {
			var eg errgroup.Group
			eg.Go(func() error {
				return prtgService.Stop()
			})
			eg.Go(func() error {
				return fuiouService.Stop()
			})
			eg.Go(func() error {
				return wxService.Stop()
			})
			eg.Go(func() error {
				return mqService.Stop()
			})
			eg.Go(func() error {
				return handler.Stop()
			})

			err := eg.Wait()
			if err != nil {
				return err
			}
			return nil
		},
	})
}
