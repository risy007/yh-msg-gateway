package openclaw

import (
	"fmt"

	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/weixin"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

var Module = fx.Module("openclaw",
	fx.Provide(NewOpenclawService),
	fx.Invoke(func(lc fx.Lifecycle, logger *zap.Logger, cfgMgr *config.ConfigManager, appConfig *config.AppConfig, openclawSvc *OpenclawService, appSvc *weixin.AppService) error {
		weixinCfgGroup, err := cfgMgr.GetGroup("common", appConfig.Env, "weixin")
		if err != nil {
			return fmt.Errorf("[openclaw.module] 获取 Weixin 配置组失败: %w", err)
		}
		var wxConfig config.WeixinConfig
		if err := weixinCfgGroup.Unmarshal(&wxConfig); err != nil {
			return fmt.Errorf("[openclaw.module] 解析 weixin 配置失败: %w", err)
		}
		openclawConfig := wxConfig.Bots

		hasDefault := false
		for _, bot := range openclawConfig.List {
			if bot.UserID == "default" && bot.BaseURL != "" {
				hasDefault = true
				break
			}
		}

		if !hasDefault {
			logger.Info("[openclaw.module] Openclaw 默认 Bot (default) 未配置，跳过绑定")
			return nil
		}

		if !openclawConfig.HandleWorkwxMsg {
			logger.Info("[openclaw.module] HandleWorkwxMsg 未启用，跳过绑定")
			return nil
		}

		if openclawSvc == nil || appSvc == nil {
			logger.Warn("[openclaw.module] OpenclawService 或 AppService 未初始化，跳过绑定")
			return nil
		}
		appSvc.AddHandler(openclawSvc)
		openclawSvc.SetAppService(appSvc)
		logger.Info("[openclaw.module] OpenclawService 与 AppService 绑定成功")
		return nil
	}),
)
