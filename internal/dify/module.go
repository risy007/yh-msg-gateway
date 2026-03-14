package dify

import (
	"fmt"

	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/weixin"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

var Module = fx.Module("dify",
	fx.Provide(NewDifyService),
	fx.Invoke(func(lc fx.Lifecycle, logger *zap.Logger, cfgMgr *config.ConfigManager, appConfig *config.AppConfig, difySvc *DifyService, appSvc *weixin.AppService) error {
		difyCfgGroup, err := cfgMgr.GetGroup(appConfig.AppName, appConfig.Env, "dify")
		if err != nil {
			return fmt.Errorf("[dify.module] 获取 Dify 配置组失败: %w", err)
		}
		var difyConfig config.DifyConfig
		if err := difyCfgGroup.Unmarshal(&difyConfig); err != nil {
			return fmt.Errorf("[dify.module] 解析 dify 配置失败: %w", err)
		}

		if difyConfig.BaseURL == "" {
			logger.Info("[dify.module] Dify BaseURL 未配置，跳过绑定")
			return nil
		}

		if !difyConfig.HandleWorkwxMsg {
			logger.Info("[dify.module] HandleWorkwxMsg 未启用，跳过绑定")
			return nil
		}

		if difySvc == nil || appSvc == nil {
			logger.Warn("[dify.module] DifyService 或 AppService 未初始化，跳过绑定")
			return nil
		}
		appSvc.AddHandler(difySvc)
		difySvc.SetAppService(appSvc)
		logger.Info("[dify.module] DifyService 与 AppService 绑定成功")
		return nil
	}),
)
