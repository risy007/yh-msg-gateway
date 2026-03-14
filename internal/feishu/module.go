package feishu

import (
	"fmt"

	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/openclaw"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

var Module = fx.Module("feishu",
	fx.Provide(NewFeishuService),
	fx.Provide(NewFeishuRoute),
	fx.Invoke(func(lc fx.Lifecycle, logger *zap.Logger, cfgMgr *config.ConfigManager, appConfig *config.AppConfig, feishuSvc *FeishuService, openclawSvc *openclaw.OpenclawService) error {
		cfgGroup, err := cfgMgr.GetGroup(appConfig.AppName, appConfig.Env, "feishu")
		if err != nil {
			return fmt.Errorf("[feishu.module] 获取 Feishu 配置组失败: %w", err)
		}

		var cfg config.FeishuConfig
		if err := cfgGroup.Unmarshal(&cfg); err != nil {
			return fmt.Errorf("[feishu.module] 解析 feishu 配置失败: %w", err)
		}

		if !cfg.Enabled {
			logger.Info("[feishu.module] Feishu 未启用，跳过绑定")
			return nil
		}

		// 设置OpenClaw服务关联
		if openclawSvc != nil && cfg.EnableOpenClaw {
			feishuSvc.openclawSvc = openclawSvc
			logger.Info("[feishu.module] Feishu 与 OpenClaw 服务绑定成功")
		}

		// 启动服务
		if err := feishuSvc.Start(); err != nil {
			logger.Error("[feishu.module] 启动 Feishu 服务失败", zap.Error(err))
			return err
		}

		logger.Info("[feishu.module] Feishu 模块初始化完成",
			zap.Bool("enabled", cfg.Enabled),
			zap.Bool("enable_micro", cfg.EnableMicro),
			zap.Bool("enable_openclaw", cfg.EnableOpenClaw))

		return nil
	}),
)
