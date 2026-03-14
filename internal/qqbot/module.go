package qqbot

import (
	"fmt"

	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/openclaw"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

var Module = fx.Module("qqbot",
	fx.Provide(NewQQBotService),
	fx.Provide(NewQQBotRoute),
	fx.Invoke(func(lc fx.Lifecycle, logger *zap.Logger, cfgMgr *config.ConfigManager, appConfig *config.AppConfig, qqbotSvc *QQBotService, openclawSvc *openclaw.OpenclawService) error {
		cfgGroup, err := cfgMgr.GetGroup(appConfig.AppName, appConfig.Env, "qqbot")
		if err != nil {
			return fmt.Errorf("[qqbot.module] 获取 QQBot 配置组失败: %w", err)
		}

		var cfg config.QQBotConfig
		if err := cfgGroup.Unmarshal(&cfg); err != nil {
			return fmt.Errorf("[qqbot.module] 解析 qqbot 配置失败: %w", err)
		}

		if !cfg.Enabled {
			logger.Info("[qqbot.module] QQBot 未启用，跳过绑定")
			return nil
		}

		// 设置OpenClaw服务关联
		if openclawSvc != nil && cfg.EnableOpenClaw {
			qqbotSvc.openclawSvc = openclawSvc
			logger.Info("[qqbot.module] QQBot 与 OpenClaw 服务绑定成功")
		}

		// 启动服务
		if err := qqbotSvc.Start(); err != nil {
			logger.Error("[qqbot.module] 启动 QQBot 服务失败", zap.Error(err))
			return err
		}

		logger.Info("[qqbot.module] QQBot 模块初始化完成",
			zap.Bool("enabled", cfg.Enabled),
			zap.Bool("enable_micro", cfg.EnableMicro),
			zap.Bool("enable_openclaw", cfg.EnableOpenClaw))

		return nil
	}),
)
