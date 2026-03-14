package feishu

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/allegro/bigcache/v3"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/channelmapper"
	"github.com/risy007/yh-msg-gateway/internal/feishu/model"
	"github.com/risy007/yh-msg-gateway/internal/natsmq"
	"github.com/risy007/yh-msg-gateway/internal/openclaw"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

type (
	feishuInParams struct {
		fx.In
		Logger        *zap.Logger
		AppConfig     *config.AppConfig
		CfgMgr        *config.ConfigManager
		Ctx           context.Context
		NC            *nats.Conn
		NatsMqService *natsmq.Service
		OpenclawSvc   *openclaw.OpenclawService `optional:"true"`
		ChannelMapper *channelmapper.ChannelMapper
	}

	// FeishuService 飞书机器人服务
	FeishuService struct {
		mu            sync.RWMutex
		log           *zap.Logger
		cfg           config.FeishuConfig
		ctx           context.Context
		nc            *nats.Conn
		natsMqService *natsmq.Service
		openclawSvc   *openclaw.OpenclawService
		channelMapper *channelmapper.ChannelMapper

		// 飞书客户端
		clientMap     map[string]*lark.Client                // user_id -> Client
		dispatcherMap map[string]*dispatcher.EventDispatcher // user_id -> EventDispatcher

		// 会话管理
		cache      *bigcache.BigCache
		sessionMap map[string]*model.SessionInfo

		// NATS micro
		micro micro.Service
	}
)

// NewFeishuService 创建飞书机器人服务
func NewFeishuService(in feishuInParams) (*FeishuService, error) {
	log := in.Logger.With(zap.Namespace("[FeishuService]"))

	// 从配置中心获取配置
	cfgGroup, err := in.CfgMgr.GetGroup(in.AppConfig.AppName, in.AppConfig.Env, "feishu")
	if err != nil {
		return nil, fmt.Errorf("获取feishu配置组失败: %w", err)
	}

	var cfg config.FeishuConfig
	if err := cfgGroup.Unmarshal(&cfg); err != nil {
		log.Warn("解析feishu配置失败，使用默认配置", zap.Error(err))
		cfg = getDefaultConfig()
	}

	if !cfg.Enabled {
		log.Info("Feishu服务未启用")
		return &FeishuService{cfg: cfg, log: log}, nil
	}

	// 设置默认值
	if cfg.WebhookPath == "" {
		cfg.WebhookPath = "/feishu"
	}
	if cfg.SessionPrefix == "" {
		cfg.SessionPrefix = "feishu"
	}
	if cfg.MicroServiceName == "" {
		cfg.MicroServiceName = "feishu"
	}
	if cfg.MicroVersion == "" {
		cfg.MicroVersion = "1.0.0"
	}
	if cfg.AckMessage == "" {
		cfg.AckMessage = "我已经收到了您发来的消息，正抓紧时间处理，等有结果了再报告您！"
	}
	if cfg.TimeoutMessage == "" {
		cfg.TimeoutMessage = "后端执行任务超时了，请稍后重试或联系管理员。"
	}
	if cfg.UnknownCmdMsg == "" {
		cfg.UnknownCmdMsg = "抱歉，我不理解您的指令。"
	}

	// 初始化缓存
	cacheCfg := bigcache.DefaultConfig(30 * time.Minute)
	cache, err := bigcache.New(in.Ctx, cacheCfg)
	if err != nil {
		return nil, fmt.Errorf("初始化BigCache失败: %w", err)
	}

	service := &FeishuService{
		log:           log,
		cfg:           cfg,
		ctx:           in.Ctx,
		nc:            in.NC,
		natsMqService: in.NatsMqService,
		openclawSvc:   in.OpenclawSvc,
		channelMapper: in.ChannelMapper,
		clientMap:     make(map[string]*lark.Client),
		dispatcherMap: make(map[string]*dispatcher.EventDispatcher),
		cache:         cache,
		sessionMap:    make(map[string]*model.SessionInfo),
	}

	// 初始化所有用户配置的机器人
	if err := service.initBots(); err != nil {
		return nil, fmt.Errorf("初始化飞书机器人失败: %w", err)
	}

	// 监听配置变更
	cfgGroup.OnChange(func() {
		log.Info("Feishu配置已更新，正在应用变更...")
		var newCfg config.FeishuConfig
		if err := cfgGroup.Unmarshal(&newCfg); err != nil {
			log.Error("解析新Feishu配置失败", zap.Error(err))
			return
		}
		service.mu.Lock()
		service.cfg = newCfg
		service.mu.Unlock()

		// 重新初始化bots
		if err := service.initBots(); err != nil {
			log.Error("重新初始化飞书机器人失败", zap.Error(err))
		}
	})

	log.Info("Feishu服务初始化完成",
		zap.Bool("enabled", cfg.Enabled),
		zap.Bool("enable_micro", cfg.EnableMicro),
		zap.Bool("enable_openclaw", cfg.EnableOpenClaw),
		zap.Bool("session_shared", cfg.SessionShared),
		zap.Int("user_count", len(cfg.Users)))

	return service, nil
}

// getDefaultConfig 返回默认配置
func getDefaultConfig() config.FeishuConfig {
	return config.FeishuConfig{
		Enabled:          false,
		WebhookPath:      "/feishu",
		SessionPrefix:    "feishu",
		MicroServiceName: "feishu",
		MicroVersion:     "1.0.0",
		AckMessage:       "我已经收到了您发来的消息，正抓紧时间处理，等有结果了再报告您！",
		TimeoutMessage:   "后端执行任务超时了，请稍后重试或联系管理员。",
		UnknownCmdMsg:    "抱歉，我不理解您的指令。",
	}
}

// initBots 初始化所有用户配置的机器人
func (s *FeishuService) initBots() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 清空现有配置
	s.clientMap = make(map[string]*lark.Client)
	s.dispatcherMap = make(map[string]*dispatcher.EventDispatcher)

	// 如果有全局配置，使用全局配置作为default
	if s.cfg.AppID != "" && s.cfg.AppSecret != "" {
		if err := s.initBot("default", s.cfg.AppID, s.cfg.AppSecret, s.cfg.EncryptKey, s.cfg.VerificationToken); err != nil {
			s.log.Error("初始化默认Feishu Bot失败", zap.Error(err))
		}
	}

	// 初始化每个用户的机器人
	for _, userCfg := range s.cfg.Users {
		if !userCfg.Enabled {
			continue
		}
		if err := s.initBot(userCfg.UserID, userCfg.AppID, userCfg.AppSecret, userCfg.EncryptKey, userCfg.VerificationToken); err != nil {
			s.log.Error("初始化用户Feishu Bot失败",
				zap.String("user_id", userCfg.UserID),
				zap.Error(err))
		}
	}

	return nil
}

// initBot 初始化单个机器人
func (s *FeishuService) initBot(userID, appID, appSecret, encryptKey, verificationToken string) error {
	if appID == "" || appSecret == "" {
		return fmt.Errorf("app_id或app_secret为空")
	}

	// 创建飞书客户端
	client := lark.NewClient(appID, appSecret)

	// 创建事件分发器
	dispatcher := dispatcher.NewEventDispatcher(encryptKey, verificationToken)

	s.clientMap[userID] = client
	s.dispatcherMap[userID] = dispatcher

	s.log.Info("Feishu Bot初始化成功",
		zap.String("user_id", userID),
		zap.String("app_id", appID))

	return nil
}

// Start 启动服务
func (s *FeishuService) Start() error {
	if !s.cfg.Enabled {
		s.log.Info("Feishu服务未启用，跳过启动")
		return nil
	}

	s.log.Info("启动Feishu服务")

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
func (s *FeishuService) Stop() error {
	s.log.Info("停止Feishu服务")

	// 停止micro服务
	if s.micro != nil {
		return s.micro.Stop()
	}

	return nil
}

// GetConfig 获取配置
func (s *FeishuService) GetConfig() config.FeishuConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg
}

// GetWebhookPath 获取webhook路径
func (s *FeishuService) GetWebhookPath() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg.WebhookPath
}

// GetClient 获取指定用户的客户端
func (s *FeishuService) GetClient(userID string) (*lark.Client, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// 先尝试获取指定用户的客户端
	if client, ok := s.clientMap[userID]; ok {
		return client, true
	}

	// 尝试获取default
	if client, ok := s.clientMap["default"]; ok {
		return client, true
	}

	return nil, false
}

// GetDispatcher 获取指定用户的事件分发器
func (s *FeishuService) GetDispatcher(userID string) (*dispatcher.EventDispatcher, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// 先尝试获取指定用户的分发器
	if dispatcher, ok := s.dispatcherMap[userID]; ok {
		return dispatcher, true
	}

	// 尝试获取default
	if dispatcher, ok := s.dispatcherMap["default"]; ok {
		return dispatcher, true
	}

	return nil, false
}

// GetUserConfig 获取用户配置
func (s *FeishuService) GetUserConfig(userID string) (config.FeishuUserConfig, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for _, user := range s.cfg.Users {
		if user.UserID == userID {
			return user, true
		}
	}

	return config.FeishuUserConfig{}, false
}

// GetOpenClawBotID 获取用户对应的OpenClaw Bot ID
// channelUserID 是渠道用户ID（飞书用户OpenID）
func (s *FeishuService) GetOpenClawBotID(channelUserID string) (string, bool) {
	if s.channelMapper == nil {
		return "", false
	}
	return s.channelMapper.GetOpenClawBotID("feishu", channelUserID)
}
