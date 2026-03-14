package natsmq

import (
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/risy007/kmyh-config"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"sync"
)

type (
	natsInParams struct {
		fx.In
		Logger    *zap.Logger
		CfgMgr    *config.ConfigManager
		AppConfig *config.AppConfig
	}
	natsOutResult struct {
		fx.Out
		Service *Service
		NC      *nats.Conn
	}

	Service struct {
		mu  sync.RWMutex
		log *zap.Logger
		cfg *config.NatsConfig

		once sync.Once
		nc   *nats.Conn
	}
)

func (s *Service) Start() error {
	var err error
	s.once.Do(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		nc, e := nats.Connect(s.cfg.Address)
		if e != nil {
			err = e
			return
		}
		s.nc = nc
		s.log.Info("[nats-Start] nats 初始化连接成功", zap.String("address", s.cfg.Address))
	})
	return err
}

func (s *Service) Stop() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nc != nil {
		s.nc.Close()
	}
	return nil
}

func (s *Service) GetConn() *nats.Conn {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nc
}

func (s *Service) Publish(subject string, data []byte) error {
	s.mu.RLock()
	nc := s.nc
	s.mu.RUnlock()

	if nc == nil {
		return nats.ErrConnectionClosed
	}
	return nc.Publish(subject, data)
}

// newService - Create service
func NewService(in natsInParams) (natsOutResult, error) {
	CfgGroup, err := in.CfgMgr.GetGroup("common", in.AppConfig.Env, "nats")
	if err != nil {
		return natsOutResult{}, fmt.Errorf("获取 NATS 配置组失败: %w", err)
	}

	// 反序列化到结构体
	var conf config.NatsConfig
	if err := CfgGroup.Unmarshal(&conf); err != nil {
		in.Logger.Warn("解析配置失败", zap.Error(err))
	}

	s := &Service{
		log: in.Logger.With(zap.Namespace("Nats-Service")),
		cfg: &conf,
	}

	// 监听配置变更
	CfgGroup.OnChange(func() {
		in.Logger.Info("NATS 配置已更新，尝试重连...")
		var newConf config.NatsConfig
		if err := CfgGroup.Unmarshal(&newConf); err != nil {
			in.Logger.Error("解析新 NATS 配置失败", zap.Error(err))
			return
		}

		s.mu.Lock()
		oldAddr := s.cfg.Address
		s.cfg = &newConf
		s.mu.Unlock()

		if oldAddr != newConf.Address {
			in.Logger.Info("NATS 地址变更，正在重新连接...", zap.String("old", oldAddr), zap.String("new", newConf.Address))
			s.mu.Lock()
			if s.nc != nil {
				s.nc.Close()
			}
			nc, err := nats.Connect(newConf.Address)
			if err != nil {
				in.Logger.Error("NATS 重连失败", zap.Error(err))
				s.mu.Unlock()
				return
			}
			s.nc = nc
			s.mu.Unlock()
			in.Logger.Info("NATS 重连成功")
		}
	})

	err = s.Start()
	if err != nil {
		in.Logger.Error("[natsmq]", zap.String("error", err.Error()))
		return natsOutResult{}, err
	}
	return natsOutResult{
		Service: s,
		NC:      s.nc,
	}, nil
}
