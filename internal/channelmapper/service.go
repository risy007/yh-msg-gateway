package channelmapper

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/allegro/bigcache/v3"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
	"github.com/risy007/yh-msg-gateway/internal/channelmapper/model"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

type (
	channelMapperInParams struct {
		fx.In
		Logger *zap.Logger
		Ctx    context.Context
		NC     *nats.Conn
	}

	// ChannelMapper 渠道用户映射服务
	ChannelMapper struct {
		mu    sync.RWMutex
		log   *zap.Logger
		ctx   context.Context
		nc    *nats.Conn
		cache *bigcache.BigCache
		// 内存存储，实际生产环境应该使用数据库
		mappings map[string]*model.UserMapping // key: channel:channel_user_id
		micro    micro.Service
	}
)

// NewChannelMapper 创建渠道映射服务
func NewChannelMapper(in channelMapperInParams) (*ChannelMapper, error) {
	log := in.Logger.With(zap.Namespace("[ChannelMapper]"))

	// 初始化缓存
	cacheCfg := bigcache.DefaultConfig(30 * time.Minute)
	cache, err := bigcache.New(in.Ctx, cacheCfg)
	if err != nil {
		return nil, fmt.Errorf("初始化缓存失败: %w", err)
	}

	mapper := &ChannelMapper{
		log:      log,
		ctx:      in.Ctx,
		nc:       in.NC,
		cache:    cache,
		mappings: make(map[string]*model.UserMapping),
	}

	log.Info("ChannelMapper 服务初始化完成")
	return mapper, nil
}

// Start 启动服务
func (cm *ChannelMapper) Start() error {
	cm.log.Info("启动 ChannelMapper 服务")

	// 注册 NATS micro 服务
	if cm.nc != nil {
		if err := cm.registerMicroService(); err != nil {
			cm.log.Error("注册NATS micro服务失败", zap.Error(err))
			return err
		}
	}

	return nil
}

// Stop 停止服务
func (cm *ChannelMapper) Stop() error {
	cm.log.Info("停止 ChannelMapper 服务")
	if cm.micro != nil {
		return cm.micro.Stop()
	}
	return nil
}

// getKey 生成存储key
func getKey(channel, channelUserID string) string {
	return strings.ToLower(channel) + ":" + channelUserID
}

// Lookup 查询用户映射
func (cm *ChannelMapper) Lookup(channel, channelUserID string) (*model.UserMapping, bool) {
	key := getKey(channel, channelUserID)

	// 先查缓存
	if data, err := cm.cache.Get(key); err == nil {
		var mapping model.UserMapping
		if err := json.Unmarshal(data, &mapping); err == nil {
			cm.log.Debug("从缓存找到用户映射",
				zap.String("channel", channel),
				zap.String("channel_user_id", channelUserID))
			return &mapping, true
		}
	}

	// 查内存
	cm.mu.RLock()
	mapping, exists := cm.mappings[key]
	cm.mu.RUnlock()

	if exists {
		// 写入缓存
		if data, err := json.Marshal(mapping); err == nil {
			cm.cache.Set(key, data)
		}
		return mapping, true
	}

	return nil, false
}

// Bind 绑定用户映射
func (cm *ChannelMapper) Bind(systemUserID, channel, channelUserID string, metadata map[string]string) error {
	key := getKey(channel, channelUserID)

	mapping := &model.UserMapping{
		SystemUserID:  systemUserID,
		Channel:       channel,
		ChannelUserID: channelUserID,
		CreatedAt:     time.Now(),
		UpdatedAt:     time.Now(),
		Metadata:      metadata,
	}

	cm.mu.Lock()
	cm.mappings[key] = mapping
	cm.mu.Unlock()

	// 写入缓存
	if data, err := json.Marshal(mapping); err == nil {
		cm.cache.Set(key, data)
	}

	cm.log.Info("绑定用户映射成功",
		zap.String("system_user_id", systemUserID),
		zap.String("channel", channel),
		zap.String("channel_user_id", channelUserID))

	return nil
}

// Unbind 解绑用户映射
func (cm *ChannelMapper) Unbind(channel, channelUserID string) error {
	key := getKey(channel, channelUserID)

	cm.mu.Lock()
	delete(cm.mappings, key)
	cm.mu.Unlock()

	// 删除缓存
	cm.cache.Delete(key)

	cm.log.Info("解绑用户映射成功",
		zap.String("channel", channel),
		zap.String("channel_user_id", channelUserID))

	return nil
}

// ListBySystemUserID 根据系统用户ID列出所有映射
func (cm *ChannelMapper) ListBySystemUserID(systemUserID string) []model.UserMapping {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	var result []model.UserMapping
	for _, mapping := range cm.mappings {
		if mapping.SystemUserID == systemUserID {
			result = append(result, *mapping)
		}
	}
	return result
}

// ListByChannel 根据渠道列出映射
func (cm *ChannelMapper) ListByChannel(channel string, page, pageSize int) ([]model.UserMapping, int) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	var allMappings []model.UserMapping
	for _, mapping := range cm.mappings {
		if mapping.Channel == channel {
			allMappings = append(allMappings, *mapping)
		}
	}

	total := len(allMappings)

	// 分页
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	start := (page - 1) * pageSize
	end := start + pageSize

	if start >= total {
		return []model.UserMapping{}, total
	}
	if end > total {
		end = total
	}

	return allMappings[start:end], total
}

// GetOrCreateSystemUserID 获取或创建系统用户ID
func (cm *ChannelMapper) GetOrCreateSystemUserID(channel, channelUserID string) string {
	mapping, exists := cm.Lookup(channel, channelUserID)
	if exists {
		return mapping.SystemUserID
	}

	// 创建新的系统用户ID
	newSystemUserID := fmt.Sprintf("%s_%s_%d", channel, channelUserID, time.Now().Unix())
	cm.Bind(newSystemUserID, channel, channelUserID, nil)

	return newSystemUserID
}

// GetOpenClawBotID 获取用户的 OpenClaw Bot ID
func (cm *ChannelMapper) GetOpenClawBotID(channel, channelUserID string) (string, bool) {
	mapping, exists := cm.Lookup(channel, channelUserID)
	if !exists {
		return "", false
	}

	if mapping.OpenClawBotID == "" {
		return "", false
	}

	return mapping.OpenClawBotID, true
}

// SetOpenClawBotID 设置用户的 OpenClaw Bot ID
func (cm *ChannelMapper) SetOpenClawBotID(systemUserID, openclawBotID string) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	// 查找所有该 systemUserID 的映射
	found := false
	for key, mapping := range cm.mappings {
		if mapping.SystemUserID == systemUserID {
			mapping.OpenClawBotID = openclawBotID
			mapping.UpdatedAt = time.Now()
			cm.mappings[key] = mapping
			found = true

			// 更新缓存
			if data, err := json.Marshal(mapping); err == nil {
				cm.cache.Set(key, data)
			}
		}
	}

	if !found {
		return fmt.Errorf("未找到 system_user_id: %s 的映射", systemUserID)
	}

	cm.log.Info("设置 OpenClaw Bot ID 成功",
		zap.String("system_user_id", systemUserID),
		zap.String("openclaw_bot_id", openclawBotID))

	return nil
}
