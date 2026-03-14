package server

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
	"go.uber.org/fx"
	"go.uber.org/zap"
)

// ChannelMapperServer ChannelMapper 远程服务端
type ChannelMapperServer struct {
	mu       sync.RWMutex
	log      *zap.Logger
	ctx      context.Context
	nc       *nats.Conn
	cache    *bigcache.BigCache
	mappings map[string]*UserMapping // key: channel:channel_user_id
	micro    micro.Service
}

type serverInParams struct {
	fx.In
	Logger *zap.Logger
	Ctx    context.Context
	NC     *nats.Conn
}

// NewChannelMapperServer 创建 ChannelMapper 服务端
func NewChannelMapperServer(in serverInParams) (*ChannelMapperServer, error) {
	log := in.Logger.With(zap.Namespace("[ChannelMapperServer]"))

	// 初始化缓存
	cacheCfg := bigcache.DefaultConfig(30 * time.Minute)
	cache, err := bigcache.New(in.Ctx, cacheCfg)
	if err != nil {
		return nil, fmt.Errorf("初始化缓存失败: %w", err)
	}

	server := &ChannelMapperServer{
		log:      log,
		ctx:      in.Ctx,
		nc:       in.NC,
		cache:    cache,
		mappings: make(map[string]*UserMapping),
	}

	log.Info("ChannelMapperServer 初始化完成")
	return server, nil
}

// Start 启动服务端
func (s *ChannelMapperServer) Start() error {
	s.log.Info("启动 ChannelMapperServer")

	if s.nc == nil {
		return fmt.Errorf("NATS 连接未初始化")
	}

	if err := s.registerMicroService(); err != nil {
		s.log.Error("注册NATS micro服务失败", zap.Error(err))
		return err
	}

	return nil
}

// Stop 停止服务端
func (s *ChannelMapperServer) Stop() error {
	s.log.Info("停止 ChannelMapperServer")
	if s.micro != nil {
		return s.micro.Stop()
	}
	return nil
}

// registerMicroService 注册NATS micro服务
func (s *ChannelMapperServer) registerMicroService() error {
	s.log.Info("注册 ChannelMapper NATS micro 服务")

	srv, err := micro.AddService(s.nc, micro.Config{
		Name:        "channelmapper",
		Version:     "1.0.0",
		Description: "渠道用户映射服务",
	})
	if err != nil {
		return err
	}

	s.micro = srv
	grp := srv.AddGroup("channelmapper")

	// 注册用户相关端点
	grp.AddEndpoint("user.lookup", micro.HandlerFunc(s.handleLookup))
	grp.AddEndpoint("user.bind", micro.HandlerFunc(s.handleBind))
	grp.AddEndpoint("user.unbind", micro.HandlerFunc(s.handleUnbind))
	grp.AddEndpoint("user.list", micro.HandlerFunc(s.handleList))
	grp.AddEndpoint("user.get_or_create", micro.HandlerFunc(s.handleGetOrCreate))

	// 注册OpenClaw相关端点
	grp.AddEndpoint("openclaw.get_bot_id", micro.HandlerFunc(s.handleGetOpenClawBotID))
	grp.AddEndpoint("openclaw.set_bot_id", micro.HandlerFunc(s.handleSetOpenClawBotID))

	s.log.Info("ChannelMapper NATS micro 服务注册成功")
	return nil
}

// getKey 生成存储key
func getKey(channel, channelUserID string) string {
	return strings.ToLower(channel) + ":" + channelUserID
}

// handleLookup 处理查询请求
func (s *ChannelMapperServer) handleLookup(req micro.Request) {
	var request LookupRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	mapping, found := s.lookup(request.Channel, request.ChannelUserID)

	response := LookupResponse{
		Found: found,
	}
	if found {
		response.SystemUserID = mapping.SystemUserID
		response.Mapping = mapping
	}

	req.RespondJSON(response)
}

// lookup 查询用户映射
func (s *ChannelMapperServer) lookup(channel, channelUserID string) (*UserMapping, bool) {
	key := getKey(channel, channelUserID)

	// 先查缓存
	if data, err := s.cache.Get(key); err == nil {
		var mapping UserMapping
		if err := json.Unmarshal(data, &mapping); err == nil {
			s.log.Debug("从缓存找到用户映射",
				zap.String("channel", channel),
				zap.String("channel_user_id", channelUserID))
			return &mapping, true
		}
	}

	// 查内存
	s.mu.RLock()
	mapping, exists := s.mappings[key]
	s.mu.RUnlock()

	if exists {
		// 写入缓存
		if data, err := json.Marshal(mapping); err == nil {
			s.cache.Set(key, data)
		}
		return mapping, true
	}

	return nil, false
}

// handleBind 处理绑定请求
func (s *ChannelMapperServer) handleBind(req micro.Request) {
	var request BindRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if request.SystemUserID == "" || request.Channel == "" || request.ChannelUserID == "" {
		req.Error("400", "Missing required fields", nil)
		return
	}

	if err := s.bind(request.SystemUserID, request.Channel, request.ChannelUserID, request.Metadata); err != nil {
		s.log.Error("绑定失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(BindResponse{Success: true})
}

// bind 绑定用户映射
func (s *ChannelMapperServer) bind(systemUserID, channel, channelUserID string, metadata map[string]string) error {
	key := getKey(channel, channelUserID)

	mapping := &UserMapping{
		SystemUserID:  systemUserID,
		Channel:       channel,
		ChannelUserID: channelUserID,
		CreatedAt:     time.Now(),
		UpdatedAt:     time.Now(),
		Metadata:      metadata,
	}

	s.mu.Lock()
	s.mappings[key] = mapping
	s.mu.Unlock()

	// 写入缓存
	if data, err := json.Marshal(mapping); err == nil {
		s.cache.Set(key, data)
	}

	s.log.Info("绑定用户映射成功",
		zap.String("system_user_id", systemUserID),
		zap.String("channel", channel),
		zap.String("channel_user_id", channelUserID))

	return nil
}

// handleUnbind 处理解绑请求
func (s *ChannelMapperServer) handleUnbind(req micro.Request) {
	var request UnbindRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if request.Channel == "" || request.ChannelUserID == "" {
		req.Error("400", "Missing required fields", nil)
		return
	}

	if err := s.unbind(request.Channel, request.ChannelUserID); err != nil {
		s.log.Error("解绑失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(UnbindResponse{Success: true})
}

// unbind 解绑用户映射
func (s *ChannelMapperServer) unbind(channel, channelUserID string) error {
	key := getKey(channel, channelUserID)

	s.mu.Lock()
	delete(s.mappings, key)
	s.mu.Unlock()

	// 删除缓存
	s.cache.Delete(key)

	s.log.Info("解绑用户映射成功",
		zap.String("channel", channel),
		zap.String("channel_user_id", channelUserID))

	return nil
}

// handleList 处理列表请求
func (s *ChannelMapperServer) handleList(req micro.Request) {
	var request ListMappingsRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	var mappings []*UserMapping
	total := 0

	if request.SystemUserID != "" {
		mappings = s.listBySystemUserID(request.SystemUserID)
		total = len(mappings)
	} else if request.Channel != "" {
		mappings, total = s.listByChannel(request.Channel, request.Page, request.PageSize)
	}

	req.RespondJSON(ListMappingsResponse{
		Total:    total,
		Mappings: mappings,
	})
}

// listBySystemUserID 根据系统用户ID列出所有映射
func (s *ChannelMapperServer) listBySystemUserID(systemUserID string) []*UserMapping {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var result []*UserMapping
	for _, mapping := range s.mappings {
		if mapping.SystemUserID == systemUserID {
			result = append(result, mapping)
		}
	}
	return result
}

// listByChannel 根据渠道列出映射
func (s *ChannelMapperServer) listByChannel(channel string, page, pageSize int) ([]*UserMapping, int) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var allMappings []*UserMapping
	for _, mapping := range s.mappings {
		if mapping.Channel == channel {
			allMappings = append(allMappings, mapping)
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
		return []*UserMapping{}, total
	}
	if end > total {
		end = total
	}

	return allMappings[start:end], total
}

// handleGetOrCreate 处理获取或创建请求
func (s *ChannelMapperServer) handleGetOrCreate(req micro.Request) {
	var request GetOrCreateRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if request.Channel == "" || request.ChannelUserID == "" {
		req.Error("400", "Missing required fields", nil)
		return
	}

	systemUserID := s.getOrCreateSystemUserID(request.Channel, request.ChannelUserID)

	req.RespondJSON(GetOrCreateResponse{
		SystemUserID: systemUserID,
	})
}

// getOrCreateSystemUserID 获取或创建系统用户ID
func (s *ChannelMapperServer) getOrCreateSystemUserID(channel, channelUserID string) string {
	mapping, exists := s.lookup(channel, channelUserID)
	if exists {
		return mapping.SystemUserID
	}

	// 创建新的系统用户ID
	newSystemUserID := fmt.Sprintf("%s_%s_%d", channel, channelUserID, time.Now().Unix())
	s.bind(newSystemUserID, channel, channelUserID, nil)

	return newSystemUserID
}

// handleGetOpenClawBotID 处理获取 OpenClaw Bot ID 请求
func (s *ChannelMapperServer) handleGetOpenClawBotID(req micro.Request) {
	var request GetOpenClawBotIDRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if request.Channel == "" || request.ChannelUserID == "" {
		req.Error("400", "Missing required fields", nil)
		return
	}

	openclawBotID, found := s.getOpenClawBotID(request.Channel, request.ChannelUserID)

	response := GetOpenClawBotIDResponse{
		Found:         found,
		OpenClawBotID: openclawBotID,
	}

	// 如果找到映射，也返回 system_user_id
	if mapping, exists := s.lookup(request.Channel, request.ChannelUserID); exists {
		response.SystemUserID = mapping.SystemUserID
	}

	req.RespondJSON(response)
}

// getOpenClawBotID 获取用户的 OpenClaw Bot ID
func (s *ChannelMapperServer) getOpenClawBotID(channel, channelUserID string) (string, bool) {
	mapping, exists := s.lookup(channel, channelUserID)
	if !exists {
		return "", false
	}

	if mapping.OpenClawBotID == "" {
		return "", false
	}

	return mapping.OpenClawBotID, true
}

// handleSetOpenClawBotID 处理设置 OpenClaw Bot ID 请求
func (s *ChannelMapperServer) handleSetOpenClawBotID(req micro.Request) {
	var request SetOpenClawBotIDRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if request.SystemUserID == "" {
		req.Error("400", "Missing required fields: system_user_id", nil)
		return
	}

	if err := s.setOpenClawBotID(request.SystemUserID, request.OpenClawBotID); err != nil {
		s.log.Error("设置 OpenClaw Bot ID 失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(SetOpenClawBotIDResponse{Success: true})
}

// setOpenClawBotID 设置用户的 OpenClaw Bot ID
func (s *ChannelMapperServer) setOpenClawBotID(systemUserID, openclawBotID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 查找所有该 systemUserID 的映射
	found := false
	for key, mapping := range s.mappings {
		if mapping.SystemUserID == systemUserID {
			mapping.OpenClawBotID = openclawBotID
			mapping.UpdatedAt = time.Now()
			s.mappings[key] = mapping
			found = true

			// 更新缓存
			if data, err := json.Marshal(mapping); err == nil {
				s.cache.Set(key, data)
			}
		}
	}

	if !found {
		return fmt.Errorf("未找到 system_user_id: %s 的映射", systemUserID)
	}

	s.log.Info("设置 OpenClaw Bot ID 成功",
		zap.String("system_user_id", systemUserID),
		zap.String("openclaw_bot_id", openclawBotID))

	return nil
}
