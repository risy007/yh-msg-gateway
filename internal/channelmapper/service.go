package channelmapper

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/risy007/yh-msg-gateway/internal/channelmapper/model"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

type (
	channelMapperInParams struct {
		fx.In
		Logger *zap.Logger
		NC     *nats.Conn
	}

	// ChannelMapper 渠道用户映射客户端
	// 通过 NATS 调用远程服务，不本地存储数据
	ChannelMapper struct {
		log           *zap.Logger
		nc            *nats.Conn
		subjectPrefix string
		timeout       time.Duration
	}
)

// NewChannelMapper 创建 ChannelMapper 客户端
func NewChannelMapper(in channelMapperInParams) (*ChannelMapper, error) {
	log := in.Logger.With(zap.Namespace("[ChannelMapper]"))

	mapper := &ChannelMapper{
		log:           log,
		nc:            in.NC,
		subjectPrefix: "channelmapper",
		timeout:       5 * time.Second,
	}

	log.Info("ChannelMapper 客户端初始化完成")
	return mapper, nil
}

// Start 启动客户端（验证连接）
func (cm *ChannelMapper) Start() error {
	cm.log.Info("启动 ChannelMapper 客户端")

	if cm.nc == nil {
		return fmt.Errorf("NATS 连接未初始化")
	}

	// 验证远程服务是否可用（可选）
	return nil
}

// Stop 停止客户端
func (cm *ChannelMapper) Stop() error {
	cm.log.Info("停止 ChannelMapper 客户端")
	return nil
}

// request 发送 NATS 请求
func (cm *ChannelMapper) request(subject string, requestData interface{}, response interface{}) error {
	if cm.nc == nil {
		return fmt.Errorf("NATS 连接未初始化")
	}

	data, err := json.Marshal(requestData)
	if err != nil {
		return fmt.Errorf("序列化请求失败: %w", err)
	}

	msg, err := cm.nc.Request(subject, data, cm.timeout)
	if err != nil {
		return fmt.Errorf("NATS 请求失败: %w", err)
	}

	if err := json.Unmarshal(msg.Data, response); err != nil {
		return fmt.Errorf("解析响应失败: %w", err)
	}

	return nil
}

// Lookup 查询用户映射
func (cm *ChannelMapper) Lookup(channel, channelUserID string) (*model.UserMapping, bool) {
	request := model.LookupRequest{
		Channel:       channel,
		ChannelUserID: channelUserID,
	}

	var response model.LookupResponse
	if err := cm.request(cm.subjectPrefix+".user.lookup", request, &response); err != nil {
		cm.log.Error("查询用户映射失败", zap.Error(err))
		return nil, false
	}

	if !response.Found {
		return nil, false
	}

	return response.Mapping, true
}

// Bind 绑定用户映射
func (cm *ChannelMapper) Bind(systemUserID, channel, channelUserID string, metadata map[string]string) error {
	request := model.BindRequest{
		SystemUserID:  systemUserID,
		Channel:       channel,
		ChannelUserID: channelUserID,
		Metadata:      metadata,
	}

	var response model.BindResponse
	if err := cm.request(cm.subjectPrefix+".user.bind", request, &response); err != nil {
		return fmt.Errorf("绑定用户映射失败: %w", err)
	}

	if !response.Success {
		return fmt.Errorf("绑定失败: %s", response.Message)
	}

	return nil
}

// Unbind 解绑用户映射
func (cm *ChannelMapper) Unbind(channel, channelUserID string) error {
	request := model.UnbindRequest{
		Channel:       channel,
		ChannelUserID: channelUserID,
	}

	var response model.UnbindResponse
	if err := cm.request(cm.subjectPrefix+".user.unbind", request, &response); err != nil {
		return fmt.Errorf("解绑用户映射失败: %w", err)
	}

	if !response.Success {
		return fmt.Errorf("解绑失败: %s", response.Message)
	}

	return nil
}

// ListBySystemUserID 根据系统用户ID列出所有映射
func (cm *ChannelMapper) ListBySystemUserID(systemUserID string) []model.UserMapping {
	request := model.ListMappingsRequest{
		SystemUserID: systemUserID,
	}

	var response model.ListMappingsResponse
	if err := cm.request(cm.subjectPrefix+".user.list", request, &response); err != nil {
		cm.log.Error("列出用户映射失败", zap.Error(err))
		return nil
	}

	return response.Mappings
}

// ListByChannel 根据渠道列出映射
func (cm *ChannelMapper) ListByChannel(channel string, page, pageSize int) ([]model.UserMapping, int) {
	request := model.ListMappingsRequest{
		Channel:  channel,
		Page:     page,
		PageSize: pageSize,
	}

	var response model.ListMappingsResponse
	if err := cm.request(cm.subjectPrefix+".user.list", request, &response); err != nil {
		cm.log.Error("列出用户映射失败", zap.Error(err))
		return nil, 0
	}

	return response.Mappings, response.Total
}

// GetOrCreateSystemUserID 获取或创建系统用户ID
func (cm *ChannelMapper) GetOrCreateSystemUserID(channel, channelUserID string) string {
	request := struct {
		Channel       string `json:"channel"`
		ChannelUserID string `json:"channel_user_id"`
	}{
		Channel:       channel,
		ChannelUserID: channelUserID,
	}

	var response struct {
		SystemUserID string `json:"system_user_id"`
	}

	if err := cm.request(cm.subjectPrefix+".user.get_or_create", request, &response); err != nil {
		cm.log.Error("获取或创建系统用户ID失败", zap.Error(err))
		// 返回一个临时ID
		return fmt.Sprintf("%s_%s_%d", channel, channelUserID, time.Now().Unix())
	}

	return response.SystemUserID
}

// GetOpenClawBotID 获取用户的 OpenClaw Bot ID
func (cm *ChannelMapper) GetOpenClawBotID(channel, channelUserID string) (string, bool) {
	request := model.GetOpenClawBotIDRequest{
		Channel:       channel,
		ChannelUserID: channelUserID,
	}

	var response model.GetOpenClawBotIDResponse
	if err := cm.request(cm.subjectPrefix+".openclaw.get_bot_id", request, &response); err != nil {
		cm.log.Error("获取 OpenClaw Bot ID 失败", zap.Error(err))
		return "", false
	}

	if !response.Found {
		return "", false
	}

	return response.OpenClawBotID, true
}

// SetOpenClawBotID 设置用户的 OpenClaw Bot ID
func (cm *ChannelMapper) SetOpenClawBotID(systemUserID, openclawBotID string) error {
	request := model.SetOpenClawBotIDRequest{
		SystemUserID:  systemUserID,
		OpenClawBotID: openclawBotID,
	}

	var response model.SetOpenClawBotIDResponse
	if err := cm.request(cm.subjectPrefix+".openclaw.set_bot_id", request, &response); err != nil {
		return fmt.Errorf("设置 OpenClaw Bot ID 失败: %w", err)
	}

	if !response.Success {
		return fmt.Errorf("设置失败: %s", response.Message)
	}

	return nil
}
