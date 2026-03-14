package channelmapper

import (
	"encoding/json"

	"github.com/nats-io/nats.go/micro"
	"github.com/risy007/yh-msg-gateway/internal/channelmapper/model"
	"go.uber.org/zap"
)

// registerMicroService 注册NATS micro服务
func (cm *ChannelMapper) registerMicroService() error {
	cm.log.Info("注册 ChannelMapper NATS micro 服务")

	srv, err := micro.AddService(cm.nc, micro.Config{
		Name:        "channelmapper",
		Version:     "1.0.0",
		Description: "渠道用户映射服务",
	})
	if err != nil {
		return err
	}

	cm.micro = srv
	grp := srv.AddGroup("channelmapper")

	// 注册端点
	grp.AddEndpoint("user.lookup", micro.HandlerFunc(cm.HandleLookup))
	grp.AddEndpoint("user.bind", micro.HandlerFunc(cm.HandleBind))
	grp.AddEndpoint("user.unbind", micro.HandlerFunc(cm.HandleUnbind))
	grp.AddEndpoint("user.list", micro.HandlerFunc(cm.HandleList))
	grp.AddEndpoint("user.get_or_create", micro.HandlerFunc(cm.HandleGetOrCreate))
	grp.AddEndpoint("openclaw.get_bot_id", micro.HandlerFunc(cm.HandleGetOpenClawBotID))
	grp.AddEndpoint("openclaw.set_bot_id", micro.HandlerFunc(cm.HandleSetOpenClawBotID))

	cm.log.Info("ChannelMapper NATS micro 服务注册成功")
	return nil
}

// HandleLookup 处理查询请求
func (cm *ChannelMapper) HandleLookup(req micro.Request) {
	var request model.LookupRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	mapping, found := cm.Lookup(request.Channel, request.ChannelUserID)

	response := model.LookupResponse{
		Found: found,
	}
	if found {
		response.SystemUserID = mapping.SystemUserID
		response.Mapping = mapping
	}

	req.RespondJSON(response)
}

// HandleBind 处理绑定请求
func (cm *ChannelMapper) HandleBind(req micro.Request) {
	var request model.BindRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if request.SystemUserID == "" || request.Channel == "" || request.ChannelUserID == "" {
		req.Error("400", "Missing required fields", nil)
		return
	}

	if err := cm.Bind(request.SystemUserID, request.Channel, request.ChannelUserID, request.Metadata); err != nil {
		cm.log.Error("绑定失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(model.BindResponse{Success: true})
}

// HandleUnbind 处理解绑请求
func (cm *ChannelMapper) HandleUnbind(req micro.Request) {
	var request model.UnbindRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if request.Channel == "" || request.ChannelUserID == "" {
		req.Error("400", "Missing required fields", nil)
		return
	}

	if err := cm.Unbind(request.Channel, request.ChannelUserID); err != nil {
		cm.log.Error("解绑失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(model.UnbindResponse{Success: true})
}

// HandleList 处理列表请求
func (cm *ChannelMapper) HandleList(req micro.Request) {
	var request model.ListMappingsRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	var mappings []model.UserMapping
	total := 0

	if request.SystemUserID != "" {
		mappings = cm.ListBySystemUserID(request.SystemUserID)
		total = len(mappings)
	} else if request.Channel != "" {
		mappings, total = cm.ListByChannel(request.Channel, request.Page, request.PageSize)
	}

	req.RespondJSON(model.ListMappingsResponse{
		Total:    total,
		Mappings: mappings,
	})
}

// HandleGetOrCreate 处理获取或创建请求
func (cm *ChannelMapper) HandleGetOrCreate(req micro.Request) {
	var request struct {
		Channel       string `json:"channel"`
		ChannelUserID string `json:"channel_user_id"`
	}
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if request.Channel == "" || request.ChannelUserID == "" {
		req.Error("400", "Missing required fields", nil)
		return
	}

	systemUserID := cm.GetOrCreateSystemUserID(request.Channel, request.ChannelUserID)

	req.RespondJSON(map[string]string{
		"system_user_id": systemUserID,
	})
}

// HandleGetOpenClawBotID 处理获取 OpenClaw Bot ID 请求
func (cm *ChannelMapper) HandleGetOpenClawBotID(req micro.Request) {
	var request model.GetOpenClawBotIDRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if request.Channel == "" || request.ChannelUserID == "" {
		req.Error("400", "Missing required fields", nil)
		return
	}

	openclawBotID, found := cm.GetOpenClawBotID(request.Channel, request.ChannelUserID)

	response := model.GetOpenClawBotIDResponse{
		Found:         found,
		OpenClawBotID: openclawBotID,
	}

	// 如果找到映射，也返回 system_user_id
	if mapping, exists := cm.Lookup(request.Channel, request.ChannelUserID); exists {
		response.SystemUserID = mapping.SystemUserID
	}

	req.RespondJSON(response)
}

// HandleSetOpenClawBotID 处理设置 OpenClaw Bot ID 请求
func (cm *ChannelMapper) HandleSetOpenClawBotID(req micro.Request) {
	var request model.SetOpenClawBotIDRequest
	if err := json.Unmarshal(req.Data(), &request); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}

	if request.SystemUserID == "" {
		req.Error("400", "Missing required fields: system_user_id", nil)
		return
	}

	if err := cm.SetOpenClawBotID(request.SystemUserID, request.OpenClawBotID); err != nil {
		cm.log.Error("设置 OpenClaw Bot ID 失败", zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}

	req.RespondJSON(model.SetOpenClawBotIDResponse{Success: true})
}
