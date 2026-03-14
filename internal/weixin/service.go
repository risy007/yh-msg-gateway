package weixin

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/utils"
	"github.com/xen0n/go-workwx/v2"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"sync"
)

type (
	wxInParams struct {
		fx.In
		Logger     *zap.Logger
		AppConfig  *config.AppConfig
		CfgMgr     *config.ConfigManager
		WHService  *WHService
		AppService *AppService
		NC         *nats.Conn
	}

	Service struct {
		mu         sync.RWMutex
		log        *zap.SugaredLogger
		cfg        config.WeixinConfig
		wh         *WHService
		app        *AppService
		nc         *nats.Conn
		micro      micro.Service
		httpClient *resty.Client
	}
)

func NewWxService(in wxInParams) (*Service, error) {
	log := in.Logger.With(zap.Namespace("[企业微信服务]")).Sugar()
	CfgGroup, err := in.CfgMgr.GetGroup("common", in.AppConfig.Env, "weixin")
	if err != nil {
		return nil, fmt.Errorf("获取企业微信配置组失败: %w", err)
	}

	var wxconf config.WeixinConfig
	if err := CfgGroup.Unmarshal(&wxconf); err != nil {
		log.Warn("解析配置失败", zap.Error(err))
	}

	if wxconf.CorpID == "" {
		return nil, fmt.Errorf("CorpID 配置为空")
	}

	service := &Service{
		log:        log,
		cfg:        wxconf,
		wh:         in.WHService,
		app:        in.AppService,
		nc:         in.NC,
		httpClient: resty.New(),
	}

	// 监听配置变更
	CfgGroup.OnChange(func() {
		log.Info("企业微信全局配置已更新")
		var newConf config.WeixinConfig
		if err := CfgGroup.Unmarshal(&newConf); err != nil {
			log.Error("解析新企业微信配置失败", zap.Error(err))
			return
		}
		service.mu.Lock()
		service.cfg = newConf
		service.mu.Unlock()
	})

	return service, nil
}

func (s *Service) GetAppService() *AppService {
	return s.app
}

func (s *Service) GetWHService() *WHService {
	return s.wh
}

func (s *Service) GetConfig() config.WeixinConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg
}

// withMicroLog 包装 micro.HandlerFunc，添加统一的日志记录
func (s *Service) withMicroLog(handlerName string, handler micro.HandlerFunc) micro.HandlerFunc {
	return func(req micro.Request) {
		start := time.Now()
		dataSize := len(req.Data())

		// 记录请求信息
		s.log.Info("[NATS Micro] 收到请求",
			zap.String("handler", handlerName),
			zap.String("subject", req.Subject()),
			zap.Int("data_size", dataSize),
			zap.String("data_preview", utils.TruncateString(string(req.Data()), 256)))

		// 调用实际处理函数
		handler(req)

		// 记录响应信息
		duration := time.Since(start)
		s.log.Info("[NATS Micro] 请求处理完成",
			zap.String("handler", handlerName),
			zap.String("subject", req.Subject()),
			zap.Duration("duration", duration))
	}
}

func (s *Service) Start() error {
	var eg errgroup.Group

	s.mu.RLock()
	microCfg := s.cfg.Micro
	s.mu.RUnlock()

	if !microCfg.Enable {
		s.log.Info("[Service] Micro 服务未启用，跳过创建")
	}

	if s.wh != nil {
		go s.wh.Start()
	}
	if s.app != nil {
		go s.app.Start()
	}

	if !microCfg.Enable {
		return nil
	}

	s.log.Info("[NewService] 即将创建 micro service", zap.String("name", microCfg.ServiceName))

	s.mu.RLock()
	nc := s.nc
	s.mu.RUnlock()

	srv, err := micro.AddService(nc, micro.Config{
		Name:        microCfg.ServiceName,
		Version:     microCfg.Version,
		Description: microCfg.Description,
	})
	if err != nil {
		s.log.Errorf("创建 micro service %s 失败: %v", microCfg.ServiceName, err)
		return err
	}

	if microCfg.EnableWebhook {
		eg.Go(func() error {
			return s.registerWebhookEndpoints(srv)
		})
	}

	if microCfg.EnableAppMsg {
		eg.Go(func() error {
			return s.registerAppMsgEndpoints(srv)
		})
	}

	if microCfg.EnableContact {
		eg.Go(func() error {
			return s.registerContactEndpoints(srv)
		})
	}

	if microCfg.EnableChat {
		eg.Go(func() error {
			return s.registerChatEndpoints(srv)
		})
	}

	if microCfg.EnableExternal {
		eg.Go(func() error {
			return s.registerExternalEndpoints(srv)
		})
	}

	if microCfg.EnableMedia {
		eg.Go(func() error {
			return s.registerMediaEndpoints(srv)
		})
	}

	if microCfg.EnableAgent {
		eg.Go(func() error {
			return s.registerAgentEndpoints(srv)
		})
	}

	if microCfg.EnableUser {
		eg.Go(func() error {
			return s.registerUserEndpoints(srv)
		})
	}

	err = eg.Wait()
	if err != nil {
		s.log.Errorf("添加 endpoint 失败: %v", err)
		srv.Stop()
		return err
	}

	oklist := make([]string, 0)
	stats := srv.Stats()
	for _, endpoint := range stats.Endpoints {
		oklist = append(oklist, endpoint.Subject)
	}
	s.log.Infof("NATS micro service 创建成功, subjects: %v", oklist)
	s.micro = srv
	return nil
}

func (s *Service) registerWebhookEndpoints(srv micro.Service) error {
	whGrp := srv.AddGroup("workwx.wh")
	whMsgGrp := whGrp.AddGroup("msg")
	if err := whMsgGrp.AddEndpoint("tx", micro.HandlerFunc(s.withMicroLog("HandleWebhookTx", s.HandleWebhookTx))); err != nil {
		return err
	}
	return nil
}

func (s *Service) registerAppMsgEndpoints(srv micro.Service) error {
	appGrp := srv.AddGroup("workwx.app")
	appMsgGrp := appGrp.AddGroup("msg")
	if err := appMsgGrp.AddEndpoint("tx", micro.HandlerFunc(s.withMicroLog("HandleAppMsgTx", s.HandleAppMsgTx))); err != nil {
		return err
	}

	appContactGrp := appGrp.AddGroup("contact")
	appContactGrp.AddEndpoint("list_depts", micro.HandlerFunc(s.withMicroLog("HandleListDepts", s.HandleListDepts)))
	appContactGrp.AddEndpoint("list_all_depts", micro.HandlerFunc(s.withMicroLog("HandleListAllDepts", s.HandleListAllDepts)))
	appContactGrp.AddEndpoint("simple_list_depts", micro.HandlerFunc(s.withMicroLog("HandleSimpleListDepts", s.HandleSimpleListDepts)))
	appContactGrp.AddEndpoint("simple_list_all_depts", micro.HandlerFunc(s.withMicroLog("HandleSimpleListAllDepts", s.HandleSimpleListAllDepts)))
	appContactGrp.AddEndpoint("create_dept", micro.HandlerFunc(s.withMicroLog("HandleCreateDept", s.HandleCreateDept)))
	appContactGrp.AddEndpoint("get_user", micro.HandlerFunc(s.withMicroLog("HandleGetUser", s.HandleGetUser)))
	appContactGrp.AddEndpoint("list_users", micro.HandlerFunc(s.withMicroLog("HandleListUsersByDeptID", s.HandleListUsersByDeptID)))
	appContactGrp.AddEndpoint("get_userid_by_mobile", micro.HandlerFunc(s.withMicroLog("HandleGetUserIDByMobile", s.HandleGetUserIDByMobile)))
	appContactGrp.AddEndpoint("get_userid_by_email", micro.HandlerFunc(s.withMicroLog("HandleGetUserIDByEmail", s.HandleGetUserIDByEmail)))
	appContactGrp.AddEndpoint("update_user", micro.HandlerFunc(s.withMicroLog("HandleUpdateUser", s.HandleUpdateUser)))

	appUserGrp := appGrp.AddGroup("user")
	appUserGrp.AddEndpoint("get_user_info_by_code", micro.HandlerFunc(s.withMicroLog("HandleGetUserInfoByCode", s.HandleGetUserInfoByCode)))
	appUserGrp.AddEndpoint("jscode2session", micro.HandlerFunc(s.withMicroLog("HandleJSCode2Session", s.HandleJSCode2Session)))
	appUserGrp.AddEndpoint("authcode2userinfo", micro.HandlerFunc(s.withMicroLog("HandleAuthCode2UserInfo", s.HandleAuthCode2UserInfo)))
	appUserGrp.AddEndpoint("convert_userid_to_openid", micro.HandlerFunc(s.withMicroLog("HandleConvertUserIDToOpenID", s.HandleConvertUserIDToOpenID)))
	appUserGrp.AddEndpoint("convert_openid_to_userid", micro.HandlerFunc(s.withMicroLog("HandleConvertOpenIDToUserID", s.HandleConvertOpenIDToUserID)))
	appUserGrp.AddEndpoint("convert_openid_to_chatid", micro.HandlerFunc(s.withMicroLog("HandleConvertOpenGIDToChatID", s.HandleConvertOpenGIDToChatID)))

	return nil
}

func (s *Service) registerContactEndpoints(srv micro.Service) error {
	contactGrp := srv.AddGroup("workwx.contact")
	contactGrp.AddEndpoint("list_depts", micro.HandlerFunc(s.withMicroLog("HandleListDepts", s.HandleListDepts)))
	contactGrp.AddEndpoint("list_all_depts", micro.HandlerFunc(s.withMicroLog("HandleListAllDepts", s.HandleListAllDepts)))
	contactGrp.AddEndpoint("simple_list_depts", micro.HandlerFunc(s.withMicroLog("HandleSimpleListDepts", s.HandleSimpleListDepts)))
	contactGrp.AddEndpoint("simple_list_all_depts", micro.HandlerFunc(s.withMicroLog("HandleSimpleListAllDepts", s.HandleSimpleListAllDepts)))
	contactGrp.AddEndpoint("create_dept", micro.HandlerFunc(s.withMicroLog("HandleCreateDept", s.HandleCreateDept)))
	contactGrp.AddEndpoint("get_user", micro.HandlerFunc(s.withMicroLog("HandleGetUser", s.HandleGetUser)))
	contactGrp.AddEndpoint("list_users", micro.HandlerFunc(s.withMicroLog("HandleListUsersByDeptID", s.HandleListUsersByDeptID)))
	contactGrp.AddEndpoint("get_userid_by_mobile", micro.HandlerFunc(s.withMicroLog("HandleGetUserIDByMobile", s.HandleGetUserIDByMobile)))
	contactGrp.AddEndpoint("get_userid_by_email", micro.HandlerFunc(s.withMicroLog("HandleGetUserIDByEmail", s.HandleGetUserIDByEmail)))
	contactGrp.AddEndpoint("update_user", micro.HandlerFunc(s.withMicroLog("HandleUpdateUser", s.HandleUpdateUser)))
	contactGrp.AddEndpoint("get_user_join_qrcode", micro.HandlerFunc(s.withMicroLog("HandleGetUserJoinQrcode", s.HandleGetUserJoinQrcode)))
	return nil
}

func (s *Service) registerChatEndpoints(srv micro.Service) error {
	chatGrp := srv.AddGroup("workwx.chat")
	chatGrp.AddEndpoint("create_appchat", micro.HandlerFunc(s.withMicroLog("HandleCreateAppchat", s.HandleCreateAppchat)))
	chatGrp.AddEndpoint("update_appchat", micro.HandlerFunc(s.withMicroLog("HandleUpdateAppchat", s.HandleUpdateAppchat)))
	chatGrp.AddEndpoint("get_appchat", micro.HandlerFunc(s.withMicroLog("HandleGetAppchat", s.HandleGetAppchat)))
	chatGrp.AddEndpoint("get_appchat_info", micro.HandlerFunc(s.withMicroLog("HandleGetAppChatInfo", s.HandleGetAppChatInfo)))
	chatGrp.AddEndpoint("list_appchat", micro.HandlerFunc(s.withMicroLog("HandleGetAppChatList", s.HandleGetAppChatList)))
	chatGrp.AddEndpoint("get_group_chat_info", micro.HandlerFunc(s.withMicroLog("HandleGetGroupChatInfo", s.HandleGetGroupChatInfo)))
	chatGrp.AddEndpoint("list_group_chat", micro.HandlerFunc(s.withMicroLog("HandleGetGroupChatList", s.HandleGetGroupChatList)))
	return nil
}

func (s *Service) registerExternalEndpoints(srv micro.Service) error {
	extGrp := srv.AddGroup("workwx.external")
	extGrp.AddEndpoint("list", micro.HandlerFunc(s.withMicroLog("HandleListExternalContact", s.HandleListExternalContact)))
	extGrp.AddEndpoint("get", micro.HandlerFunc(s.withMicroLog("HandleGetExternalContact", s.HandleGetExternalContact)))
	extGrp.AddEndpoint("remark", micro.HandlerFunc(s.withMicroLog("HandleRemarkExternalContact", s.HandleRemarkExternalContact)))
	extGrp.AddEndpoint("list_follow_user", micro.HandlerFunc(s.withMicroLog("HandleListExternalContactFollowUser", s.HandleListExternalContactFollowUser)))
	extGrp.AddEndpoint("list_corp_tags", micro.HandlerFunc(s.withMicroLog("HandleListExternalContactCorpTags", s.HandleListExternalContactCorpTags)))
	extGrp.AddEndpoint("add_corp_tag", micro.HandlerFunc(s.withMicroLog("HandleAddExternalContactCorpTag", s.HandleAddExternalContactCorpTag)))
	extGrp.AddEndpoint("edit_corp_tag", micro.HandlerFunc(s.withMicroLog("HandleEditExternalContactCorpTag", s.HandleEditExternalContactCorpTag)))
	extGrp.AddEndpoint("del_corp_tag", micro.HandlerFunc(s.withMicroLog("HandleDelExternalContactCorpTag", s.HandleDelExternalContactCorpTag)))
	extGrp.AddEndpoint("mark_tag", micro.HandlerFunc(s.withMicroLog("HandleMarkExternalContactTag", s.HandleMarkExternalContactTag)))
	extGrp.AddEndpoint("transfer_customer", micro.HandlerFunc(s.withMicroLog("HandleTransferCustomer", s.HandleTransferCustomer)))
	extGrp.AddEndpoint("list_unassigned", micro.HandlerFunc(s.withMicroLog("HandleListUnassignedExternalContact", s.HandleListUnassignedExternalContact)))
	extGrp.AddEndpoint("batch_list", micro.HandlerFunc(s.withMicroLog("HandleBatchListExternalContact", s.HandleBatchListExternalContact)))
	return nil
}

func (s *Service) registerMediaEndpoints(srv micro.Service) error {
	mediaGrp := srv.AddGroup("workwx.media")
	mediaGrp.AddEndpoint("upload_temp_file", micro.HandlerFunc(s.withMicroLog("HandleUploadTempFileMedia", s.HandleUploadTempFileMedia)))
	mediaGrp.AddEndpoint("upload_temp_video", micro.HandlerFunc(s.withMicroLog("HandleUploadTempVideoMedia", s.HandleUploadTempVideoMedia)))
	mediaGrp.AddEndpoint("upload_temp_voice", micro.HandlerFunc(s.withMicroLog("HandleUploadTempVoiceMedia", s.HandleUploadTempVoiceMedia)))
	mediaGrp.AddEndpoint("upload_permanent_image", micro.HandlerFunc(s.withMicroLog("HandleUploadPermanentImageMedia", s.HandleUploadPermanentImageMedia)))
	mediaGrp.AddEndpoint("get_temp_media", micro.HandlerFunc(s.withMicroLog("HandleGetTempMedia", s.HandleGetTempMedia)))
	return nil
}

func (s *Service) registerAgentEndpoints(srv micro.Service) error {
	agentGrp := srv.AddGroup("workwx.agent")
	agentGrp.AddEndpoint("list", micro.HandlerFunc(s.withMicroLog("HandleGetAgentList", s.HandleGetAgentList)))
	agentGrp.AddEndpoint("get", micro.HandlerFunc(s.withMicroLog("HandleGetAgentInfo", s.HandleGetAgentInfo)))
	agentGrp.AddEndpoint("get_current", micro.HandlerFunc(s.withMicroLog("HandleGetCurrentAgentInfo", s.HandleGetCurrentAgentInfo)))
	agentGrp.AddEndpoint("get_jsapi_ticket", micro.HandlerFunc(s.withMicroLog("HandleGetJSAPITicket", s.HandleGetJSAPITicket)))
	agentGrp.AddEndpoint("get_jsapi_ticket_agent_config", micro.HandlerFunc(s.withMicroLog("HandleGetJSAPITicketAgentConfig", s.HandleGetJSAPITicketAgentConfig)))
	return nil
}

func (s *Service) registerUserEndpoints(srv micro.Service) error {
	userGrp := srv.AddGroup("workwx.user")
	userGrp.AddEndpoint("get_user_info_by_code", micro.HandlerFunc(s.withMicroLog("HandleGetUserInfoByCode", s.HandleGetUserInfoByCode)))
	userGrp.AddEndpoint("jscode2session", micro.HandlerFunc(s.withMicroLog("HandleJSCode2Session", s.HandleJSCode2Session)))
	userGrp.AddEndpoint("authcode2userinfo", micro.HandlerFunc(s.withMicroLog("HandleAuthCode2UserInfo", s.HandleAuthCode2UserInfo)))
	userGrp.AddEndpoint("convert_userid_to_openid", micro.HandlerFunc(s.withMicroLog("HandleConvertUserIDToOpenID", s.HandleConvertUserIDToOpenID)))
	userGrp.AddEndpoint("convert_openid_to_userid", micro.HandlerFunc(s.withMicroLog("HandleConvertOpenIDToUserID", s.HandleConvertOpenIDToUserID)))
	userGrp.AddEndpoint("convert_openid_to_chatid", micro.HandlerFunc(s.withMicroLog("HandleConvertOpenGIDToChatID", s.HandleConvertOpenGIDToChatID)))
	return nil
}

func (s *Service) Stop() error {
	if s == nil {
		return nil
	}
	if s.app != nil {
		s.app.Stop()
	}
	if s.micro == nil {
		return nil
	}
	return s.micro.Stop()
}

func (s *Service) HandleWebhookTx(request micro.Request) {
	// 1. 记录接收日志
	s.log.Info("收到 Webhook 发送请求",
		zap.String("subject", request.Subject()),
		zap.String("data", utils.TruncateString(string(request.Data()), 512)))

	// 2. 解析消息体
	var txMsg WHTxMessage
	if err := json.Unmarshal(request.Data(), &txMsg); err != nil {
		s.log.Error("解析消息失败", zap.Error(err))
		request.Error("400", "Invalid JSON format", nil)
		return
	}

	// 3. 验证消息完整性
	/*if err := s.validateMessage(&txMsg); err != nil {
		s.log.Error("消息验证失败", zap.Error(err), zap.Any("message", txMsg))
		request.Error("400", err.Error(), nil)
		return
	}*/

	// 4. 发送消息到企业微信（实际发送逻辑）
	err := s.wh.SendMessage(&txMsg)
	if err != nil {
		s.log.Error("企业微信发送失败",
			zap.Error(err),
			zap.String("msg_type", txMsg.MsgType),
		)

		request.Error("500", "企业微信 WebHook 发消息失败", []byte(err.Error()))
		return
	}

	// 5. 成功响应
	s.log.Info("企业微信发送成功",
		zap.String("msg_type", txMsg.MsgType))

	request.RespondJSON(map[string]interface{}{
		"code":    0,
		"message": "success",
	})
}

func (s *Service) HandleAppMsgTx(req micro.Request) {
	// HandleTxMessage micro 服务处理器
	s.log.Info("收到 [企业微信-APP] 消息发送请求",
		zap.String("subject", req.Subject()),
		zap.String("data", utils.TruncateString(string(req.Data()), 512)))

	// 1. 解析消息
	var txMsg AppTxMessage
	if err := json.Unmarshal(req.Data(), &txMsg); err != nil {
		s.log.Error("解析消息失败", zap.Error(err))
		req.Error("400", "Invalid JSON", nil)
		return
	}

	// 2. 验证并发送
	if err := s.app.SendMessage(&txMsg); err != nil {
		s.log.Error("发送消息失败", zap.Error(err))
		req.Error("500", "Send failed", []byte(err.Error()))
		return
	}

	// 3. 成功响应
	req.RespondJSON(map[string]string{"status": "ok"})
}

func (s *Service) SendWebHookMessage(msg *WHTxMessage) error {
	return s.wh.SendMessage(msg)
}

func (s *Service) SendAppMessage(msg *AppTxMessage) error {
	return s.app.SendMessage(msg)
}

func (s *Service) SendTextMessageToUser(userID, content string) error {
	recipient := &workwx.Recipient{
		UserIDs: []string{userID},
	}
	msg := &AppTxMessage{
		Recipient: recipient,
		MsgType:   "text",
		Content:   map[string]string{"content": content},
	}
	return s.app.SendMessage(msg)
}

func (s *Service) SendMarkdownMessageToUser(userID, content string) error {
	recipient := &workwx.Recipient{
		UserIDs: []string{userID},
	}
	msg := &AppTxMessage{
		Recipient: recipient,
		MsgType:   "markdown",
		Content:   map[string]string{"content": content},
	}
	return s.app.SendMessage(msg)
}

func (s *Service) SendImageMessageToUser(userID, imageURL string) error {
	recipient := &workwx.Recipient{
		UserIDs: []string{userID},
	}
	msg := &AppTxMessage{
		Recipient: recipient,
		MsgType:   "image",
		Content:   map[string]string{"image_url": imageURL},
	}
	return s.app.SendMessage(msg)
}

func (s *Service) SendFileMessageToUser(userID, fileURL string) error {
	recipient := &workwx.Recipient{
		UserIDs: []string{userID},
	}
	msg := &AppTxMessage{
		Recipient: recipient,
		MsgType:   "file",
		Content:   map[string]string{"file_url": fileURL},
	}
	return s.app.SendMessage(msg)
}

func (s *Service) HandleListDepts(req micro.Request) {
	s.log.Info("【API调用】HandleListDepts - 开始处理")
	var params struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		s.log.Error("【API调用】HandleListDepts - 解析参数失败", zap.Error(err))
		req.Error("400", "Invalid JSON", nil)
		return
	}
	s.log.Info("【API调用】HandleListDepts - 查询部门列表", zap.Int64("dept_id", params.ID))
	result, err := s.app.ListDepts(params.ID)
	if err != nil {
		s.log.Error("【API调用】HandleListDepts - 查询失败", zap.Int64("dept_id", params.ID), zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}
	s.log.Info("【API调用】HandleListDepts - 查询成功", zap.Int("count", len(result)), zap.Any("result", result))
	req.RespondJSON(result)
}

func (s *Service) HandleListAllDepts(req micro.Request) {
	result, err := s.app.ListAllDepts()
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleSimpleListDepts(req micro.Request) {
	var params struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.SimpleListDepts(params.ID)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleSimpleListAllDepts(req micro.Request) {
	result, err := s.app.SimpleListAllDepts()
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleCreateDept(req micro.Request) {
	var params struct {
		Name     string `json:"name"`
		ParentID int64  `json:"parent_id"`
		Order    uint32 `json:"order"`
		ID       int64  `json:"id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	deptInfo := &workwx.DeptInfo{
		Name:     params.Name,
		ParentID: params.ParentID,
		Order:    params.Order,
		ID:       params.ID,
	}
	result, err := s.app.CreateDept(deptInfo)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]int64{"dept_id": result})
}

func (s *Service) HandleGetUser(req micro.Request) {
	s.log.Info("[HandleGetUser] 收到请求", zap.String("raw_data", string(req.Data())))
	var params struct {
		UserID  string `json:"user_id"`
		UserID2 string `json:"userid"` // 兼容两种参数名
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		s.log.Error("[HandleGetUser] 解析参数失败", zap.Error(err))
		req.Error("400", "Invalid JSON: "+err.Error(), nil)
		return
	}
	// 兼容两种参数名
	userID := params.UserID
	if userID == "" {
		userID = params.UserID2
	}
	if userID == "" {
		s.log.Error("[HandleGetUser] user_id/userid 参数为空", zap.String("raw_data", string(req.Data())))
		req.Error("400", "Missing required parameter: user_id or userid", nil)
		return
	}
	s.log.Info("[HandleGetUser] 查询用户", zap.String("user_id", userID))
	result, err := s.app.GetUser(userID)
	if err != nil {
		s.log.Error("[HandleGetUser] 查询用户失败", zap.String("user_id", userID), zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}
	s.log.Info("[HandleGetUser] 查询用户成功", zap.String("user_id", userID))
	req.RespondJSON(result)
}

func (s *Service) HandleListUsersByDeptID(req micro.Request) {
	var params struct {
		DeptID     int64 `json:"dept_id"`
		FetchChild bool  `json:"fetch_child"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		s.log.Error("[HandleListUsersByDeptID] 解析参数失败", zap.Error(err))
		req.Error("400", "Invalid JSON: "+err.Error(), nil)
		return
	}
	if params.DeptID == 0 {
		s.log.Error("[HandleListUsersByDeptID] dept_id 参数为空或为零", zap.Int64("dept_id", params.DeptID))
		req.Error("400", "Missing required parameter: dept_id (must be > 0)", nil)
		return
	}
	s.log.Info("[HandleListUsersByDeptID] 查询部门成员", zap.Int64("dept_id", params.DeptID), zap.Bool("fetch_child", params.FetchChild))
	result, err := s.app.ListUsersByDeptID(params.DeptID, params.FetchChild)
	if err != nil {
		s.log.Error("[HandleListUsersByDeptID] 查询失败", zap.Int64("dept_id", params.DeptID), zap.Error(err))
		req.Error("500", err.Error(), nil)
		return
	}
	s.log.Info("[HandleListUsersByDeptID] 查询成功", zap.Int64("dept_id", params.DeptID), zap.Int("count", len(result)))
	req.RespondJSON(result)
}

func (s *Service) HandleGetUserIDByMobile(req micro.Request) {
	var params struct {
		Mobile string `json:"mobile"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.GetUserIDByMobile(params.Mobile)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"user_id": result})
}

func (s *Service) HandleGetUserIDByEmail(req micro.Request) {
	var params struct {
		Email     string           `json:"email"`
		EmailType workwx.EmailType `json:"email_type"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.GetUserIDByEmail(params.Email, params.EmailType)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"user_id": result})
}

func (s *Service) HandleUpdateUser(req micro.Request) {
	var params workwx.UserDetail
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	if err := s.app.UpdateUser(&params); err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"status": "ok"})
}

func (s *Service) HandleGetUserJoinQrcode(req micro.Request) {
	var params struct {
		SizeType int `json:"size_type"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.GetUserJoinQrcode(workwx.SizeType(params.SizeType))
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"url": result})
}

func (s *Service) HandleGetUserInfoByCode(req micro.Request) {
	var params struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.GetUserInfoByCode(params.Code)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleJSCode2Session(req micro.Request) {
	var params struct {
		Jscode string `json:"jscode"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.JSCode2Session(params.Jscode)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleAuthCode2UserInfo(req micro.Request) {
	var params struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.AuthCode2UserInfo(params.Code)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleConvertUserIDToOpenID(req micro.Request) {
	var params struct {
		UserID string `json:"user_id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.ConvertUserIDToOpenID(params.UserID)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"openid": result})
}

func (s *Service) HandleConvertOpenIDToUserID(req micro.Request) {
	var params struct {
		OpenID string `json:"open_id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.ConvertOpenIDToUserID(params.OpenID)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"user_id": result})
}

func (s *Service) HandleConvertOpenGIDToChatID(req micro.Request) {
	var params struct {
		OpenGID string `json:"open_gid"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.ConvertOpenGIDToChatID(params.OpenGID)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"chat_id": result})
}

func (s *Service) HandleCreateAppchat(req micro.Request) {
	var params struct {
		Name     string   `json:"name"`
		Owner    string   `json:"owner"`
		UserList []string `json:"user_list"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	chatInfo := workwx.ChatInfo{
		Name: params.Name,
	}
	result, err := s.app.CreateAppchat(chatInfo)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"chat_id": result})
}

func (s *Service) HandleUpdateAppchat(req micro.Request) {
	var params struct {
		ChatID      string   `json:"chat_id"`
		Name        string   `json:"name"`
		Owner       string   `json:"owner"`
		AddUserList []string `json:"add_user_list"`
		DelUserList []string `json:"del_user_list"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	chatInfo := workwx.ChatInfo{
		ChatID: params.ChatID,
		Name:   params.Name,
	}
	err := s.app.UpdateAppchat(chatInfo, params.AddUserList, params.DelUserList)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"status": "ok"})
}

func (s *Service) HandleGetAppchat(req micro.Request) {
	var params struct {
		ChatID string `json:"chat_id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.GetAppchat(params.ChatID)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleGetAppChatInfo(req micro.Request) {
	var params struct {
		ChatID string `json:"chat_id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.GetAppChatInfo(params.ChatID)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleGetAppChatList(req micro.Request) {
	var params struct {
		Offset int `json:"offset"`
		Limit  int `json:"limit"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.GetAppChatList(workwx.ReqChatList{})
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleGetGroupChatInfo(req micro.Request) {
	var params struct {
		ChatID       string `json:"chat_id"`
		ChatNeedName int64  `json:"chat_need_name"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.GetGroupChatInfo(params.ChatID, params.ChatNeedName)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleGetGroupChatList(req micro.Request) {
	var params struct {
		Offset            int    `json:"offset"`
		Limit             int    `json:"limit"`
		ChatIDOwnerFilter string `json:"chat_id_owner_filter"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.GetGroupChatList(workwx.ReqChatList{})
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleListExternalContact(req micro.Request) {
	var params struct {
		UserID string `json:"user_id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.ListExternalContact(params.UserID)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string][]string{"external_user_ids": result})
}

func (s *Service) HandleGetExternalContact(req micro.Request) {
	var params struct {
		ExternalUserID string `json:"external_user_id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.GetExternalContact(params.ExternalUserID)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleRemarkExternalContact(req micro.Request) {
	var params workwx.ExternalContactRemark
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	if err := s.app.RemarkExternalContact(&params); err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"status": "ok"})
}

func (s *Service) HandleListExternalContactFollowUser(req micro.Request) {
	result, err := s.app.ExternalContactListFollowUser()
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleListExternalContactCorpTags(req micro.Request) {
	var params struct {
		TagIDs string `json:"tag_ids"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.ListExternalContactCorpTags(params.TagIDs)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleAddExternalContactCorpTag(req micro.Request) {
	var params struct {
		GroupID   string `json:"group_id"`
		GroupName string `json:"group_name"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	reqParams := workwx.ExternalContactAddCorpTagGroup{
		GroupID:   params.GroupID,
		GroupName: params.GroupName,
	}
	result, err := s.app.AddExternalContactCorpTag(reqParams)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleEditExternalContactCorpTag(req micro.Request) {
	var params struct {
		ID    string `json:"id"`
		Name  string `json:"name"`
		Order uint32 `json:"order"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	if err := s.app.EditExternalContactCorpTag(params.ID, params.Name, params.Order); err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"status": "ok"})
}

func (s *Service) HandleDelExternalContactCorpTag(req micro.Request) {
	var params struct {
		TagID   []string `json:"tag_id"`
		GroupID []string `json:"group_id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	if err := s.app.DelExternalContactCorpTag(params.TagID, params.GroupID); err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"status": "ok"})
}

func (s *Service) HandleMarkExternalContactTag(req micro.Request) {
	var params struct {
		UserID         string   `json:"user_id"`
		ExternalUserID string   `json:"external_user_id"`
		AddTag         []string `json:"add_tag"`
		RemoveTag      []string `json:"remove_tag"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	if err := s.app.MarkExternalContactTag(params.UserID, params.ExternalUserID, params.AddTag, params.RemoveTag); err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"status": "ok"})
}

func (s *Service) HandleTransferCustomer(req micro.Request) {
	var params struct {
		HandoverUserID  string   `json:"handover_user_id"`
		TakeoverUserID  string   `json:"takeover_user_id"`
		ExternalUserIDs []string `json:"external_user_ids"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.TransferCustomer(params.HandoverUserID, params.TakeoverUserID, params.ExternalUserIDs)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleListUnassignedExternalContact(req micro.Request) {
	var params struct {
		PageID   uint32 `json:"page_id"`
		PageSize uint32 `json:"page_size"`
		Cursor   string `json:"cursor"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.ListUnassignedExternalContact(params.PageID, params.PageSize, params.Cursor)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleBatchListExternalContact(req micro.Request) {
	var params struct {
		UserID string `json:"user_id"`
		Cursor string `json:"cursor"`
		Limit  int    `json:"limit"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.BatchListExternalContact(params.UserID, params.Cursor, params.Limit)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleUploadTempFileMedia(req micro.Request) {
	var params struct {
		FileURL string `json:"file_url"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	mediaID, err := s.app.Upload(params.FileURL)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"media_id": mediaID})
}

func (s *Service) HandleUploadTempVideoMedia(req micro.Request) {
	var params struct {
		FileURL string `json:"file_url"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	ext := "mp4"
	tempDir := "/tmp"
	filePath, err := s.downloadToTemp(params.FileURL, tempDir, ext)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	defer s.cleanTempFile(filePath)
	f, err := os.Open(filePath)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	defer f.Close()
	media, err := workwx.NewMediaFromFile(f)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	result, err := s.app.UploadTempVideoMedia(media)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleUploadTempVoiceMedia(req micro.Request) {
	var params struct {
		FileURL string `json:"file_url"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	ext := "amr"
	tempDir := "/tmp"
	filePath, err := s.downloadToTemp(params.FileURL, tempDir, ext)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	defer s.cleanTempFile(filePath)
	f, err := os.Open(filePath)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	defer f.Close()
	media, err := workwx.NewMediaFromFile(f)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	result, err := s.app.UploadTempVoiceMedia(media)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleUploadPermanentImageMedia(req micro.Request) {
	var params struct {
		FileURL string `json:"file_url"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	ext := "jpg"
	tempDir := "/tmp"
	filePath, err := s.downloadToTemp(params.FileURL, tempDir, ext)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	defer s.cleanTempFile(filePath)
	f, err := os.Open(filePath)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	defer f.Close()
	media, err := workwx.NewMediaFromFile(f)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	result, err := s.app.UploadPermanentImageMedia(media)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"url": result})
}

func (s *Service) HandleGetTempMedia(req micro.Request) {
	var params struct {
		MediaID string `json:"media_id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	reader, err := s.app.GetTempMedia(params.MediaID)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.Respond(data)
}

func (s *Service) HandleGetAgentList(req micro.Request) {
	result, err := s.app.GetAgentList()
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleGetAgentInfo(req micro.Request) {
	var params struct {
		AgentID int64 `json:"agent_id"`
	}
	if err := json.Unmarshal(req.Data(), &params); err != nil {
		req.Error("400", "Invalid JSON", nil)
		return
	}
	result, err := s.app.GetAgentInfo(params.AgentID)
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleGetCurrentAgentInfo(req micro.Request) {
	result, err := s.app.GetCurrentAgentInfo()
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(result)
}

func (s *Service) HandleGetJSAPITicket(req micro.Request) {
	result, err := s.app.GetJSAPITicket()
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"ticket": result})
}

func (s *Service) HandleGetJSAPITicketAgentConfig(req micro.Request) {
	result, err := s.app.GetJSAPITicketAgentConfig()
	if err != nil {
		req.Error("500", err.Error(), nil)
		return
	}
	req.RespondJSON(map[string]string{"ticket": result})
}

func (s *Service) downloadToTemp(url, tempDir, ext string) (string, error) {
	s.mu.RLock()
	client := s.httpClient
	s.mu.RUnlock()
	dstfile, uuidErr := uuid.NewUUID()
	if uuidErr != nil {
		return "", fmt.Errorf("生成UUID失败: %w", uuidErr)
	}
	filePath := fmt.Sprintf("%s/%s.%s", tempDir, dstfile.String(), ext)
	resp, err := client.R().SetOutput(filePath).Get(url)
	if err != nil {
		os.Remove(filePath) // 清理临时文件
		return "", err
	}
	if resp.StatusCode() != 200 {
		os.Remove(filePath) // 清理临时文件
		return "", fmt.Errorf("download failed, status: %d", resp.StatusCode())
	}
	return filePath, nil
}

func (s *Service) cleanTempFile(filePath string) {
	os.Remove(filePath)
}
