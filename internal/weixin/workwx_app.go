package weixin

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"github.com/go-resty/resty/v2"
	"github.com/google/uuid"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal/natsmq"
	"github.com/xen0n/go-workwx/v2"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"golang.org/x/net/http2"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

//var app AppService

type (
	appInParams struct {
		fx.In
		Logger    *zap.Logger
		AppConfig *config.AppConfig
		CfgMgr    *config.ConfigManager
		Ctx       context.Context
		MQ        *natsmq.Service
	}

	AppMessageHandler interface {
		HandleMessage(msg *AppRxMessage) error
	}

	AppService struct {
		mu            sync.RWMutex
		ctx           context.Context
		log           *zap.Logger
		cfg           config.WeixinConfig
		app           *workwx.WorkwxApp
		contactApp    *workwx.WorkwxApp // 通讯录同步助手客户端
		mq            *natsmq.Service
		rxMsgChan     chan *AppRxMessage
		eventChan     chan *AppEvent
		handlers      []AppMessageHandler
		eventHandlers []EventHandler
		tlsKeyLog     *os.File
	}
	AppTxMessage struct {
		Recipient *workwx.Recipient `json:"recipient"`
		MsgType   string            `json:"msg_type"`
		Content   map[string]string `json:"content"`
	}
	AppRxMessage struct {
		FromUserID string            `json:"from_user_id"`
		MsgType    string            `json:"msg_type"`
		Content    map[string]string `json:"content"`
		MsgID      int64             `json:"msg_id"`
	}

	AppEvent struct {
		EventType      string            `json:"event_type"`
		ChangeType     string            `json:"change_type"`
		UserID         string            `json:"user_id"`
		ExternalUserID string            `json:"external_user_id"`
		Content        map[string]string `json:"content"`
	}

	EventHandler interface {
		HandleEvent(event *AppEvent) error
	}
)

func NewWorkwxApp(in appInParams) (*AppService, error) {
	log := in.Logger.With(zap.Namespace("[企业微信-App]"))
	CfgGroup, err := in.CfgMgr.GetGroup("common", in.AppConfig.Env, "weixin")
	if err != nil {
		return nil, fmt.Errorf("获取企业微信配置组失败: %w", err)
	}

	var wxconf config.WeixinConfig
	if err := CfgGroup.Unmarshal(&wxconf); err != nil {
		log.Warn("解析配置失败", zap.Error(err))
	}

	log.Info("企业微信配置加载", zap.String("CorpID", wxconf.CorpID),
		zap.String("App.AgentID", fmt.Sprintf("%d", wxconf.App.AgentID)))

	internalMsgCh := make(chan *AppRxMessage, 100)
	internalEventCh := make(chan *AppEvent, 100)
	app := &AppService{
		log:       log,
		cfg:       wxconf,
		ctx:       in.Ctx,
		mq:        in.MQ,
		rxMsgChan: internalMsgCh,
		eventChan: internalEventCh,
	}

	// 监听配置变更
	CfgGroup.OnChange(func() {
		log.Info("企业微信 App 配置已更新，正在重新初始化...")
		var newConf config.WeixinConfig
		if err := CfgGroup.Unmarshal(&newConf); err != nil {
			log.Error("解析新企业微信配置失败", zap.Error(err))
			return
		}

		app.mu.Lock()
		app.cfg = newConf
		newClient, err := app.makeWorkwxApp()
		if err != nil {
			log.Error("重新创建 workwx app 失败", zap.Error(err))
			app.mu.Unlock()
			return
		}
		app.app = newClient
		app.app.SpawnAccessTokenRefresherWithContext(app.ctx)
		app.mu.Unlock()
		log.Info("企业微信 App 重新初始化成功")
	})

	return app, nil
}

func (h *AppService) AddHandler(handler AppMessageHandler) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.handlers = append(h.handlers, handler)
	h.log.Info("[AddHandler] 已添加消息处理器", zap.Int("total", len(h.handlers)))
}

func (h *AppService) AddEventHandler(handler EventHandler) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.eventHandlers = append(h.eventHandlers, handler)
	h.log.Info("[AddEventHandler] 已添加事件处理器", zap.Int("total", len(h.eventHandlers)))
}

func (h *AppService) Start() error {
	h.log.Info("开始启动 [企业微信-APP] 服务", zap.String("StartTime", time.Now().Format("2006-01-02 15:04:05")))
	h.mu.Lock()
	app, err := h.makeWorkwxApp()
	if err != nil {
		h.log.Error("创建 workwx app 失败", zap.Error(err))
		h.mu.Unlock()
		return err
	}
	h.app = app
	h.app.SpawnAccessTokenRefresherWithContext(h.ctx)

	// 如果配置了通讯录同步 Secret，初始化通讯录同步客户端
	h.log.Info("检查通讯录同步配置",
		zap.Bool("contact_enabled", h.cfg.Contact.Enabled),
		zap.Bool("has_secret", h.cfg.Contact.ContactSyncSecret != ""))

	if h.cfg.Contact.Enabled && h.cfg.Contact.ContactSyncSecret != "" {
		contactApp, err := h.makeContactSyncApp()
		if err != nil {
			h.log.Error("创建通讯录同步客户端失败", zap.Error(err))
			h.mu.Unlock()
			return err
		}
		h.contactApp = contactApp
		h.contactApp.SpawnAccessTokenRefresherWithContext(h.ctx)
		h.log.Info("通讯录同步客户端初始化成功")
	} else {
		h.log.Info("通讯录同步未启用或缺少 Secret，将使用应用 CorpSecret 访问通讯录",
			zap.Bool("enabled", h.cfg.Contact.Enabled),
			zap.Bool("has_secret", h.cfg.Contact.ContactSyncSecret != ""))
	}
	h.mu.Unlock()
	for {
		select {
		case <-h.ctx.Done():
			return nil
		case rxMsg := <-h.rxMsgChan:
			// 1. 发送到 NATS
			go func(m *AppRxMessage) {
				data, err := json.Marshal(m)
				if err != nil {
					h.log.Error("[Start] 序列化 RxMessage 失败", zap.Error(err))
					return
				}
				err = h.mq.Publish("workwx.app.msg.rx", data)
				if err != nil {
					h.log.Error("[Start] 发布 RxMessage 到 NATS 失败", zap.Error(err))
				} else {
					h.log.Info("[Start] 已发布 RxMessage 到 NATS", zap.String("from", m.FromUserID))
				}
			}(rxMsg)

			// 2. 内部处理 (Dify 等)
			h.mu.RLock()
			handlers := h.handlers
			h.mu.RUnlock()
			if len(handlers) > 0 {
				for _, handler := range handlers {
					go handler.HandleMessage(rxMsg)
				}
			} else {
				h.log.Warn("[Start] 未设置消息处理器，丢弃消息")
			}
		case evt := <-h.eventChan:
			// 1. 发送到 NATS
			h.mu.RLock()
			publishEvents := h.cfg.Event.PublishEvents
			eventSubject := h.cfg.Event.EventSubject
			h.mu.RUnlock()
			if publishEvents && eventSubject != "" {
				go func(e *AppEvent) {
					data, err := json.Marshal(e)
					if err != nil {
						h.log.Error("[Start] 序列化 Event 失败", zap.Error(err))
						return
					}
					err = h.mq.Publish(eventSubject, data)
					if err != nil {
						h.log.Error("[Start] 发布 Event 到 NATS 失败", zap.Error(err))
					} else {
						h.log.Info("[Start] 已发布 Event 到 NATS", zap.String("event", e.EventType))
					}
				}(evt)
			}

			// 2. 内部处理
			h.mu.RLock()
			eventHandlers := h.eventHandlers
			h.mu.RUnlock()
			if len(eventHandlers) > 0 {
				for _, handler := range eventHandlers {
					go handler.HandleEvent(evt)
				}
			} else {
				h.log.Debug("[Start] 未设置事件处理器")
			}
		}
	}
}

func (h *AppService) makeWorkwxApp() (*workwx.WorkwxApp, error) {
	cfg := h.cfg
	if cfg.CorpID == "" {
		return nil, fmt.Errorf("corpid must be set")
	}

	if cfg.App.CorpSecret == "" {
		return nil, fmt.Errorf("corpsecret must be set")
	}

	if cfg.App.AgentID == 0 {
		return nil, fmt.Errorf("agentid must be set")
	}

	httpClient, err := h.makeHTTPClient()
	if err != nil {
		return nil, err
	}

	if cfg.QYAPIHostOverride != "" {
		// wtf think of a way to change this
		return workwx.New(cfg.CorpID,
			workwx.WithQYAPIHost(cfg.QYAPIHostOverride),
			workwx.WithHTTPClient(httpClient),
		).WithApp(cfg.App.CorpSecret, cfg.App.AgentID), nil
	}
	return workwx.New(cfg.CorpID, workwx.WithHTTPClient(httpClient)).WithApp(cfg.App.CorpSecret, cfg.App.AgentID), nil
}

// makeContactSyncApp 创建通讯录同步助手客户端
func (h *AppService) makeContactSyncApp() (*workwx.WorkwxApp, error) {
	cfg := h.cfg
	if cfg.CorpID == "" {
		return nil, fmt.Errorf("corpid must be set")
	}

	if cfg.Contact.ContactSyncSecret == "" {
		return nil, fmt.Errorf("contact_sync_secret must be set")
	}

	httpClient, err := h.makeHTTPClient()
	if err != nil {
		return nil, err
	}

	// 通讯录同步助手的 Secret 不需要 AgentID，使用 AgentID=0
	// 参考 go-workwx 库的实现
	if cfg.QYAPIHostOverride != "" {
		return workwx.New(cfg.CorpID,
			workwx.WithQYAPIHost(cfg.QYAPIHostOverride),
			workwx.WithHTTPClient(httpClient),
		).WithApp(cfg.Contact.ContactSyncSecret, 0), nil
	}
	return workwx.New(cfg.CorpID, workwx.WithHTTPClient(httpClient)).WithApp(cfg.Contact.ContactSyncSecret, 0), nil
}

// OnIncomingMessage 一条消息到来时的回调。
// 注意：此方法会立即返回成功，所有消息处理都是异步进行的
func (h *AppService) OnIncomingMessage(msg *workwx.RxMessage) error {
	h.log.Info("[OnIncomingMessage] 收到微信发来的信息，立即返回成功，异步处理中...", zap.String("from", msg.FromUserID), zap.String("type", string(msg.MsgType)))

	// 检查是否为事件消息
	if msg.MsgType == "" || string(msg.MsgType) == "event" {
		// 事件消息也异步处理
		go h.handleEventAsync(msg)
		return nil
	}

	// 构建消息对象
	content := make(map[string]string)
	switch msg.MsgType {
	case workwx.MessageTypeText:
		extra, ok := msg.Text()
		if ok {
			content["content"] = extra.GetContent()
		}
	case workwx.MessageTypeImage:
		extra, ok := msg.Image()
		if ok {
			content["PicURL"] = extra.GetPicURL()
			content["MediaID"] = extra.GetMediaID()
		}
	case workwx.MessageTypeVideo:
		extra, ok := msg.Video()
		if ok {
			content["MediaID"] = extra.GetMediaID()
			content["ThumbMediaID"] = extra.GetThumbMediaID()
		}
	case workwx.MessageTypeVoice:
		extra, ok := msg.Voice()
		if ok {
			content["MediaID"] = extra.GetMediaID()
			content["Format"] = extra.GetFormat()
		}
	case workwx.MessageTypeLocation:
		extra, ok := msg.Location()
		if ok {
			content["Latitude"] = strconv.FormatFloat(extra.GetLatitude(), 'f', 4, 64)
			content["Longitude"] = strconv.FormatFloat(extra.GetLongitude(), 'f', 4, 64)
			content["Label"] = extra.GetLabel()
			content["Scale"] = strconv.Itoa(extra.GetScale())
		}
	case workwx.MessageTypeLink:
		extra, ok := msg.Link()
		if ok {
			content["Title"] = extra.GetTitle()
			content["Description"] = extra.GetDescription()
			content["URL"] = extra.GetURL()
			content["PicURL"] = extra.GetPicURL()
		}
	}
	rxMsg := &AppRxMessage{
		FromUserID: msg.FromUserID,
		MsgType:    string(msg.MsgType),
		Content:    content,
		MsgID:      msg.MsgID,
	}
	if rxMsg.Content["content"] == "" {
		rxMsg.Content["content"] = "attachment" // fallback for non-text messages
	}

	// 异步处理消息 - 立即返回成功给微信
	go h.processMessageAsync(rxMsg)

	return nil
}

// processMessageAsync 异步处理消息
func (h *AppService) processMessageAsync(rxMsg *AppRxMessage) {
	h.log.Info("[processMessageAsync] 开始异步处理消息", zap.String("from", rxMsg.FromUserID), zap.Int64("msgID", rxMsg.MsgID))

	h.mu.RLock()
	publishRx := h.cfg.App.PublishRx
	handlers := h.handlers
	h.mu.RUnlock()

	// 1. 发布到 NATS（如果启用）
	if publishRx {
		select {
		case h.rxMsgChan <- rxMsg:
			h.log.Debug("[processMessageAsync] 消息已发送到 NATS 队列", zap.Int64("msgID", rxMsg.MsgID))
		default:
			h.log.Warn("[processMessageAsync] 消息队列已满，丢弃消息", zap.String("UserID", rxMsg.FromUserID), zap.Int64("msgID", rxMsg.MsgID))
		}
	}

	// 2. 调用注册的 handlers（如 Dify、Openclaw 服务）
	if len(handlers) > 0 {
		h.log.Info("[processMessageAsync] 调用消息处理器", zap.Int("handler_count", len(handlers)), zap.Int64("msgID", rxMsg.MsgID))
		for _, handler := range handlers {
			go func(hdl AppMessageHandler, message *AppRxMessage) {
				defer func() {
					if r := recover(); r != nil {
						h.log.Error("[processMessageAsync] Handler 处理消息时发生 panic", zap.Any("recover", r), zap.Int64("msgID", message.MsgID))
					}
				}()
				if err := hdl.HandleMessage(message); err != nil {
					h.log.Error("[processMessageAsync] Handler 处理消息失败", zap.Error(err), zap.Int64("msgID", message.MsgID))
				} else {
					h.log.Debug("[processMessageAsync] Handler 处理消息成功", zap.Int64("msgID", message.MsgID))
				}
			}(handler, rxMsg)
		}
	} else {
		h.log.Warn("[processMessageAsync] 未设置消息处理器", zap.Int64("msgID", rxMsg.MsgID))
	}
}

// handleEventAsync 异步处理事件消息
func (h *AppService) handleEventAsync(msg *workwx.RxMessage) {
	h.log.Info("[handleEventAsync] 开始异步处理事件消息", zap.String("from", msg.FromUserID), zap.String("changeType", string(msg.ChangeType)))

	h.mu.RLock()
	eventCfg := h.cfg.Event
	h.mu.RUnlock()

	if !eventCfg.EnableContactChange && !eventCfg.EnableExternalContact && !eventCfg.EnableOAApproval &&
		!eventCfg.EnableAppMenu && !eventCfg.EnableAppSubscribe && !eventCfg.EnableExternalChat && !eventCfg.EnableKF {
		h.log.Debug("[handleEventAsync] 所有事件处理已关闭")
		return
	}

	// 复用原有的 handleEvent 逻辑，但错误处理更完善
	if err := h.handleEvent(msg); err != nil {
		h.log.Error("[handleEventAsync] 处理事件失败", zap.Error(err), zap.String("changeType", string(msg.ChangeType)))
	}
}

func (h *AppService) handleEvent(msg *workwx.RxMessage) error {
	h.mu.RLock()
	eventCfg := h.cfg.Event
	h.mu.RUnlock()

	if !eventCfg.EnableContactChange && !eventCfg.EnableExternalContact && !eventCfg.EnableOAApproval {
		h.log.Debug("[handleEvent] 所有事件处理已关闭")
		return nil
	}

	changeType := string(msg.ChangeType)
	userID := msg.FromUserID
	content := make(map[string]string)
	content["msg_id"] = fmt.Sprintf("%d", msg.MsgID)

	isContactEvent := changeType == "create_user" || changeType == "update_user" ||
		changeType == "delete_user" || changeType == "create_party" ||
		changeType == "update_party" || changeType == "delete_party" ||
		changeType == "update_tag"

	isExternalEvent := changeType == "add_external_contact" || changeType == "add_half_external_contact" ||
		changeType == "edit_external_contact" || changeType == "del_external_contact" ||
		changeType == "del_follow_user" || changeType == "transfer_fail" ||
		changeType == "add_half_external_contact" || changeType == "change_external_contact"

	isOAEvent := changeType == "sys_approval_change"

	isAppMenuEvent := changeType == "click" || changeType == "view"

	isAppSubscribeEvent := changeType == "subscribe" || changeType == "unsubscribe"

	isExternalChatEvent := changeType == "change_external_chat"

	isKFEvent := changeType == "kf_msg_or_event" || changeType == "kf_close" ||
		changeType == "kf_switch" || changeType == "kf_create" ||
		changeType == "kf_agent_switch" || changeType == "kf_msg_send"

	if isContactEvent && !eventCfg.EnableContactChange {
		h.log.Debug("[handleEvent] 通讯录变更事件已关闭", zap.String("change_type", changeType))
		return nil
	}

	if isExternalEvent && !eventCfg.EnableExternalContact {
		h.log.Debug("[handleEvent] 外部联系人事件已关闭", zap.String("change_type", changeType))
		return nil
	}

	if isOAEvent && !eventCfg.EnableOAApproval {
		h.log.Debug("[handleEvent] OA审批事件已关闭", zap.String("change_type", changeType))
		return nil
	}

	if isAppMenuEvent && !eventCfg.EnableAppMenu {
		h.log.Debug("[handleEvent] 应用菜单事件已关闭", zap.String("change_type", changeType))
		return nil
	}

	if isAppSubscribeEvent && !eventCfg.EnableAppSubscribe {
		h.log.Debug("[handleEvent] 关注事件已关闭", zap.String("change_type", changeType))
		return nil
	}

	if isExternalChatEvent && !eventCfg.EnableExternalChat {
		h.log.Debug("[handleEvent] 客户群事件已关闭", zap.String("change_type", changeType))
		return nil
	}

	if isKFEvent && !eventCfg.EnableKF {
		h.log.Debug("[handleEvent] 客服事件已关闭", zap.String("change_type", changeType))
		return nil
	}

	h.log.Info("[handleEvent] 收到事件", zap.String("change_type", changeType), zap.String("user_id", userID))

	appEvent := &AppEvent{
		EventType:  changeType,
		ChangeType: changeType,
		UserID:     userID,
		Content:    content,
	}

	select {
	case h.eventChan <- appEvent:
		h.log.Info("[handleEvent] 事件已发送到处理队列", zap.String("change_type", changeType))
	default:
		h.log.Warn("[handleEvent] 事件队列已满，丢弃事件", zap.String("change_type", changeType))
	}

	return nil
}

func (h *AppService) makeHTTPClient() (*http.Client, error) {

	cfg := h.cfg
	if cfg.TLSKeyLogFile == "" {
		return http.DefaultClient, nil
	}

	f, err := os.OpenFile(cfg.TLSKeyLogFile, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return nil, fmt.Errorf("can't open TLS key log file for writing: %w", err)
	}

	h.tlsKeyLog = f
	h.log.Info("# SSL/TLS secrets log file, generated by go\n")

	transport, err := h.newTransportWithKeyLog(f)
	if err != nil {
		f.Close()
		return nil, err
	}

	return &http.Client{
		Transport: transport,
	}, nil
}

func (h *AppService) newTransportWithKeyLog(keyLog io.Writer) (*http.Transport, error) {
	transport := &http.Transport{
		//nolint: gosec  // this transport is delibrately made to be a side channel
		TLSClientConfig: &tls.Config{KeyLogWriter: keyLog, InsecureSkipVerify: true},

		// Copy of http.DefaultTransport
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
			DualStack: true,
		}).DialContext,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	if err := http2.ConfigureTransport(transport); err != nil {
		return nil, err
	}
	return transport, nil
}

func (h *AppService) Stop() {
	if h.tlsKeyLog != nil {
		h.tlsKeyLog.Close()
	}
}

func (h *AppService) Upload(url string) (string, error) {
	h.log.Info("[Upload] 尝试下载文件并上传到 企业微信，取得 MediaID", zap.String("url", url))
	ext := filepath.Ext(url)
	tempDir := os.TempDir()
	dstfile, _ := uuid.NewUUID()
	filePath := filepath.Join(tempDir, dstfile.String()+"."+ext)
	client := resty.New()

	resp, err := client.R().
		SetOutput(filePath).
		Get(url)
	if err != nil {
		return "", fmt.Errorf("下载文件失败: %w", err)
	}
	if resp.StatusCode() != http.StatusOK {
		return "", fmt.Errorf("下载文件失败, 状态码: %d", resp.StatusCode())
	}

	f, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer func() {
		f.Close()
		os.Remove(filePath)
	}()

	media, err := workwx.NewMediaFromFile(f)
	if err != nil {
		return "", err
	}

	result, err := h.app.UploadTempImageMedia(media)
	if err != nil {
		return "", err
	}
	return result.MediaID, nil
}

func (h *AppService) SendMessage(msg *AppTxMessage) error {
	if msg.Content == nil {
		return fmt.Errorf("发送的内容为空")
	}

	switch msg.MsgType {
	case "text":
		return h.sendTextMessage(msg)
	case "markdown":
		return h.sendMarkdownMessage(msg)
	case "markdown_v2":
		return h.sendMarkdownV2Message(msg)
	case "image":
		return h.sendImageMessage(msg)
	case "file":
		return h.sendFileMessage(msg)
	case "video":
		return h.sendVideoMessage(msg)
	case "voice":
		return h.sendVoiceMessage(msg)
	case "news":
		return h.sendNewsMessage(msg)
	case "mpnews":
		return h.sendMPNewsMessage(msg)
	case "textcard":
		return h.sendTextCardMessage(msg)
	case "taskcard":
		return h.sendTaskCardMessage(msg)
	case "templatecard":
		return h.sendTemplateCardMessage(msg)
	default:
		return fmt.Errorf("不支持的消息类型: %s", msg.MsgType)
	}
}

func (h *AppService) sendTextMessage(msg *AppTxMessage) error {
	content, ok := msg.Content["content"]
	if !ok {
		return fmt.Errorf("text 消息缺少 content")
	}

	const maxWeComMessageLength = 2048
	// 如果内容超过限制，自动分段发送
	if len(content) > maxWeComMessageLength {
		h.log.Info("[sendTextMessage] 文本消息长度超过限制，自动分段发送",
			zap.Int("content_length", len(content)),
			zap.Int("max_length", maxWeComMessageLength))
		return h.sendSplitTextMessages(msg.Recipient, content, "text", maxWeComMessageLength)
	}

	if err := h.app.SendTextMessage(msg.Recipient, content, false); err != nil {
		h.log.Error("发送文本消息失败", zap.Error(err))
		return err
	}

	h.log.Info("发送文本消息成功",
		zap.String("content", truncate(content, 20)),
		zap.Any("recipient", msg.Recipient))
	return nil
}

func (h *AppService) sendMarkdownMessage(msg *AppTxMessage) error {
	content, ok := msg.Content["content"]
	if !ok {
		return fmt.Errorf("markdown 消息缺少 content")
	}

	const maxWeComMessageLength = 2048
	// 如果内容超过限制，自动分段发送
	if len(content) > maxWeComMessageLength {
		h.log.Info("[sendMarkdownMessage] Markdown消息长度超过限制，自动分段发送",
			zap.Int("content_length", len(content)),
			zap.Int("max_length", maxWeComMessageLength))
		return h.sendSplitTextMessages(msg.Recipient, content, "markdown", maxWeComMessageLength)
	}

	if err := h.app.SendMarkdownMessage(msg.Recipient, content, false); err != nil {
		h.log.Error("发送 markdown 消息失败", zap.Error(err))
		return err
	}

	h.log.Info("发送 markdown 消息成功",
		zap.String("content", truncate(content, 20)),
		zap.Any("recipient", msg.Recipient))
	return nil
}

// sendSplitTextMessages 将长文本内容分割成多条消息发送
// msgType: "text" 或 "markdown"
func (h *AppService) sendSplitTextMessages(recipient *workwx.Recipient, content string, msgType string, maxLength int) error {
	chunks := h.splitContent(content, maxLength)
	h.log.Info("[sendSplitTextMessages] 长文本已分割",
		zap.Int("total_chunks", len(chunks)),
		zap.Int("total_length", len(content)),
		zap.String("msg_type", msgType))

	for i, chunk := range chunks {
		var err error
		if msgType == "text" {
			err = h.app.SendTextMessage(recipient, chunk, false)
		} else {
			err = h.app.SendMarkdownMessage(recipient, chunk, false)
		}

		if err != nil {
			h.log.Error("[sendSplitTextMessages] 发送分段消息失败",
				zap.Int("chunk_index", i+1),
				zap.Int("total_chunks", len(chunks)),
				zap.Error(err))
			return err
		}

		h.log.Debug("[sendSplitTextMessages] 分段消息发送成功",
			zap.Int("chunk_index", i+1),
			zap.Int("total_chunks", len(chunks)),
			zap.Int("chunk_length", len(chunk)))

		// 分段发送时添加短暂延迟，避免发送过快
		if i < len(chunks)-1 {
			time.Sleep(100 * time.Millisecond)
		}
	}

	h.log.Info("[sendSplitTextMessages] 所有分段消息发送完成",
		zap.Int("total_chunks", len(chunks)),
		zap.String("msg_type", msgType))
	return nil
}

// splitContent 将内容按最大长度分割成多个片段，尽量在换行符或句子边界处分割
func (h *AppService) splitContent(content string, maxLength int) []string {
	var chunks []string
	remaining := content

	for len(remaining) > maxLength {
		// 尝试在合适的位置分割
		splitPos := h.findSplitPosition(remaining, maxLength)
		chunks = append(chunks, remaining[:splitPos])
		remaining = remaining[splitPos:]
	}

	// 添加最后一段
	if len(remaining) > 0 {
		chunks = append(chunks, remaining)
	}

	return chunks
}

// findSplitPosition 查找最佳分割位置（优先在换行符处，其次在句子结束处）
func (h *AppService) findSplitPosition(content string, maxLength int) int {
	// 先尝试在 maxLength 范围内找换行符
	for i := maxLength - 1; i >= maxLength/2; i-- {
		if i < len(content) && content[i] == '\n' {
			return i + 1
		}
	}

	// 如果没有换行符，尝试在句子结束处（句号、问号、感叹号）
	punctuations := []rune{'。', '？', '！', '.', '?', '!'}
	for i := maxLength - 1; i >= maxLength/2; i-- {
		if i < len(content) {
			for _, p := range punctuations {
				if rune(content[i]) == p {
					return i + 1
				}
			}
		}
	}

	// 如果都找不到合适位置，则在 maxLength 前一个完整字符处分割
	// 避免截断 UTF-8 多字节字符
	pos := maxLength
	for pos > 0 && (content[pos]&0xc0) == 0x80 {
		pos--
	}
	return pos
}

func (h *AppService) sendImageMessage(msg *AppTxMessage) error {
	imageURL, ok := msg.Content["image_url"]
	if !ok {
		return fmt.Errorf("image 消息缺少 image_url")
	}

	mediaID, err := h.Upload(imageURL)
	if err != nil {
		h.log.Error("上传图片失败", zap.Error(err))
		return err
	}

	if err := h.app.SendImageMessage(msg.Recipient, mediaID, false); err != nil {
		h.log.Error("发送图片消息失败", zap.Error(err))
		return err
	}

	h.log.Info("发送图片消息成功",
		zap.String("media_id", mediaID),
		zap.Any("recipient", msg.Recipient))
	return nil
}

func (h *AppService) sendFileMessage(msg *AppTxMessage) error {
	fileURL, ok := msg.Content["file_url"]
	if !ok {
		return fmt.Errorf("file 消息缺少 file_url")
	}

	mediaID, err := h.Upload(fileURL)
	if err != nil {
		h.log.Error("上传文件失败", zap.Error(err))
		return err
	}

	if err := h.app.SendFileMessage(msg.Recipient, mediaID, false); err != nil {
		h.log.Error("发送文件消息失败", zap.Error(err))
		return err
	}

	h.log.Info("发送文件消息成功",
		zap.String("media_id", mediaID),
		zap.Any("recipient", msg.Recipient))
	return nil
}

func (h *AppService) GetConfig() config.WeixinConfig {
	return h.cfg
}

func (h *AppService) sendMarkdownV2Message(msg *AppTxMessage) error {
	content, ok := msg.Content["content"]
	if !ok {
		return fmt.Errorf("markdown_v2 消息缺少 content")
	}

	if err := h.app.SendMarkdownMessage(msg.Recipient, content, false); err != nil {
		h.log.Error("发送 markdown_v2 消息失败", zap.Error(err))
		return err
	}

	h.log.Info("发送 markdown_v2 消息成功",
		zap.String("content", truncate(content, 20)),
		zap.Any("recipient", msg.Recipient))
	return nil
}

func (h *AppService) sendVideoMessage(msg *AppTxMessage) error {
	videoURL, ok := msg.Content["video_url"]
	if !ok {
		return fmt.Errorf("video 消息缺少 video_url")
	}

	mediaID, err := h.Upload(videoURL)
	if err != nil {
		h.log.Error("上传视频失败", zap.Error(err))
		return err
	}

	title := msg.Content["title"]
	description := msg.Content["description"]

	if err := h.app.SendVideoMessage(msg.Recipient, mediaID, description, title, false); err != nil {
		h.log.Error("发送视频消息失败", zap.Error(err))
		return err
	}

	h.log.Info("发送视频消息成功",
		zap.String("media_id", mediaID),
		zap.Any("recipient", msg.Recipient))
	return nil
}

func (h *AppService) sendVoiceMessage(msg *AppTxMessage) error {
	voiceURL, ok := msg.Content["voice_url"]
	if !ok {
		return fmt.Errorf("voice 消息缺少 voice_url")
	}

	mediaID, err := h.Upload(voiceURL)
	if err != nil {
		h.log.Error("上传语音失败", zap.Error(err))
		return err
	}

	if err := h.app.SendVoiceMessage(msg.Recipient, mediaID, false); err != nil {
		h.log.Error("发送语音消息失败", zap.Error(err))
		return err
	}

	h.log.Info("发送语音消息成功",
		zap.String("media_id", mediaID),
		zap.Any("recipient", msg.Recipient))
	return nil
}

func (h *AppService) sendNewsMessage(msg *AppTxMessage) error {
	articles, err := h.buildArticles(msg.Content)
	if err != nil {
		return err
	}

	if err := h.app.SendNewsMessage(msg.Recipient, articles, false); err != nil {
		h.log.Error("发送图文消息失败", zap.Error(err))
		return err
	}

	h.log.Info("发送图文消息成功",
		zap.Any("articles", len(articles)),
		zap.Any("recipient", msg.Recipient))
	return nil
}

func (h *AppService) sendMPNewsMessage(msg *AppTxMessage) error {
	articles, err := h.buildMPArticles(msg.Content)
	if err != nil {
		return err
	}

	if err := h.app.SendMPNewsMessage(msg.Recipient, articles, false); err != nil {
		h.log.Error("发送 mp 图文消息失败", zap.Error(err))
		return err
	}

	h.log.Info("发送 mp 图文消息成功",
		zap.Any("articles", len(articles)),
		zap.Any("recipient", msg.Recipient))
	return nil
}

func (h *AppService) buildArticles(content map[string]string) ([]workwx.Article, error) {
	var articles []workwx.Article
	i := 1
	for {
		title := content[fmt.Sprintf("title_%d", i)]
		if title == "" {
			break
		}
		article := workwx.Article{
			Title:       title,
			Description: content[fmt.Sprintf("description_%d", i)],
			URL:         content[fmt.Sprintf("url_%d", i)],
			PicURL:      content[fmt.Sprintf("picurl_%d", i)],
			AppID:       content[fmt.Sprintf("appid_%d", i)],
			PagePath:    content[fmt.Sprintf("pagepath_%d", i)],
		}
		articles = append(articles, article)
		i++
	}
	if len(articles) == 0 {
		return nil, fmt.Errorf("news 消息缺少文章内容")
	}
	return articles, nil
}

func (h *AppService) buildMPArticles(content map[string]string) ([]workwx.MPArticle, error) {
	var articles []workwx.MPArticle
	i := 1
	for {
		title := content[fmt.Sprintf("title_%d", i)]
		if title == "" {
			break
		}

		thumbMediaID := content[fmt.Sprintf("thumb_media_id_%d", i)]
		thumbURL := content[fmt.Sprintf("thumb_url_%d", i)]

		// 如果 thumb_media_id 为空但有 thumb_url，则上传图片获取 media_id
		if thumbMediaID == "" && thumbURL != "" {
			h.log.Info("[buildMPArticles] thumb_media_id 为空，自动上传图片获取 media_id", zap.String("thumb_url", thumbURL))
			mediaID, err := h.Upload(thumbURL)
			if err != nil {
				h.log.Error("[buildMPArticles] 上传缩略图失败，将发送无图文的图文消息", zap.Error(err))
				// 上传失败时继续使用空的 media_id（企业微信会显示默认图标）
			} else {
				thumbMediaID = mediaID
				h.log.Info("[buildMPArticles] 缩略图上传成功", zap.String("media_id", thumbMediaID))
			}
		}

		article := workwx.MPArticle{
			Title:            title,
			ThumbMediaID:     thumbMediaID,
			Author:           content[fmt.Sprintf("author_%d", i)],
			ContentSourceURL: content[fmt.Sprintf("content_source_url_%d", i)],
			Content:          content[fmt.Sprintf("content_%d", i)],
			Digest:           content[fmt.Sprintf("digest_%d", i)],
		}
		articles = append(articles, article)
		i++
	}
	if len(articles) == 0 {
		return nil, fmt.Errorf("mpnews 消息缺少文章内容")
	}
	return articles, nil
}

func (h *AppService) sendTextCardMessage(msg *AppTxMessage) error {
	title, ok := msg.Content["title"]
	if !ok {
		return fmt.Errorf("textcard 消息缺少 title")
	}
	description, ok := msg.Content["description"]
	if !ok {
		return fmt.Errorf("textcard 消息缺少 description")
	}
	url, ok := msg.Content["url"]
	if !ok {
		return fmt.Errorf("textcard 消息缺少 url")
	}
	buttonText := msg.Content["button_text"]

	if err := h.app.SendTextCardMessage(msg.Recipient, title, description, url, buttonText, false); err != nil {
		h.log.Error("发送文本卡片消息失败", zap.Error(err))
		return err
	}

	h.log.Info("发送文本卡片消息成功",
		zap.String("title", truncate(title, 20)),
		zap.Any("recipient", msg.Recipient))
	return nil
}

func (h *AppService) sendTaskCardMessage(msg *AppTxMessage) error {
	title, ok := msg.Content["title"]
	if !ok {
		return fmt.Errorf("taskcard 消息缺少 title")
	}
	description := msg.Content["description"]
	url := msg.Content["url"]
	taskid, ok := msg.Content["taskid"]
	if !ok {
		return fmt.Errorf("taskcard 消息缺少 taskid")
	}

	var btns []workwx.TaskCardBtn
	i := 1
	for {
		btnName := msg.Content[fmt.Sprintf("btn_%d_name", i)]
		if btnName == "" {
			break
		}
		btn := workwx.TaskCardBtn{
			Key:         msg.Content[fmt.Sprintf("btn_%d_key", i)],
			Name:        btnName,
			ReplaceName: msg.Content[fmt.Sprintf("btn_%d_replace_name", i)],
			Color:       msg.Content[fmt.Sprintf("btn_%d_color", i)],
		}
		btns = append(btns, btn)
		i++
	}

	if err := h.app.SendTaskCardMessage(msg.Recipient, title, description, url, taskid, btns, false); err != nil {
		h.log.Error("发送任务卡片消息失败", zap.Error(err))
		return err
	}

	h.log.Info("发送任务卡片消息成功",
		zap.String("title", truncate(title, 20)),
		zap.Any("recipient", msg.Recipient))
	return nil
}

func (h *AppService) sendTemplateCardMessage(msg *AppTxMessage) error {
	templateCard, err := h.buildTemplateCard(msg.Content)
	if err != nil {
		return err
	}

	if err := h.app.SendTemplateCardMessage(msg.Recipient, templateCard, false); err != nil {
		h.log.Error("发送模板卡片消息失败", zap.Error(err))
		return err
	}

	h.log.Info("发送模板卡片消息成功",
		zap.Any("recipient", msg.Recipient))
	return nil
}

func (h *AppService) buildTemplateCard(content map[string]string) (workwx.TemplateCard, error) {
	cardType := content["card_type"]
	if cardType == "" {
		return workwx.TemplateCard{}, fmt.Errorf("templatecard 消息缺少 card_type")
	}

	card := workwx.TemplateCard{
		CardType: workwx.TemplateCardType(cardType),
	}

	if content["source_icon_url"] != "" || content["source_desc"] != "" {
		card.Source = workwx.Source{
			IconURL: content["source_icon_url"],
			Desc:    content["source_desc"],
		}
	}

	if content["main_title_title"] != "" {
		card.MainTitle = &workwx.MainTitle{
			Title: content["main_title_title"],
			Desc:  content["main_title_desc"],
		}
	}

	if content["emphasis_content_title"] != "" {
		card.EmphasisContent = &workwx.EmphasisContent{
			Title: content["emphasis_content_title"],
			Desc:  content["emphasis_content_desc"],
		}
	}

	if content["sub_title_text"] != "" {
		card.SubTitleText = content["sub_title_text"]
	}

	if content["image_text_area_title"] != "" || content["image_text_area_desc"] != "" {
		card.ImageTextArea = &workwx.ImageTextArea{
			Title: content["image_text_area_title"],
			Desc:  content["image_text_area_desc"],
			URL:   content["image_text_area_url"],
		}
	}

	if content["card_image_url"] != "" {
		var aspectRatio float32
		if content["card_image_aspect_ratio"] != "" {
			if ar, err := strconv.ParseFloat(content["card_image_aspect_ratio"], 32); err == nil {
				aspectRatio = float32(ar)
			}
		}
		card.CardImage = &workwx.CardImage{
			URL:         content["card_image_url"],
			AspectRatio: aspectRatio,
		}
	}

	i := 1
	for {
		keyName := content[fmt.Sprintf("horizontal_content_list_%d_keyname", i)]
		if keyName == "" {
			break
		}
		listType := 0
		if content[fmt.Sprintf("horizontal_content_list_%d_type", i)] != "" {
			if t, err := strconv.Atoi(content[fmt.Sprintf("horizontal_content_list_%d_type", i)]); err == nil {
				listType = t
			}
		}
		item := workwx.HorizontalContentList{
			KeyName: keyName,
			Value:   content[fmt.Sprintf("horizontal_content_list_%d_value", i)],
			Type:    listType,
			URL:     content[fmt.Sprintf("horizontal_content_list_%d_url", i)],
		}
		card.HorizontalContentList = append(card.HorizontalContentList, item)
		i++
	}

	i = 1
	for {
		title := content[fmt.Sprintf("jump_list_%d_title", i)]
		if title == "" {
			break
		}
		listType := 0
		if content[fmt.Sprintf("jump_list_%d_type", i)] != "" {
			if t, err := strconv.Atoi(content[fmt.Sprintf("jump_list_%d_type", i)]); err == nil {
				listType = t
			}
		}
		item := workwx.JumpList{
			Title: title,
			URL:   content[fmt.Sprintf("jump_list_%d_url", i)],
			Type:  listType,
			Appid: content[fmt.Sprintf("jump_list_%d_appid", i)],
		}
		card.JumpList = append(card.JumpList, item)
		i++
	}

	if content["card_action_type"] != "" {
		actionType := 0
		if t, err := strconv.Atoi(content["card_action_type"]); err == nil {
			actionType = t
		}
		card.CardAction = &workwx.CardAction{
			Type:     actionType,
			URL:      content["card_action_url"],
			Appid:    content["card_action_appid"],
			Pagepath: content["card_action_pagepath"],
		}
	}

	i = 1
	for {
		text := content[fmt.Sprintf("button_list_%d_text", i)]
		if text == "" {
			break
		}
		btnType := 0
		if content[fmt.Sprintf("button_list_%d_type", i)] != "" {
			if t, err := strconv.Atoi(content[fmt.Sprintf("button_list_%d_type", i)]); err == nil {
				btnType = t
			}
		}
		btnStyle := 0
		if content[fmt.Sprintf("button_list_%d_style", i)] != "" {
			if t, err := strconv.Atoi(content[fmt.Sprintf("button_list_%d_style", i)]); err == nil {
				btnStyle = t
			}
		}
		btn := workwx.Button{
			Type:  btnType,
			Text:  text,
			Style: btnStyle,
			Key:   content[fmt.Sprintf("button_list_%d_key", i)],
			URL:   content[fmt.Sprintf("button_list_%d_url", i)],
		}
		card.ButtonList = append(card.ButtonList, btn)
		i++
	}

	return card, nil
}

// truncate 截断字符串（用于日志）
func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

// getContactApp 获取通讯录客户端
// 注意：通讯录同步助手只能用于同步，不能用于查询
// 所以这里统一使用应用客户端
func (h *AppService) getContactApp() *workwx.WorkwxApp {
	h.mu.RLock()
	defer h.mu.RUnlock()
	// 暂时使用应用客户端，因为通讯录同步助手无权调用查询 API
	return h.app
}

func (h *AppService) ListDepts(id int64) ([]*workwx.DeptInfo, error) {
	h.log.Info("【WorkwxAPI】ListDepts - 开始调用")

	// 先检查使用的是哪个客户端（需要加锁）
	h.mu.RLock()
	usingContactApp := h.contactApp != nil
	h.mu.RUnlock()

	if usingContactApp {
		h.log.Info("【WorkwxAPI】ListDepts - 使用通讯录同步客户端")
	} else {
		h.log.Info("【WorkwxAPI】ListDepts - 使用应用客户端")
	}

	app := h.getContactApp()
	if app == nil {
		h.log.Error("【WorkwxAPI】ListDepts - app not initialized")
		return nil, fmt.Errorf("app not initialized")
	}

	h.log.Info("【WorkwxAPI】ListDepts - 调用企业微信API", zap.Int64("dept_id", id))
	result, err := app.ListDepts(id)
	if err != nil {
		h.log.Error("【WorkwxAPI】ListDepts - 调用失败", zap.Int64("dept_id", id), zap.Error(err))
		return nil, err
	}
	h.log.Info("【WorkwxAPI】ListDepts - 调用成功", zap.Int64("dept_id", id), zap.Int("count", len(result)), zap.Any("result", result))
	return result, nil
}

func (h *AppService) ListAllDepts() ([]*workwx.DeptInfo, error) {
	app := h.getContactApp()
	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.ListAllDepts()
}

func (h *AppService) SimpleListDepts(id int64) ([]*workwx.DeptInfo, error) {
	app := h.getContactApp()
	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.SimpleListDepts(id)
}

func (h *AppService) SimpleListAllDepts() ([]*workwx.DeptInfo, error) {
	app := h.getContactApp()
	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.SimpleListAllDepts()
}

func (h *AppService) CreateDept(deptInfo *workwx.DeptInfo) (int64, error) {
	app := h.getContactApp()
	if app == nil {
		return 0, fmt.Errorf("app not initialized")
	}
	return app.CreateDept(deptInfo)
}

func (h *AppService) GetUser(userID string) (*workwx.UserInfo, error) {
	app := h.getContactApp()
	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetUser(userID)
}

func (h *AppService) ListUsersByDeptID(deptID int64, fetchChild bool) ([]*workwx.UserInfo, error) {
	app := h.getContactApp()
	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.ListUsersByDeptID(deptID, fetchChild)
}

func (h *AppService) GetUserIDByMobile(mobile string) (string, error) {
	app := h.getContactApp()
	if app == nil {
		return "", fmt.Errorf("app not initialized")
	}
	return app.GetUserIDByMobile(mobile)
}

func (h *AppService) GetUserIDByEmail(email string, emailType workwx.EmailType) (string, error) {
	app := h.getContactApp()
	if app == nil {
		return "", fmt.Errorf("app not initialized")
	}
	return app.GetUserIDByEmail(email, emailType)
}

func (h *AppService) UpdateUser(userDetail *workwx.UserDetail) error {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return fmt.Errorf("app not initialized")
	}
	return app.UpdateUser(userDetail)
}

func (h *AppService) GetUserInfoByCode(code string) (*workwx.UserIdentityInfo, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetUserInfoByCode(code)
}

func (h *AppService) GetUserJoinQrcode(sizeType workwx.SizeType) (string, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return "", fmt.Errorf("app not initialized")
	}
	return app.GetUserJoinQrcode(sizeType)
}

func (h *AppService) CreateAppchat(chatInfo workwx.ChatInfo) (string, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return "", fmt.Errorf("app not initialized")
	}
	return app.CreateAppchat(&chatInfo)
}

func (h *AppService) UpdateAppchat(chatInfo workwx.ChatInfo, addMemberUserIDs, delMemberUserIDs []string) error {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return fmt.Errorf("app not initialized")
	}
	return app.UpdateAppchat(chatInfo, addMemberUserIDs, delMemberUserIDs)
}

func (h *AppService) GetAppchat(chatID string) (*workwx.ChatInfo, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetAppchat(chatID)
}

func (h *AppService) GetAppChatInfo(chatID string) (*workwx.RespAppChatInfo, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetAppChatInfo(chatID)
}

func (h *AppService) GetAppChatList(req workwx.ReqChatList) (*workwx.RespAppchatList, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetAppChatList(req)
}

func (h *AppService) GetGroupChatInfo(chatID string, chatNeedName int64) (*workwx.RespGroupChatInfo, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetGroupChatInfo(chatID, chatNeedName)
}

func (h *AppService) GetGroupChatList(req workwx.ReqChatList) (*workwx.RespGroupChatList, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetGroupChatList(req)
}

func (h *AppService) ListExternalContact(userID string) ([]string, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.ListExternalContact(userID)
}

func (h *AppService) GetExternalContact(externalUserID string) (*workwx.ExternalContactInfo, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetExternalContact(externalUserID)
}

func (h *AppService) RemarkExternalContact(req *workwx.ExternalContactRemark) error {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return fmt.Errorf("app not initialized")
	}
	return app.RemarkExternalContact(req)
}

func (h *AppService) ExternalContactListFollowUser() (*workwx.ExternalContactFollowUserList, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.ExternalContactListFollowUser()
}

func (h *AppService) ListExternalContactCorpTags(tagIDs string) ([]workwx.ExternalContactCorpTagGroup, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.ListExternalContactCorpTags(tagIDs)
}

func (h *AppService) AddExternalContactCorpTag(req workwx.ExternalContactAddCorpTagGroup) (workwx.ExternalContactCorpTagGroup, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return workwx.ExternalContactCorpTagGroup{}, fmt.Errorf("app not initialized")
	}
	return app.AddExternalContactCorpTag(req)
}

func (h *AppService) EditExternalContactCorpTag(id, name string, order uint32) error {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return fmt.Errorf("app not initialized")
	}
	return app.EditExternalContactCorpTag(id, name, order)
}

func (h *AppService) DelExternalContactCorpTag(tagID, groupID []string) error {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return fmt.Errorf("app not initialized")
	}
	return app.DelExternalContactCorpTag(tagID, groupID)
}

func (h *AppService) MarkExternalContactTag(userID, externalUserID string, addTag, removeTag []string) error {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return fmt.Errorf("app not initialized")
	}
	return app.MarkExternalContactTag(userID, externalUserID, addTag, removeTag)
}

func (h *AppService) ExternalContactAddContact(t int, scene, style int, remark string, skipVerify bool, state string, user []string, party []int, isTemp bool, expiresIn, corpName int, corpFullName string, conclusions workwx.Conclusions) (*workwx.ExternalContactAddContact, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.ExternalContactAddContact(t, scene, style, remark, skipVerify, state, user, party, isTemp, expiresIn, corpName, corpFullName, conclusions)
}

func (h *AppService) ListUnassignedExternalContact(pageID, pageSize uint32, cursor string) (*workwx.ExternalContactUnassignedList, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.ListUnassignedExternalContact(pageID, pageSize, cursor)
}

func (h *AppService) TransferCustomer(handoverUserID, takeoverUserID string, externalUserIDs []string) (workwx.TransferCustomerResult, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return workwx.TransferCustomerResult{}, fmt.Errorf("app not initialized")
	}
	return app.TransferCustomer(handoverUserID, takeoverUserID, externalUserIDs)
}

func (h *AppService) ResignedTransferCustomer(handoverUserID, takeoverUserID string, externalUserIDs []string) (workwx.TransferCustomerResult, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return workwx.TransferCustomerResult{}, fmt.Errorf("app not initialized")
	}
	return app.ResignedTransferCustomer(handoverUserID, takeoverUserID, externalUserIDs)
}

func (h *AppService) GetTransferCustomerResult(handoverUserID, takeoverUserID, cursor string) (*workwx.CustomerTransferResult, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetTransferCustomerResult(handoverUserID, takeoverUserID, cursor)
}

func (h *AppService) GetTransferResignedCustomerResult(handoverUserID, takeoverUserID, cursor string) (*workwx.CustomerTransferResult, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetTransferResignedCustomerResult(handoverUserID, takeoverUserID, cursor)
}

func (h *AppService) GetTransferExternalContactResult(externalUserID, handoverUserID, takeoverUserID string) (*workwx.ExternalContactTransferResult, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetTransferExternalContactResult(externalUserID, handoverUserID, takeoverUserID)
}

func (h *AppService) BatchListExternalContact(userID, cursor string, limit int) (*workwx.BatchListExternalContactsResp, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.BatchListExternalContact(userID, cursor, limit)
}

func (h *AppService) BatchListExternalContactByIDList(userIDList []string, cursor string, limit int) (*workwx.BatchListExternalContactsResp, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.BatchListExternalContactByIDList(userIDList, cursor, limit)
}

func (h *AppService) UploadTempFileMedia(media *workwx.Media) (*workwx.MediaUploadResult, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.UploadTempFileMedia(media)
}

func (h *AppService) UploadTempVideoMedia(media *workwx.Media) (*workwx.MediaUploadResult, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.UploadTempVideoMedia(media)
}

func (h *AppService) UploadTempVoiceMedia(media *workwx.Media) (*workwx.MediaUploadResult, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.UploadTempVoiceMedia(media)
}

func (h *AppService) UploadPermanentImageMedia(media *workwx.Media) (string, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return "", fmt.Errorf("app not initialized")
	}
	return app.UploadPermanentImageMedia(media)
}

func (h *AppService) GetTempMedia(mediaID string) (io.ReadCloser, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetTempMedia(mediaID)
}

func (h *AppService) GetAgentList() ([]workwx.AgentItem, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetAgentList()
}

func (h *AppService) GetAgentInfo(agentID int64) (*workwx.AgentInfo, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetAgentInfo(agentID)
}

func (h *AppService) GetCurrentAgentInfo() (*workwx.AgentInfo, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.GetCurrentAgentInfo()
}

func (h *AppService) JSCode2Session(jscode string) (*workwx.JSCodeSession, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.JSCode2Session(jscode)
}

func (h *AppService) AuthCode2UserInfo(code string) (*workwx.AuthCodeUserInfo, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return nil, fmt.Errorf("app not initialized")
	}
	return app.AuthCode2UserInfo(code)
}

func (h *AppService) ConvertUserIDToOpenID(userID string) (string, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return "", fmt.Errorf("app not initialized")
	}
	return app.ConvertUserIDToOpenID(userID)
}

func (h *AppService) ConvertOpenIDToUserID(openID string) (string, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return "", fmt.Errorf("app not initialized")
	}
	return app.ConvertOpenIDToUserID(openID)
}

func (h *AppService) ConvertOpenGIDToChatID(openGID string) (string, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return "", fmt.Errorf("app not initialized")
	}
	return app.ConvertOpenGIDToChatID(openGID)
}

func (h *AppService) GetJSAPITicket() (string, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return "", fmt.Errorf("app not initialized")
	}
	return app.GetJSAPITicket()
}

func (h *AppService) GetJSAPITicketAgentConfig() (string, error) {
	h.mu.RLock()
	app := h.app
	h.mu.RUnlock()

	if app == nil {
		return "", fmt.Errorf("app not initialized")
	}
	return app.GetJSAPITicketAgentConfig()
}
