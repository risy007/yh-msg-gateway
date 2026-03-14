package openclaw

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/allegro/bigcache/v3"
	"github.com/google/uuid"
	"github.com/risy007/kmyh-config"
	openclawmodel "github.com/risy007/yh-msg-gateway/internal/openclaw/model"
	"github.com/risy007/yh-msg-gateway/internal/weixin"
	"github.com/xen0n/go-workwx/v2"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

const (
	openclawChatCompletionsPath = "/v1/chat/completions"
	openclawFileUploadPath      = "/v1/files/upload"
)

type (
	openclawInParams struct {
		fx.In
		AppConfig *config.AppConfig
		CfgMgr    *config.ConfigManager
		Logger    *zap.Logger
		Ctx       context.Context
	}

	OpenclawService struct {
		mu         sync.RWMutex
		httpClient *http.Client
		cfg        config.OpenclawConfig
		botMap     map[string]config.OpenclawBotConfig // 内部快速查找 map
		log        *zap.Logger
		cache      *bigcache.BigCache
		ctx        context.Context
		appService *weixin.AppService
	}
)

func NewOpenclawService(in openclawInParams) (*OpenclawService, error) {
	log := in.Logger.With(zap.Namespace("[Openclaw接口服务]"))

	weixinCfgGroup, err := in.CfgMgr.GetGroup("common", in.AppConfig.Env, "weixin")
	if err != nil {
		return nil, fmt.Errorf("获取 Weixin 配置组失败: %w", err)
	}

	var wxConfig config.WeixinConfig
	if err := weixinCfgGroup.Unmarshal(&wxConfig); err != nil {
		log.Warn("解析 weixin 配置失败", zap.Error(err))
	}
	openclawConfig := wxConfig.Bots

	if openclawConfig.CachePeriod == "" {
		openclawConfig.CachePeriod = "5m"
	}

	// 设置默认值
	if openclawConfig.Timeout == "" {
		openclawConfig.Timeout = "60s"
	}
	if openclawConfig.StreamChunkTimeout == "" {
		openclawConfig.StreamChunkTimeout = "30s"
	}
	if openclawConfig.TotalTimeout == "" {
		openclawConfig.TotalTimeout = "300s"
	}
	if openclawConfig.MaxRetries == 0 {
		openclawConfig.MaxRetries = 3
	}
	if openclawConfig.AckMessage == "" {
		openclawConfig.AckMessage = "我已经收到了您发来的消息，正抓紧时间处理，等有结果了再报告您！"
	}
	if openclawConfig.TimeoutMessage == "" {
		openclawConfig.TimeoutMessage = "后端执行任务超时了（超过 %v），请稍后重试或联系管理员。"
	}

	// 解析超时时间
	timeout, err := time.ParseDuration(openclawConfig.Timeout)
	if err != nil {
		log.Warn("解析超时时间失败，使用默认值", zap.String("timeout", openclawConfig.Timeout), zap.Error(err))
		timeout = 60 * time.Second
	}

	// 解析流式分块超时
	streamChunkTimeout, err := time.ParseDuration(openclawConfig.StreamChunkTimeout)
	if err != nil {
		log.Warn("解析流式分块超时失败，使用默认值", zap.String("stream_chunk_timeout", openclawConfig.StreamChunkTimeout), zap.Error(err))
		streamChunkTimeout = 30 * time.Second
	}

	// 解析总超时时间
	totalTimeout, err := time.ParseDuration(openclawConfig.TotalTimeout)
	if err != nil {
		log.Warn("解析总超时时间失败，使用默认值", zap.String("total_timeout", openclawConfig.TotalTimeout), zap.Error(err))
		totalTimeout = 300 * time.Second
	}

	duration, err := time.ParseDuration(openclawConfig.CachePeriod)
	if err != nil {
		return nil, fmt.Errorf("解析 CachePeriod 失败: %w", err)
	}
	cacheCfg := bigcache.DefaultConfig(duration)
	cache, err := bigcache.New(in.Ctx, cacheCfg)
	if err != nil {
		return nil, fmt.Errorf("初始化 BigCache 失败: %w", err)
	}

	// 构建内部快速查找映射
	botMap := make(map[string]config.OpenclawBotConfig)
	for _, bot := range openclawConfig.List {
		botMap[bot.UserID] = bot
	}

	service := &OpenclawService{
		httpClient: &http.Client{
			Timeout: timeout,
		},
		cfg:    openclawConfig,
		botMap: botMap,
		log:    log,
		cache:  cache,
		ctx:    in.Ctx,
	}
	log.Info("Openclaw 服务初始化完成",
		zap.Duration("timeout", timeout),
		zap.Duration("stream_chunk_timeout", streamChunkTimeout),
		zap.Duration("total_timeout", totalTimeout),
		zap.Bool("stream_output", openclawConfig.StreamOutput),
		zap.Int("max_retries", openclawConfig.MaxRetries),
		zap.Int("bot_count", len(botMap)))

	weixinCfgGroup.OnChange(func() {
		log.Info("OpenClaw 配置 (from weixin group) 已更新，正在应用变更...")

		var newWxConf config.WeixinConfig
		if err := weixinCfgGroup.Unmarshal(&newWxConf); err != nil {
			log.Error("解析新 weixin 配置失败", zap.Error(err))
			return
		}
		newConf := newWxConf.Bots

		// 更新内部映射
		newBotMap := make(map[string]config.OpenclawBotConfig)
		for _, bot := range newConf.List {
			newBotMap[bot.UserID] = bot
		}

		service.mu.Lock()
		oldCachePeriod := service.cfg.CachePeriod
		service.cfg = newConf
		service.botMap = newBotMap
		service.mu.Unlock()

		if oldCachePeriod != newConf.CachePeriod {
			log.Info("OpenClaw CachePeriod 变更，重新初始化缓存...")
			newDuration, err := time.ParseDuration(newConf.CachePeriod)
			if err == nil {
				newCacheCfg := bigcache.DefaultConfig(newDuration)
				newCache, err := bigcache.New(in.Ctx, newCacheCfg)
				if err == nil {
					service.mu.Lock()
					service.cache = newCache
					service.mu.Unlock()
					log.Info("OpenClaw 缓存重新初始化成功")
				}
			}
		}
	})

	return service, nil
}

func (s *OpenclawService) SetAppService(appSvc *weixin.AppService) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.appService = appSvc
	s.log.Info("[SetAppService] 已设置 AppService，使用内部直接调用")
}

func (s *OpenclawService) HandleMessage(msg *weixin.AppRxMessage) error {
	s.mu.RLock()
	appSvc := s.appService
	s.mu.RUnlock()

	if appSvc == nil {
		return fmt.Errorf("AppService 未初始化")
	}
	s.handleWxRxMessage(msg)
	return nil
}

func (s *OpenclawService) Start() error {
	s.log.Info("[Start] 启动 OpenClaw 服务（内部模块通信模式）", zap.String("StartTime", time.Now().Format("2006-01-02 15:04:05")))
	<-s.ctx.Done()
	return nil
}

func (s *OpenclawService) getBotConfig(userID string) (config.OpenclawBotConfig, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.botMap == nil {
		return config.OpenclawBotConfig{}, false
	}

	bot, ok := s.botMap[userID]
	if !ok {
		bot, ok = s.botMap["default"]
	}
	return bot, ok
}

func (s *OpenclawService) doOpenClawRequest(req *openclawmodel.OpenClawChatRequest) (*openclawmodel.OpenClawChatResponse, error) {
	bot, ok := s.getBotConfig(req.User)
	if !ok {
		return nil, fmt.Errorf("bot config not found for user %s and no default bot", req.User)
	}

	s.mu.RLock()
	baseURL := bot.BaseURL
	apiKey := bot.APIKey
	cfgModel := s.cfg.Model
	httpClient := s.httpClient
	s.mu.RUnlock()

	if baseURL == "" || apiKey == "" {
		return nil, fmt.Errorf("openclaw base url 或 api key 未配置")
	}

	fullURL := baseURL
	if !strings.HasSuffix(baseURL, "/v1/chat/completions") {
		fullURL = baseURL + openclawChatCompletionsPath
	}
	s.log.Debug(fmt.Sprintf("[doOpenClawRequest] 请求 URL: %s", fullURL))

	if req.Model == "" {
		req.Model = cfgModel
	}

	jsonData, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	httpReq, err := http.NewRequest("POST", fullURL, bytes.NewBuffer(jsonData))
	if err != nil {
		return nil, fmt.Errorf("failed to create http request: %w", err)
	}

	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+apiKey)

	resp, err := httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	s.log.Debug(fmt.Sprintf("[doOpenClawRequest] 响应状态码: %d", resp.StatusCode))
	s.log.Debug(fmt.Sprintf("[doOpenClawRequest] 响应体: %s", string(respBody)))

	if resp.StatusCode != http.StatusOK {
		var errorResp openclawmodel.OpenClawErrorResponse
		if err := json.Unmarshal(respBody, &errorResp); err == nil {
			return nil, fmt.Errorf("openclaw error: %s", errorResp.Error.Message)
		}
		return nil, fmt.Errorf("openai 返回错误状态码 %d: %s", resp.StatusCode, string(respBody))
	}

	var chatResp openclawmodel.OpenClawChatResponse
	if err := json.Unmarshal(respBody, &chatResp); err != nil {
		return nil, fmt.Errorf("failed to parse success response: %w", err)
	}

	s.log.Debug("[doOpenClawRequest] 调用成功")
	return &chatResp, nil
}

// doOpenClawRequestWithContext 发送 OpenClaw API 请求（带超时控制）
func (s *OpenclawService) doOpenClawRequestWithContext(ctx context.Context, req *openclawmodel.OpenClawChatRequest) (*openclawmodel.OpenClawChatResponse, error) {
	bot, ok := s.getBotConfig(req.User)
	if !ok {
		return nil, fmt.Errorf("bot config not found for user %s and no default bot", req.User)
	}

	s.mu.RLock()
	baseURL := bot.BaseURL
	apiKey := bot.APIKey
	cfgModel := s.cfg.Model
	httpClient := s.httpClient
	s.mu.RUnlock()

	if baseURL == "" || apiKey == "" {
		return nil, fmt.Errorf("openclaw base url 或 api key 未配置")
	}

	fullURL := baseURL
	if !strings.HasSuffix(baseURL, "/v1/chat/completions") {
		fullURL = baseURL + openclawChatCompletionsPath
	}
	s.log.Debug(fmt.Sprintf("[doOpenClawRequestWithContext] 请求 URL: %s", fullURL))

	if req.Model == "" {
		req.Model = cfgModel
	}

	jsonData, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, "POST", fullURL, bytes.NewBuffer(jsonData))
	if err != nil {
		return nil, fmt.Errorf("failed to create http request: %w", err)
	}

	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+apiKey)

	resp, err := httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	s.log.Debug(fmt.Sprintf("[doOpenClawRequestWithContext] 响应状态码: %d", resp.StatusCode))
	s.log.Debug(fmt.Sprintf("[doOpenClawRequestWithContext] 响应体: %s", string(respBody)))

	if resp.StatusCode != http.StatusOK {
		var errorResp openclawmodel.OpenClawErrorResponse
		if err := json.Unmarshal(respBody, &errorResp); err == nil {
			return nil, fmt.Errorf("openclaw error: %s", errorResp.Error.Message)
		}
		return nil, fmt.Errorf("openai 返回错误状态码 %d: %s", resp.StatusCode, string(respBody))
	}

	var chatResp openclawmodel.OpenClawChatResponse
	if err := json.Unmarshal(respBody, &chatResp); err != nil {
		return nil, fmt.Errorf("failed to parse success response: %w", err)
	}

	s.log.Debug("[doOpenClawRequestWithContext] 调用成功")
	return &chatResp, nil
}

// DownloadFile 从指定的 URL 下载文件并保存到本地路径
func (s *OpenclawService) DownloadFile(fileURL, outputPath string) (string, error) {
	s.mu.RLock()
	httpClient := s.httpClient
	s.mu.RUnlock()

	s.log.Info("[DownloadFile] 尝试下载文件", zap.String("file_url", fileURL), zap.String("output_path", outputPath))

	resp, err := httpClient.Get(fileURL)
	if err != nil {
		return "", fmt.Errorf("failed to download file from %s: %w", fileURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("failed to download file, received status code %d from %s", resp.StatusCode, fileURL)
	}

	ext := "jpg"
	switch resp.Header.Get("Content-Type") {
	case "image/jpeg":
		ext = "jpg"
	case "image/png":
		ext = "png"
	case "image/gif":
		ext = "gif"
	case "image/webp":
		ext = "webp"
	}
	outputPath = outputPath + "." + ext
	out, err := os.Create(outputPath)
	if err != nil {
		return "", fmt.Errorf("failed to create local file %s: %w", outputPath, err)
	}
	defer out.Close()

	_, err = io.Copy(out, resp.Body)
	if err != nil {
		return "", fmt.Errorf("failed to write downloaded file to %s: %w", outputPath, err)
	}

	s.log.Info("[DownloadFile] 文件成功下载", zap.String("FilePath", outputPath))
	return outputPath, nil
}

// UploadFile 上传文件到 OpenClaw
func (s *OpenclawService) UploadFile(filePath, user string) (map[string]interface{}, error) {
	bot, ok := s.getBotConfig(user)
	if !ok {
		return nil, fmt.Errorf("bot config not found for user %s and no default bot", user)
	}

	s.mu.RLock()
	baseURL := bot.BaseURL
	apiKey := bot.APIKey
	httpClient := s.httpClient
	s.mu.RUnlock()

	s.log.Info("[UploadFile] 尝试上传文件到 OpenClaw")
	if baseURL == "" || apiKey == "" {
		return nil, fmt.Errorf("openclaw base url 或 api key 未配置")
	}

	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)

	part, err := writer.CreateFormFile("file", filepath.Base(filePath))
	if err != nil {
		return nil, fmt.Errorf("failed to create form file: %w", err)
	}
	_, err = io.Copy(part, file)
	if err != nil {
		return nil, fmt.Errorf("failed to copy file content: %w", err)
	}

	if err := writer.WriteField("user", user); err != nil {
		return nil, fmt.Errorf("failed to write user field to form: %w", err)
	}
	writer.Close()

	fullURL := baseURL + openclawFileUploadPath
	req, err := http.NewRequest("POST", fullURL, body)
	if err != nil {
		return nil, fmt.Errorf("failed to create upload request: %w", err)
	}

	req.Header.Set("Content-Type", writer.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+apiKey)

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("upload request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read upload response body: %w", err)
	}

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return nil, fmt.Errorf("upload returned status %d: %s", resp.StatusCode, string(respBody))
	}

	var response map[string]interface{}
	if err := json.Unmarshal(respBody, &response); err != nil {
		return nil, fmt.Errorf("failed to parse upload success response: %w", err)
	}

	s.log.Info("[UploadFile] 文件上传成功。")
	return response, nil
}

func (s *OpenclawService) handleWxRxMessage(msg *weixin.AppRxMessage) {
	s.log.Info("[HandleWxRxMessage] 开始处理接收到的 企业微信 App 消息", zap.String("from", msg.FromUserID))

	s.mu.RLock()
	cache := s.cache
	appSvc := s.appService
	s.mu.RUnlock()

	msgKey := fmt.Sprintf("msg:%d", msg.MsgID)
	if _, err := cache.Get(msgKey); err == nil {
		s.log.Info("[HandleWxRxMessage] 消息已处理过，跳过", zap.String("msgKey", msgKey), zap.Int64("msgID", msg.MsgID))
		return
	}
	cache.Set(msgKey, []byte("processed"))

	var (
		filePath string
	)

	txUser := []string{msg.FromUserID}
	recipient := &workwx.Recipient{
		UserIDs: txUser,
	}

	prompt := s.preprocessMessage(msg)

	// 如果消息为空且是媒体消息，尝试处理附件
	if prompt == "" {
		if msg.MsgType == "image" || msg.MsgType == "file" || msg.MsgType == "video" || msg.MsgType == "voice" {
			if _, ok := msg.Content["MediaID"]; !ok {
				s.log.Info("[HandleWxRxMessage] 消息内容为空且无媒体ID，跳过处理")
				return
			}
			prompt = "附件消息"
		} else {
			s.log.Info("[HandleWxRxMessage] 消息内容为空，跳过处理")
			return
		}
	}

	// 发送确认消息给用户
	s.mu.RLock()
	ackMsg := s.cfg.AckMessage
	if ackMsg == "" {
		ackMsg = s.cfg.AckMessage
	}
	s.mu.RUnlock()
	s.sendAckMessage(recipient, ackMsg)

	// 处理图片下载
	if msg.MsgType == "image" {
		srcpath, ok := msg.Content["PicURL"]
		if ok && srcpath != "" {
			tempDir := os.TempDir()
			dstfile, uuidErr := uuid.NewUUID()
			if uuidErr != nil {
				s.log.Error("[HandleWxRxMessage] 生成UUID失败", zap.Error(uuidErr))
			} else {
				filePath = filepath.Join(tempDir, dstfile.String())
				var err error
				filePath, err = s.DownloadFile(srcpath, filePath)
				if err != nil {
					s.log.Warn("[HandleWxRxMessage] 从 PicURL 下载图片失败，尝试使用 MediaID", zap.Error(err))
					filePath = ""
				}
			}
		}
		// 如果 PicURL 为空或下载失败，尝试使用 MediaID
		if filePath == "" {
			mediaID, ok := msg.Content["MediaID"]
			s.log.Info("[HandleWxRxMessage] 检查 MediaID", zap.String("mediaID", mediaID), zap.Bool("exists", ok))
			if ok && mediaID != "" && appSvc != nil {
				reader, err := appSvc.GetTempMedia(mediaID)
				if err == nil {
					defer reader.Close()
					tempDir := os.TempDir()
					dstfile, uuidErr := uuid.NewUUID()
					if uuidErr != nil {
						s.log.Error("[HandleWxRxMessage] 生成UUID失败", zap.Error(uuidErr))
					} else {
						filePath = filepath.Join(tempDir, dstfile.String()+".jpg")
						out, err := os.Create(filePath)
						if err == nil {
							defer out.Close()
							_, err = io.Copy(out, reader)
							if err != nil {
								s.log.Error("[HandleWxRxMessage] 保存图片文件失败", zap.Error(err))
								os.Remove(filePath)
								filePath = ""
							}
						} else {
							s.log.Error("[HandleWxRxMessage] 创建图片临时文件失败", zap.Error(err))
						}
					}
				} else {
					s.log.Error("[HandleWxRxMessage] 获取图片媒体内容失败", zap.Error(err))
				}
			}
		}
	} else if msg.MsgType == "file" || msg.MsgType == "video" || msg.MsgType == "voice" {
		// 处理其他文件下载 (通过 MediaID)
		mediaID, ok := msg.Content["MediaID"]
		if ok && mediaID != "" && appSvc != nil {
			reader, err := appSvc.GetTempMedia(mediaID)
			if err != nil {
				s.log.Error("[HandleWxRxMessage] 获取媒体内容失败", zap.Error(err))
			} else {
				defer reader.Close()
				tempDir := os.TempDir()
				dstfile, uuidErr := uuid.NewUUID()
				if uuidErr != nil {
					s.log.Error("[HandleWxRxMessage] 生成UUID失败", zap.Error(uuidErr))
				} else {
					fileName := msg.Content["FileName"]
					if fileName == "" {
						fileName = dstfile.String()
					}
					filePath = filepath.Join(tempDir, fileName)
					out, err := os.Create(filePath)
					if err != nil {
						s.log.Error("[HandleWxRxMessage] 创建临时文件失败", zap.Error(err))
					} else {
						defer out.Close()
						_, err = io.Copy(out, reader)
						if err != nil {
							s.log.Error("[HandleWxRxMessage] 保存媒体文件失败", zap.Error(err))
							os.Remove(filePath)
							filePath = ""
						}
					}
				}
			}
		}
	}

	// 构建消息内容 - 支持 Base64 图片和文件附件
	var messageContent interface{}

	s.log.Info("[HandleWxRxMessage] 文件处理", zap.String("filePath", filePath), zap.String("msgType", msg.MsgType))

	if filePath != "" {
		defer os.Remove(filePath)

		// 判断文件类型
		fileExt := strings.ToLower(filepath.Ext(filePath))
		fileName := filepath.Base(filePath)

		// 判断是否为图片类型
		isImage := false
		imageExts := []string{".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp"}
		for _, ext := range imageExts {
			if fileExt == ext {
				isImage = true
				break
			}
		}

		// 获取 MIME 类型
		getMimeType := func(ext string) string {
			mimeTypes := map[string]string{
				".jpg":  "image/jpeg",
				".jpeg": "image/jpeg",
				".png":  "image/png",
				".gif":  "image/gif",
				".webp": "image/webp",
				".bmp":  "image/bmp",
				".mp3":  "audio/mpeg",
				".wav":  "audio/wav",
				".amr":  "audio/amr",
				".mp4":  "video/mp4",
				".3gp":  "video/3gpp",
				".pdf":  "application/pdf",
				".doc":  "application/msword",
				".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
				".xls":  "application/vnd.ms-excel",
				".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
				".ppt":  "application/vnd.ms-powerpoint",
				".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
				".txt":  "text/plain",
			}
			if mime, ok := mimeTypes[ext]; ok {
				return mime
			}
			return "application/octet-stream"
		}

		mimeType := getMimeType(fileExt)

		// 读取文件并转换为 Base64
		fileData, err := os.ReadFile(filePath)
		if err != nil {
			prompt = prompt + "\n[附件: " + fileName + "]"
		} else {
			base64Data := base64.StdEncoding.EncodeToString(fileData)

			// 构建多内容消息
			var contentBlocks []openclawmodel.ContentBlock

			// 添加文本提示
			if prompt != "" {
				contentBlocks = append(contentBlocks, openclawmodel.ContentBlock{
					Type: "text",
					Text: prompt,
				})
			}

			if isImage {
				// 图片使用 image_url
				dataURL := fmt.Sprintf("data:%s;base64,%s", mimeType, base64Data)
				contentBlocks = append(contentBlocks, openclawmodel.ContentBlock{
					Type: "image_url",
					ImageURL: &openclawmodel.ImageURL{
						URL:    dataURL,
						Detail: "auto",
					},
				})
				s.log.Info("[HandleWxRxMessage] 图片已转换为 Base64", zap.String("filepath", filePath), zap.String("mimeType", mimeType))
			} else {
				// 文档/文件使用 file
				dataURL := fmt.Sprintf("data:%s;base64,%s", mimeType, base64Data)
				contentBlocks = append(contentBlocks, openclawmodel.ContentBlock{
					Type: "file",
					File: &openclawmodel.FileData{
						Filename: fileName,
						FileData: dataURL,
					},
				})
				s.log.Info("[HandleWxRxMessage] 文件已转换为 Base64", zap.String("filepath", filePath), zap.String("mimeType", mimeType))
			}

			messageContent = contentBlocks
		}
	}

	// 如果没有文件，使用纯文本
	if messageContent == nil {
		messageContent = prompt
	}

	s.log.Info("[HandleWxRxMessage] 调用 Openclaw API", zap.String("prompt", fmt.Sprintf("%v", prompt)))

	req := &openclawmodel.OpenClawChatRequest{
		Model: "openclaw",
		User:  msg.FromUserID,
		Messages: []openclawmodel.ChatMessage{
			{
				Role:    "user",
				Content: messageContent,
			},
		},
	}

	// 获取扩展配置
	s.mu.RLock()
	streamOutput := s.cfg.StreamOutput
	s.mu.RUnlock()

	// 根据配置选择流式或非流式处理
	if streamOutput {
		s.handleStreamRequest(recipient, req)
	} else {
		s.handleNonStreamRequest(recipient, req)
	}
}

// handleNonStreamRequest 处理非流式请求
func (s *OpenclawService) handleNonStreamRequest(recipient *workwx.Recipient, req *openclawmodel.OpenClawChatRequest) {
	// 记录发送给 Openclaw 的完整请求体
	reqJSON, _ := json.Marshal(req)
	s.log.Info("[handleNonStreamRequest] 发送 Openclaw 请求", zap.String("request", string(reqJSON)))

	// 创建带超时的 context
	s.mu.RLock()
	timeout := s.httpClient.Timeout
	s.mu.RUnlock()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	resp, err := s.doOpenClawRequestWithContext(ctx, req)
	if err != nil {
		s.log.Error("[handleNonStreamRequest] 调用 Openclaw API 错误", zap.String("error", err.Error()))
		// 检查是否是超时错误
		if ctx.Err() == context.DeadlineExceeded {
			s.log.Warn("[handleNonStreamRequest] Openclaw API 调用超时", zap.Duration("timeout", timeout))
			s.sendTimeoutMessage(recipient, timeout)
		}
		return
	}

	if len(resp.Choices) == 0 {
		s.log.Error("[handleNonStreamRequest] Openclaw 响应无内容")
		return
	}

	content, ok := resp.Choices[0].Message.Content.(string)
	if !ok {
		s.log.Error("[handleNonStreamRequest] Openclaw 响应格式错误")
		return
	}

	err = s.postprocessOpenclawResponse(recipient, content)
	if err != nil {
		s.log.Error("[handleNonStreamRequest] 发送响应错误", zap.String("error", err.Error()))
		return
	}

	s.log.Debug("[handleNonStreamRequest] 消息成功发送到企业微信")
}

// handleStreamRequest 处理流式请求 - 支持每N秒分段推送累计内容
// 每次间隔直接推送当前收到的累计完整文本
func (s *OpenclawService) handleStreamRequest(recipient *workwx.Recipient, req *openclawmodel.OpenClawChatRequest) {
	s.log.Info("[handleStreamRequest] 开始流式处理请求（累计推送模式）")

	// 设置流式标志
	req.Stream = true

	// 获取配置
	s.mu.RLock()
	chunkTimeout, _ := time.ParseDuration(s.cfg.StreamChunkTimeout)
	totalTimeout, _ := time.ParseDuration(s.cfg.TotalTimeout)
	maxRetries := s.cfg.MaxRetries
	s.mu.RUnlock()

	// 构建请求
	reqJSON, _ := json.Marshal(req)
	s.log.Info("[handleStreamRequest] 发送流式 Openclaw 请求",
		zap.String("request", string(reqJSON)),
		zap.Duration("chunk_timeout", chunkTimeout),
		zap.Duration("total_timeout", totalTimeout),
		zap.Int("max_retries", maxRetries))

	// 使用总超时控制整个流程
	totalCtx, totalCancel := context.WithTimeout(context.Background(), totalTimeout)
	defer totalCancel()

	// 创建 content channel 用于接收实时内容
	contentChan := make(chan string, 100)
	doneChan := make(chan bool, 1)
	errChan := make(chan error, 1)

	// 启动 goroutine 读取 SSE 流
	go s.readStreamResponse(totalCtx, req, contentChan, doneChan, errChan)

	var currentContent string  // 当前收到的完整累积文本
	var lastSentContent string // 上一次发送的内容（用于避免重复发送相同内容）
	retryCount := 0
	isComplete := false

	// 创建 ticker（使用 stream_chunk_timeout 配置）
	ticker := time.NewTicker(chunkTimeout)
	defer ticker.Stop()

	for !isComplete && retryCount <= maxRetries {
		select {
		case <-totalCtx.Done():
			s.log.Warn("[handleStreamRequest] 达到总超时时间")
			if currentContent != "" && currentContent != lastSentContent {
				s.sendStreamResult(recipient, currentContent, true)
			} else if currentContent == "" {
				s.sendTimeoutMessage(recipient, totalTimeout)
			}
			return

		case err := <-errChan:
			s.log.Error("[handleStreamRequest] 流式请求错误", zap.Error(err))
			s.sendErrorMessage(recipient, fmt.Sprintf("流式处理出错：%v", err))
			return

		case content := <-contentChan:
			// 收到新内容，智能判断是增量还是完整文本
			if content != "" {
				// 如果新内容以当前内容开头，说明是完整文本，直接替换
				// 否则是增量文本，追加到当前内容
				if strings.HasPrefix(content, currentContent) {
					// 完整文本模式
					currentContent = content
				} else {
					// 增量文本模式
					currentContent += content
				}
				s.log.Debug("[handleStreamRequest] 收到流式内容",
					zap.Int("content_length", len(content)),
					zap.Int("total_length", len(currentContent)))
			}

		case <-doneChan:
			// 流已完整接收
			isComplete = true
			s.log.Info("[handleStreamRequest] 流式响应已完成")

		case <-ticker.C:
			// 每 stream_chunk_timeout 检查一次，直接推送当前累计内容
			if currentContent != "" && currentContent != lastSentContent {
				isFinal := isComplete || retryCount >= maxRetries-1
				s.log.Info("[handleStreamRequest] 达到分块超时，推送累计内容",
					zap.Int("content_length", len(currentContent)),
					zap.Int("retry_count", retryCount),
					zap.Duration("chunk_timeout", chunkTimeout))
				s.sendStreamResult(recipient, currentContent, isFinal)
				lastSentContent = currentContent
				retryCount++
			}
		}
	}

	// 发送最终结果
	if currentContent != "" && currentContent != lastSentContent {
		s.sendStreamResult(recipient, currentContent, true)
	} else if currentContent == "" {
		s.sendErrorMessage(recipient, "未能获取到任何响应内容")
	}
}

// readStreamResponse 在 goroutine 中读取 SSE 流，实时发送内容到 channel
func (s *OpenclawService) readStreamResponse(ctx context.Context, req *openclawmodel.OpenClawChatRequest, contentChan chan<- string, doneChan chan<- bool, errChan chan<- error) {
	bot, ok := s.getBotConfig(req.User)
	if !ok {
		errChan <- fmt.Errorf("bot config not found for user %s and no default bot", req.User)
		return
	}

	s.mu.RLock()
	baseURL := bot.BaseURL
	apiKey := bot.APIKey
	cfgModel := s.cfg.Model
	httpClient := s.httpClient
	s.mu.RUnlock()

	if baseURL == "" || apiKey == "" {
		errChan <- fmt.Errorf("openclaw base url 或 api key 未配置")
		return
	}

	fullURL := baseURL
	if !strings.HasSuffix(baseURL, "/v1/chat/completions") {
		fullURL = baseURL + openclawChatCompletionsPath
	}

	if req.Model == "" {
		req.Model = cfgModel
	}

	jsonData, err := json.Marshal(req)
	if err != nil {
		errChan <- fmt.Errorf("failed to marshal request: %w", err)
		return
	}

	httpReq, err := http.NewRequestWithContext(ctx, "POST", fullURL, bytes.NewBuffer(jsonData))
	if err != nil {
		errChan <- fmt.Errorf("failed to create http request: %w", err)
		return
	}

	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+apiKey)
	httpReq.Header.Set("Accept", "text/event-stream")

	resp, err := httpClient.Do(httpReq)
	if err != nil {
		errChan <- fmt.Errorf("request failed: %w", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		errChan <- fmt.Errorf("openclaw returned status %d: %s", resp.StatusCode, string(respBody))
		return
	}

	// 读取 SSE 流
	reader := bufio.NewReader(resp.Body)

	for {
		select {
		case <-ctx.Done():
			// 总超时，正常结束
			s.log.Debug("[readStreamResponse] 总超时，停止读取")
			return
		default:
		}

		line, err := reader.ReadString('\n')
		if err != nil {
			if err == io.EOF {
				// 流正常结束
				doneChan <- true
				return
			}
			errChan <- err
			return
		}

		line = strings.TrimSpace(line)
		if line == "" || !strings.HasPrefix(line, "data: ") {
			continue
		}

		data := strings.TrimPrefix(line, "data: ")
		if data == "[DONE]" {
			doneChan <- true
			return
		}

		// 解析流式响应
		var streamResp openclawmodel.OpenClawStreamResponse
		if err := json.Unmarshal([]byte(data), &streamResp); err != nil {
			s.log.Warn("[readStreamResponse] 解析流式响应失败", zap.String("data", data), zap.Error(err))
			continue
		}

		if len(streamResp.Choices) > 0 {
			delta := streamResp.Choices[0].Delta.Content
			// OpenClaw 返回的 delta 是完整累积文本，直接发送（即使为空也发送，确保及时更新）
			select {
			case contentChan <- delta:
			case <-ctx.Done():
				return
			}
			if streamResp.Choices[0].FinishReason != "" {
				doneChan <- true
				return
			}
		}
	}
}

// sendStreamResult 发送流式结果（增量推送模式）
func (s *OpenclawService) sendStreamResult(recipient *workwx.Recipient, content string, isFinal bool) {
	if content == "" {
		return
	}

	if isFinal {
		s.log.Info("[sendStreamResult] 发送最终结果", zap.Int("content_length", len(content)))
	} else {
		s.log.Info("[sendStreamResult] 发送增量内容", zap.Int("content_length", len(content)))
	}

	s.postprocessOpenclawResponse(recipient, content)
}

// sendErrorMessage 发送错误消息
func (s *OpenclawService) sendErrorMessage(recipient *workwx.Recipient, message string) {
	s.log.Error("[sendErrorMessage] 发送错误消息", zap.String("message", message))
	c := make(map[string]string)
	c["content"] = "❌ " + message
	txMsg := &weixin.AppTxMessage{
		Recipient: recipient,
		MsgType:   "text",
		Content:   c,
	}
	if err := s.sendTxMessage(txMsg); err != nil {
		s.log.Error("[sendErrorMessage] 发送错误消息失败", zap.Error(err))
	}
}

// sendAckMessage 发送确认消息给用户
func (s *OpenclawService) sendAckMessage(recipient *workwx.Recipient, content string) {
	s.log.Info("[sendAckMessage] 发送确认消息", zap.String("content", content))
	c := make(map[string]string)
	c["content"] = content
	txMsg := &weixin.AppTxMessage{
		Recipient: recipient,
		MsgType:   "text",
		Content:   c,
	}
	if err := s.sendTxMessage(txMsg); err != nil {
		s.log.Error("[sendAckMessage] 发送确认消息失败", zap.Error(err))
	}
}

// sendTimeoutMessage 发送超时通知给用户
func (s *OpenclawService) sendTimeoutMessage(recipient *workwx.Recipient, timeout time.Duration) {
	s.mu.RLock()
	timeoutMsgTemplate := s.cfg.TimeoutMessage
	s.mu.RUnlock()

	if timeoutMsgTemplate == "" {
		timeoutMsgTemplate = s.cfg.TimeoutMessage
	}

	timeoutMsg := fmt.Sprintf(timeoutMsgTemplate, timeout)
	s.log.Info("[sendTimeoutMessage] 发送超时通知", zap.String("message", timeoutMsg))
	c := make(map[string]string)
	c["content"] = timeoutMsg
	txMsg := &weixin.AppTxMessage{
		Recipient: recipient,
		MsgType:   "text",
		Content:   c,
	}
	if err := s.sendTxMessage(txMsg); err != nil {
		s.log.Error("[sendTimeoutMessage] 发送超时通知失败", zap.Error(err))
	}
}

func (s *OpenclawService) preprocessMessage(msg *weixin.AppRxMessage) string {
	if msg.MsgType == "text" {
		return msg.Content["content"]
	}
	if msg.MsgType == "image" {
		return "识别图片信息"
	}
	if msg.MsgType == "file" {
		return "分析文件: " + msg.Content["FileName"]
	}
	return ""
}

func (s *OpenclawService) postprocessOpenclawResponse(recipient *workwx.Recipient, content string) error {
	s.log.Debug("[postprocessOpenclawResponse] 开始后处理响应")

	// 直接发送消息，分段逻辑已在 workwx 层统一处理
	c := make(map[string]string)
	c["content"] = content
	txMsg := &weixin.AppTxMessage{
		Recipient: recipient,
		MsgType:   "markdown",
		Content:   c,
	}
	return s.sendTxMessage(txMsg)
}

func (s *OpenclawService) sendTxMessage(msg *weixin.AppTxMessage) error {
	if s.appService != nil {
		return s.appService.SendMessage(msg)
	}
	return fmt.Errorf("无法发送消息：AppService 未初始化")
}

func (s *OpenclawService) HandleFuiouNotify(pushData interface{}) error {
	s.log.Info("[HandleFuiouNotify] 开始处理富友支付通知")

	dataBytes, err := json.Marshal(pushData)
	if err != nil {
		s.log.Error("[HandleFuiouNotify] 序列化支付通知失败", zap.Error(err))
		return err
	}

	prompt := fmt.Sprintf("收到一笔富友支付通知，详情如下：%s。请简洁总结这条支付信息，包括：交易金额、支付方式、交易状态、订单号。", string(dataBytes))

	req := &openclawmodel.OpenClawChatRequest{
		Model: "",
		Messages: []openclawmodel.ChatMessage{
			{
				Role:    "user",
				Content: prompt,
			},
		},
	}

	resp, err := s.doOpenClawRequest(req)
	if err != nil {
		s.log.Error("[HandleFuiouNotify] 调用 OpenClaw API 错误", zap.String("error", err.Error()))
		return err
	}

	if len(resp.Choices) == 0 {
		s.log.Error("[HandleFuiouNotify] OpenClaw 响应无内容")
		return fmt.Errorf("OpenClaw 响应无内容")
	}

	content, ok := resp.Choices[0].Message.Content.(string)
	if !ok {
		return fmt.Errorf("OpenClaw 响应格式错误")
	}
	s.log.Info("[HandleFuiouNotify] OpenClaw 处理结果", zap.String("content", content))

	txUser := []string{}
	s.mu.RLock()
	if s.cfg.NotifyUsers != "" {
		txUser = strings.Split(s.cfg.NotifyUsers, ",")
	}
	s.mu.RUnlock()

	if len(txUser) > 0 {
		recipient := &workwx.Recipient{
			UserIDs: txUser,
		}
		c := make(map[string]string)
		c["content"] = content
		txMsg := &weixin.AppTxMessage{
			Recipient: recipient,
			MsgType:   "markdown",
			Content:   c,
		}
		if err := s.sendTxMessage(txMsg); err != nil {
			s.log.Error("[HandleFuiouNotify] 发送消息失败", zap.Error(err))
			return err
		}
		s.log.Info("[HandleFuiouNotify] 消息已发送到企业微信")
	}

	return nil
}
