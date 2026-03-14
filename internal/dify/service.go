package dify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/allegro/bigcache/v3"
	"github.com/google/uuid"
	"github.com/risy007/kmyh-config"
	model "github.com/risy007/yh-msg-gateway/internal/dify/model"
	"github.com/risy007/yh-msg-gateway/internal/weixin"
	"github.com/risy007/yh-msg-gateway/utils"
	"github.com/xen0n/go-workwx/v2"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"io"
	"mime/multipart"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	difyChatMessagesPath       = "/v1/chat-messages"       // Dify 聊天消息 API 的相对路径
	difyCompletionMessagesPath = "/v1/completion-messages" // Dify 补全消息 API 的相对路径
	difyWorkflowRunPath        = "/v1/workflows/run"       // Dify 工作流运行 API 的相对路径
	responseModeBlocking       = "blocking"                // Dify API 响应模式：阻塞模式，表示等待完整响应
	defaultRole                = "员工"                      // Dify API 请求中 inputs 字段的默认角色，如果未指定
	maxRetries                 = 3                         // API 请求失败时的最大重试次数
	difyFileUploadPath         = "/v1/files/upload"        // Dify 文件上传 API 的相对路径
)

// DifyService 结构体定义了与 Dify API 交互的服务
// 它封装了 HTTP 客户端和 Dify 相关的配置，提供了调用 Dify 各类 API 的方法。
type (
	difyInParams struct {
		fx.In
		AppConfig *config.AppConfig
		CfgMgr    *config.ConfigManager
		Logger    *zap.Logger
		Ctx       context.Context
	}

	DifyService struct {
		mu         sync.RWMutex
		httpClient *http.Client      // httpClient 是一个 HTTP 客户端实例，用于发送请求并复用连接，提高效率
		cfg        config.DifyConfig // cfg 是应用程序配置，用于获取 Dify API 相关的设置，如 API Key 和 Base URL
		log        *zap.Logger
		cache      *bigcache.BigCache
		ctx        context.Context
		appService *weixin.AppService
	}
)

// NewDifyService 创建并返回一个新的 DifyService 实例
// cfg: 应用程序配置，用于初始化 DifyService
// 它初始化一个带有默认超时时间的 HTTP 客户端，确保 API 请求不会无限期等待。
func NewDifyService(in difyInParams) (*DifyService, error) {
	log := in.Logger.With(zap.Namespace("[Dify接口服务]"))

	difyCfgGroup, err := in.CfgMgr.GetGroup(in.AppConfig.AppName, in.AppConfig.Env, "dify")
	if err != nil {
		return nil, fmt.Errorf("获取 Dify 配置组失败: %w", err)
	}

	// 反序列化到结构体
	var difyConfig config.DifyConfig
	if err := difyCfgGroup.Unmarshal(&difyConfig); err != nil {
		log.Warn("解析 dify 配置失败", zap.Error(err))
	}

	if difyConfig.CachePeriod == "" {
		difyConfig.CachePeriod = "5m"
	}

	// 设置默认超时时间，通过配置文件的 timeout 字段或环境变量 DIFY_TIMEOUT
	timeout := 60 * time.Second

	// 尝试从环境变量读取
	if envTimeout := os.Getenv("DIFY_TIMEOUT"); envTimeout != "" {
		if d, err := time.ParseDuration(envTimeout); err == nil {
			timeout = d
			log.Info("从环境变量读取到 Dify 超时配置", zap.Duration("timeout", timeout))
		} else {
			log.Warn("解析 DIFY_TIMEOUT 环境变量失败，使用默认值", zap.String("value", envTimeout), zap.Error(err))
		}
	}

	duration, err := time.ParseDuration(difyConfig.CachePeriod)
	if err != nil {
		return nil, fmt.Errorf("解析 CachePeriod 失败: %w", err)
	}
	cacheCfg := bigcache.DefaultConfig(duration)
	cache, err := bigcache.New(in.Ctx, cacheCfg)
	if err != nil {
		return nil, fmt.Errorf("初始化 BigCache 失败: %w", err)
	}

	service := &DifyService{
		httpClient: &http.Client{
			Timeout: timeout, // 使用配置的超时时间
		},
		cfg:   difyConfig,
		log:   log,
		cache: cache,
		ctx:   in.Ctx,
	}
	log.Info("Dify 服务初始化完成", zap.Duration("timeout", timeout))

	// 监听配置变更
	difyCfgGroup.OnChange(func() {
		log.Info("Dify 配置已更新，正在应用变更...")
		var newConf config.DifyConfig
		if err := difyCfgGroup.Unmarshal(&newConf); err != nil {
			log.Error("解析新 Dify 配置失败", zap.Error(err))
			return
		}

		service.mu.Lock()
		oldCachePeriod := service.cfg.CachePeriod
		service.cfg = newConf
		service.mu.Unlock()

		if oldCachePeriod != newConf.CachePeriod {
			log.Info("Dify CachePeriod 变更，重新初始化缓存...")
			newDuration, err := time.ParseDuration(newConf.CachePeriod)
			if err == nil {
				newCacheCfg := bigcache.DefaultConfig(newDuration)
				newCache, err := bigcache.New(in.Ctx, newCacheCfg)
				if err == nil {
					service.mu.Lock()
					service.cache = newCache
					service.mu.Unlock()
					log.Info("Dify 缓存重新初始化成功")
				}
			}
		}
	})

	return service, nil
}

func (s *DifyService) SetAppService(appSvc *weixin.AppService) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.appService = appSvc
	s.log.Info("[SetAppService] 已设置 AppService，使用内部直接调用")
}

func (s *DifyService) HandleMessage(msg *weixin.AppRxMessage) error {
	s.mu.RLock()
	appSvc := s.appService
	s.mu.RUnlock()

	if appSvc == nil {
		return fmt.Errorf("AppService 未初始化")
	}
	s.handleWxRxMessage(msg)
	return nil
}

func (s *DifyService) Start() error {
	s.log.Info("[Start] 启动 Dify 服务（内部模块通信模式）", zap.String("StartTime", time.Now().Format("2006-01-02 15:04:05")))
	<-s.ctx.Done()
	return nil
}

// doDifyRequest 是一个通用的辅助函数，用于发送 Dify API 请求并处理响应
// 该函数封装了 HTTP 请求的创建、发送、认证、重试机制以及错误和成功响应的解析。
// method: HTTP 方法 (e.g., "POST", "GET")
// path: Dify API 的相对路径 (e.g., "/v1/chat-messages")
// body: 请求体 (io.Reader 接口)，可以是 nil，用于 POST/PUT 请求的数据
// contentType: Content-Type 头，例如 "application/json", "multipart/form-data"
// responseStruct: 用于解析成功响应的结构体指针，如果不需要解析响应体，可以传入 nil
// logPrefix: 日志前缀，用于区分不同的 API 调用，便于日志追踪 (e.g., "Chat API", "File Upload API")
func (s *DifyService) doDifyRequest(method, path string, body io.Reader, contentType, logPrefix string, responseStruct interface{}) error {
	s.mu.RLock()
	baseURL := s.cfg.BaseURL
	apiKey := s.cfg.APIKey
	httpClient := s.httpClient
	s.mu.RUnlock()

	fullURL := fmt.Sprintf("%s%s", baseURL, path) // 拼接完整的 Dify API 请求 URL
	s.log.Debug(fmt.Sprintf("[doDifyRequest] %s 请求 URL: %s", logPrefix, fullURL))

	req, err := http.NewRequest(method, fullURL, body) // 创建新的 HTTP 请求
	if err != nil {
		return fmt.Errorf("failed to create %s http request: %w", logPrefix, err) // 如果请求创建失败，返回错误
	}

	req.Header.Set("Content-Type", contentType)       // 设置请求的 Content-Type 头
	req.Header.Set("Authorization", "Bearer "+apiKey) // 设置 Authorization 头，携带 Dify API Key 进行认证

	var resp *http.Response // 用于存储 HTTP 响应
	// 循环重试机制，最多重试 maxRetries 次
	for i := 0; i < maxRetries; i++ {
		resp, err = httpClient.Do(req) // 使用 DifyService 的 HTTP 客户端发送请求
		if err == nil {                // 如果请求成功（没有网络错误），则跳出重试循环
			break
		}
		s.log.Debug(fmt.Sprintf("[doDifyRequest] %s 请求失败，正在重试 %d/%d 次: %v", logPrefix, i+1, maxRetries, err))
		if i < maxRetries-1 { // 如果不是最后一次重试，则等待一段时间再重试
			time.Sleep(time.Duration(i+1) * time.Second) // 每次重试等待时间递增
		}
	}
	if err != nil {
		return fmt.Errorf("%s 请求在 %d 次重试后仍然失败: %w", logPrefix, maxRetries, err) // 如果所有重试都失败，返回错误
	}
	defer resp.Body.Close() // 确保在函数返回前关闭响应体，释放资源

	respBody, err := io.ReadAll(resp.Body) // 读取完整的响应体内容
	if err != nil {
		return fmt.Errorf("failed to read %s 响应体: %w", logPrefix, err) // 如果读取响应体失败，返回错误
	}

	s.log.Debug(fmt.Sprintf("[doDifyRequest] %s 响应状态码: %d", logPrefix, resp.StatusCode)) // 记录响应状态码
	s.log.Debug(fmt.Sprintf("[doDifyRequest] %s 响应体: %s", logPrefix, string(respBody)))  // 记录完整的响应体内容

	// 检查 HTTP 状态码是否为 200 OK
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		var errorResponse model.DifyAPIErrorResponse
		// 尝试将错误响应体解析为 DifyAPIErrorResponse 结构体
		if err := json.Unmarshal(respBody, &errorResponse); err == nil {
			// 如果解析成功，返回 Dify 提供的具体错误信息
			return fmt.Errorf("%s 错误: 错误码: %s, 消息: %s", logPrefix, errorResponse.Code, errorResponse.Message)
		}
		// 如果解析失败，返回通用的错误状态码和原始响应体
		return fmt.Errorf("%s 返回错误状态码 %d: %s", logPrefix, resp.StatusCode, string(respBody))
	}

	// 如果提供了 responseStruct，则将成功响应体解析到该结构体
	if responseStruct != nil {
		if err := json.Unmarshal(respBody, responseStruct); err != nil {
			return fmt.Errorf("failed to parse %s 成功响应: %w", logPrefix, err) // 如果解析失败，返回错误
		}
	}

	s.log.Debug(fmt.Sprintf("[doDifyRequest] %s 调用成功。", logPrefix)) // 记录 API 调用成功日志
	return nil
}

// CallDifyChatAPI 调用 Dify 聊天型应用 API 发送消息并获取回复
// request: DifyChatRequest 结构体，包含查询文本、输入变量、用户标识和对话 ID
func (s *DifyService) CallDifyChatAPI(request model.DifyChatRequest) (model.DifyChatResponse, error) {
	s.mu.RLock()
	cfg := s.cfg
	cache := s.cache
	s.mu.RUnlock()

	s.log.Debug(fmt.Sprintf("[CallDifyChatAPI] 调用 Chat API，用户: '%s', 对话ID: '%s', 查询: '%s'", request.User, request.ConversationID, request.Query))
	// 检查 Dify Base URL 和 API Key 是否已配置
	if cfg.BaseURL == "" || cfg.APIKey == "" {
		return model.DifyChatResponse{}, fmt.Errorf("dify base url 或 api key 未配置")
	}

	// 确保 inputs 中包含 "role" 字段，如果不存在则使用默认角色
	if request.Inputs == nil {
		request.Inputs = make(map[string]interface{})
	}
	if _, ok := request.Inputs["role"]; !ok {
		request.Inputs["role"] = defaultRole
	}

	// 设置响应模式为阻塞，确保获取完整回复
	request.ResponseMode = responseModeBlocking

	jsonData, err := json.Marshal(request) // 将请求结构体编码为 JSON 字节
	if err != nil {
		return model.DifyChatResponse{}, fmt.Errorf("failed to marshal chat request body: %w", err) // 如果编码失败，返回错误
	}
	s.log.Debug("[CallDifyChatAPI] 请求体", zap.String("request", string(jsonData)))
	var response model.DifyChatResponse // 用于存储 Dify 聊天 API 的成功响应
	err = s.doDifyRequest(
		"POST",                    // HTTP 方法为 POST
		difyChatMessagesPath,      // 聊天消息 API 的相对路径
		bytes.NewBuffer(jsonData), // 请求体为 JSON 数据
		"application/json",        // Content-Type 为 application/json
		"Chat API",                // 日志前缀
		&response,                 // 响应解析目标
	)
	if err != nil {
		return model.DifyChatResponse{}, err // 如果 doDifyRequest 失败，返回错误
	}

	// 检查 Dify 响应中是否包含有效的答案
	if response.Answer == "" {
		return model.DifyChatResponse{}, fmt.Errorf("dify chat api 响应未包含有效答案")
	}

	if response.ConversationID != "" {
		cache.Set(request.User, []byte(response.ConversationID))
	}

	return response, nil // 返回成功响应
}

// CallDifyChatAPIWithContext 调用 Dify 聊天型应用 API（带超时控制）
func (s *DifyService) CallDifyChatAPIWithContext(ctx context.Context, request model.DifyChatRequest) (model.DifyChatResponse, error) {
	s.mu.RLock()
	cfg := s.cfg
	cache := s.cache
	s.mu.RUnlock()

	s.log.Debug(fmt.Sprintf("[CallDifyChatAPIWithContext] 调用 Chat API，用户: '%s', 对话ID: '%s'", request.User, request.ConversationID))
	if cfg.BaseURL == "" || cfg.APIKey == "" {
		return model.DifyChatResponse{}, fmt.Errorf("dify base url 或 api key 未配置")
	}

	if request.Inputs == nil {
		request.Inputs = make(map[string]interface{})
	}
	if _, ok := request.Inputs["role"]; !ok {
		request.Inputs["role"] = defaultRole
	}
	request.ResponseMode = responseModeBlocking

	jsonData, err := json.Marshal(request)
	if err != nil {
		return model.DifyChatResponse{}, fmt.Errorf("failed to marshal chat request body: %w", err)
	}

	fullURL := fmt.Sprintf("%s%s", cfg.BaseURL, difyChatMessagesPath)
	req, err := http.NewRequestWithContext(ctx, "POST", fullURL, bytes.NewBuffer(jsonData))
	if err != nil {
		return model.DifyChatResponse{}, fmt.Errorf("failed to create chat request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+cfg.APIKey)

	s.mu.RLock()
	httpClient := s.httpClient
	s.mu.RUnlock()

	resp, err := httpClient.Do(req)
	if err != nil {
		return model.DifyChatResponse{}, fmt.Errorf("chat api request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return model.DifyChatResponse{}, fmt.Errorf("failed to read chat response body: %w", err)
	}

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		var errorResponse model.DifyAPIErrorResponse
		if err := json.Unmarshal(respBody, &errorResponse); err == nil {
			return model.DifyChatResponse{}, fmt.Errorf("chat api error: %s - %s", errorResponse.Code, errorResponse.Message)
		}
		return model.DifyChatResponse{}, fmt.Errorf("chat api returned status %d: %s", resp.StatusCode, string(respBody))
	}

	var response model.DifyChatResponse
	if err := json.Unmarshal(respBody, &response); err != nil {
		return model.DifyChatResponse{}, fmt.Errorf("failed to parse chat response: %w", err)
	}

	if response.Answer == "" {
		return model.DifyChatResponse{}, fmt.Errorf("dify chat api 响应未包含有效答案")
	}

	if response.ConversationID != "" {
		cache.Set(request.User, []byte(response.ConversationID))
	}

	return response, nil
}

// CallDifyCompletionAPIWithContext 调用 Dify 补全型应用 API（带超时控制）
func (s *DifyService) CallDifyCompletionAPIWithContext(ctx context.Context, request model.DifyCompletionRequest) (model.DifyCompletionResponse, error) {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()

	s.log.Debug(fmt.Sprintf("[CallDifyCompletionAPIWithContext] 调用 Completion API，用户: '%s'", request.User))
	if cfg.BaseURL == "" || cfg.APIKey == "" {
		return model.DifyCompletionResponse{}, fmt.Errorf("dify base url 或 api key 未配置")
	}

	if request.Inputs == nil {
		request.Inputs = make(map[string]interface{})
	}
	if _, ok := request.Inputs["role"]; !ok {
		request.Inputs["role"] = defaultRole
	}
	request.ResponseMode = responseModeBlocking

	jsonData, err := json.Marshal(request)
	if err != nil {
		return model.DifyCompletionResponse{}, fmt.Errorf("failed to marshal completion request body: %w", err)
	}

	fullURL := fmt.Sprintf("%s%s", cfg.BaseURL, difyCompletionMessagesPath)
	req, err := http.NewRequestWithContext(ctx, "POST", fullURL, bytes.NewBuffer(jsonData))
	if err != nil {
		return model.DifyCompletionResponse{}, fmt.Errorf("failed to create completion request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+cfg.APIKey)

	s.mu.RLock()
	httpClient := s.httpClient
	s.mu.RUnlock()

	resp, err := httpClient.Do(req)
	if err != nil {
		return model.DifyCompletionResponse{}, fmt.Errorf("completion api request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return model.DifyCompletionResponse{}, fmt.Errorf("failed to read completion response body: %w", err)
	}

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		var errorResponse model.DifyAPIErrorResponse
		if err := json.Unmarshal(respBody, &errorResponse); err == nil {
			return model.DifyCompletionResponse{}, fmt.Errorf("completion api error: %s - %s", errorResponse.Code, errorResponse.Message)
		}
		return model.DifyCompletionResponse{}, fmt.Errorf("completion api returned status %d: %s", resp.StatusCode, string(respBody))
	}

	var response model.DifyCompletionResponse
	if err := json.Unmarshal(respBody, &response); err != nil {
		return model.DifyCompletionResponse{}, fmt.Errorf("failed to parse completion response: %w", err)
	}

	if response.Text == "" {
		return model.DifyCompletionResponse{}, fmt.Errorf("dify completion api 响应未包含有效文本")
	}

	return response, nil
}

// CallDifyWorkflowAPIWithContext 调用 Dify 工作流型应用 API（带超时控制）
func (s *DifyService) CallDifyWorkflowAPIWithContext(ctx context.Context, request model.DifyWorkflowRequest) (model.DifyWorkflowResponse, error) {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()

	s.log.Debug(fmt.Sprintf("[CallDifyWorkflowAPIWithContext] 调用 Workflow API，用户: '%s', 工作流ID: '%s'", request.User, request.WorkflowID))
	if cfg.BaseURL == "" || cfg.APIKey == "" {
		return model.DifyWorkflowResponse{}, fmt.Errorf("dify base url 或 api key 未配置")
	}

	if request.Inputs == nil {
		request.Inputs = make(map[string]interface{})
	}
	request.ResponseMode = responseModeBlocking

	jsonData, err := json.Marshal(request)
	if err != nil {
		return model.DifyWorkflowResponse{}, fmt.Errorf("failed to marshal workflow request body: %w", err)
	}

	fullURL := fmt.Sprintf("%s%s", cfg.BaseURL, difyWorkflowRunPath)
	req, err := http.NewRequestWithContext(ctx, "POST", fullURL, bytes.NewBuffer(jsonData))
	if err != nil {
		return model.DifyWorkflowResponse{}, fmt.Errorf("failed to create workflow request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+cfg.APIKey)

	s.mu.RLock()
	httpClient := s.httpClient
	s.mu.RUnlock()

	resp, err := httpClient.Do(req)
	if err != nil {
		return model.DifyWorkflowResponse{}, fmt.Errorf("workflow api request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return model.DifyWorkflowResponse{}, fmt.Errorf("failed to read workflow response body: %w", err)
	}

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		var errorResponse model.DifyAPIErrorResponse
		if err := json.Unmarshal(respBody, &errorResponse); err == nil {
			return model.DifyWorkflowResponse{}, fmt.Errorf("workflow api error: %s - %s", errorResponse.Code, errorResponse.Message)
		}
		return model.DifyWorkflowResponse{}, fmt.Errorf("workflow api returned status %d: %s", resp.StatusCode, string(respBody))
	}

	var response model.DifyWorkflowResponse
	if err := json.Unmarshal(respBody, &response); err != nil {
		return model.DifyWorkflowResponse{}, fmt.Errorf("failed to parse workflow response: %w", err)
	}

	if response.Data == nil {
		return model.DifyWorkflowResponse{}, fmt.Errorf("dify workflow api 响应未包含有效数据")
	}

	return response, nil
}

// DownloadFile 从指定的 URL 下载文件并保存到本地路径
// fileURL: 文件的远程 URL
// outputPath: 文件保存的本地路径
func (s *DifyService) DownloadFile(fileURL, outputPath string) (string, error) {
	s.mu.RLock()
	httpClient := s.httpClient
	s.mu.RUnlock()

	s.log.Info("[DownloadFile] 尝试下载文件", zap.String("file_url", fileURL), zap.String("output_path", outputPath))

	resp, err := httpClient.Get(fileURL) // 发送 GET 请求下载文件
	if err != nil {
		return "", fmt.Errorf("failed to download file from %s: %w", fileURL, err) // 如果下载失败，返回错误
	}
	defer resp.Body.Close() // 确保在函数返回前关闭响应体

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("failed to download file, received status code %d from %s", resp.StatusCode, fileURL) // 如果状态码不是 200 OK，返回错误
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
	out, err := os.Create(outputPath) // 创建本地文件用于写入下载内容
	if err != nil {
		return "", fmt.Errorf("failed to create local file %s: %w", outputPath, err) // 如果文件创建失败，返回错误
	}
	defer out.Close() // 确保在函数返回前关闭文件

	_, err = io.Copy(out, resp.Body) // 将下载内容从响应体复制到本地文件
	if err != nil {
		return "", fmt.Errorf("failed to write downloaded file to %s: %w", outputPath, err) // 如果写入文件失败，返回错误
	}

	s.log.Info("[DownloadFile] 文件成功下载", zap.String("FilePath", outputPath)) // 记录文件下载成功日志
	return outputPath, nil
}

// UploadFile 上传文件到 Dify
// filePath: 本地文件路径，待上传的文件在本地文件系统中的路径
// user: 用户唯一标识，用于 Dify 关联文件上传 and 用户
func (s *DifyService) UploadFile(filePath, user string) (map[string]interface{}, error) {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()

	s.log.Info("[UploadFile] 尝试上传文件到 Dify")
	// 检查 Dify Base URL and API Key 是否已配置
	if cfg.BaseURL == "" || cfg.APIKey == "" {
		return nil, fmt.Errorf("dify base url 或 api key 未配置")
	}

	file, err := os.Open(filePath) // 打开本地文件
	if err != nil {
		return nil, fmt.Errorf("failed to open file: %w", err) // 如果文件打开失败，返回错误
	}
	defer file.Close() // 确保在函数返回时关闭文件

	body := &bytes.Buffer{}             // 创建一个字节缓冲区用于构建 multipart 请求体
	writer := multipart.NewWriter(body) // 创建 multipart 写入器

	// 创建文件表单字段，将文件内容写入请求体
	part, err := writer.CreateFormFile("file", filepath.Base(filePath)) // "file" 是 Dify API 期望的文件字段名
	if err != nil {
		return nil, fmt.Errorf("failed to create form file: %w", err) // 如果创建表单文件失败，返回错误
	}
	_, err = io.Copy(part, file) // 将文件内容复制到表单字段中
	if err != nil {
		return nil, fmt.Errorf("failed to copy file content: %w", err) // 如果复制文件内容失败，返回错误
	}

	// 确保 user 字段被正确写入 multipart 表单
	if err := writer.WriteField("user", user); err != nil {
		return nil, fmt.Errorf("failed to write user field to form: %w", err) // 如果写入用户字段失败，返回错误
	}
	writer.Close() // 关闭 multipart 写入器，完成请求体的构建

	var response map[string]interface{} // 用于存储 Dify 文件上传 API 的成功响应
	err = s.doDifyRequest(
		"POST",                       // HTTP 方法为 POST
		difyFileUploadPath,           // 文件上传 API 的相对路径
		body,                         // 请求体为 multipart 数据
		writer.FormDataContentType(), // Content-Type 为 multipart/form-data
		"File Upload API",            // 日志前缀
		&response,                    // 响应解析目标
	)
	if err != nil {
		return nil, err // 如果 doDifyRequest 失败，返回错误
	}

	s.log.Info("[UploadFile] 文件上传成功。") // 记录文件上传成功日志
	return response, nil               // 返回成功响应
}

// CallDifyCompletionAPI 调用 Dify 补全型应用 API 发送消息并获取回复
// request: DifyCompletionRequest 结构体，包含提示词、输入变量、用户标识
func (s *DifyService) CallDifyCompletionAPI(request model.DifyCompletionRequest) (model.DifyCompletionResponse, error) {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()

	s.log.Debug(fmt.Sprintf("[CallDifyCompletionAPI] 调用 Completion API，用户: '%s', 提示词: '%s'", request.User, request.Prompt))
	// 检查 Dify Base URL and API Key 是否已配置
	if cfg.BaseURL == "" || cfg.APIKey == "" {
		return model.DifyCompletionResponse{}, fmt.Errorf("dify base url 或 api key 未配置")
	}

	// 确保 inputs 中包含 "role" 字段，如果不存在则使用默认角色
	if request.Inputs == nil {
		request.Inputs = make(map[string]interface{})
	}
	if _, ok := request.Inputs["role"]; !ok {
		request.Inputs["role"] = defaultRole
	}

	// 设置响应模式为阻塞，确保获取完整回复
	request.ResponseMode = responseModeBlocking

	jsonData, err := json.Marshal(request) // 将请求结构体编码为 JSON 字节
	if err != nil {
		return model.DifyCompletionResponse{}, fmt.Errorf("failed to marshal completion request body: %w", err) // 如果编码失败，返回错误
	}

	var response model.DifyCompletionResponse // 用于存储 Dify 补全 API 的成功响应
	err = s.doDifyRequest(
		"POST",                     // HTTP 方法为 POST
		difyCompletionMessagesPath, // 补全消息 API 的相对路径
		bytes.NewBuffer(jsonData),  // 请求体为 JSON 数据
		"application/json",         // Content-Type 为 application/json
		"Completion API",           // 日志前缀
		&response,                  // 响应解析目标
	)
	if err != nil {
		return model.DifyCompletionResponse{}, err // 如果 doDifyRequest 失败，返回错误
	}

	// 检查 Dify 响应中是否包含有效的文本
	if response.Text == "" {
		return model.DifyCompletionResponse{}, fmt.Errorf("dify completion api 响应未包含有效文本")
	}

	return response, nil // 返回成功响应
}

// CallDifyWorkflowAPI 调用 Dify 工作流型应用 API 运行工作流并获取结果
// request: DifyWorkflowRequest 结构体，包含输入变量、用户标识 and 工作流 ID
func (s *DifyService) CallDifyWorkflowAPI(request model.DifyWorkflowRequest) (model.DifyWorkflowResponse, error) {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()

	s.log.Debug(fmt.Sprintf("[CallDifyWorkflowAPI] 调用 Workflow API，用户: '%s', 工作流ID: '%s'", request.User, request.WorkflowID))
	// 检查 Dify Base URL and API Key 是否已配置
	if cfg.BaseURL == "" || cfg.APIKey == "" {
		return model.DifyWorkflowResponse{}, fmt.Errorf("dify base url 或 api key 未配置")
	}

	// 确保 inputs 不为空，工作流通常依赖 inputs 传递数据
	if request.Inputs == nil {
		request.Inputs = make(map[string]interface{})
	}

	// 设置响应模式为阻塞，确保获取完整结果
	request.ResponseMode = responseModeBlocking

	jsonData, err := json.Marshal(request) // 将请求结构体编码为 JSON 字节
	if err != nil {
		return model.DifyWorkflowResponse{}, fmt.Errorf("failed to marshal workflow request body: %w", err) // 如果编码失败，返回错误
	}

	var response model.DifyWorkflowResponse // 用于存储 Dify 工作流 API 的成功响应
	err = s.doDifyRequest(
		"POST",                    // HTTP 方法为 POST
		difyWorkflowRunPath,       // 工作流运行 API 的相对路径
		bytes.NewBuffer(jsonData), // 请求体为 JSON 数据
		"application/json",        // Content-Type 为 application/json
		"Workflow API",            // 日志前缀
		&response,                 // 响应解析目标
	)
	if err != nil {
		return model.DifyWorkflowResponse{}, err // 如果 doDifyRequest 失败，返回错误
	}

	// 检查 Dify 响应中是否包含有效数据
	if response.Data == nil {
		return model.DifyWorkflowResponse{}, fmt.Errorf("dify workflow api 响应未包含有效数据")
	}

	return response, nil // 返回成功响应
}

func (s *DifyService) handleWxRxMessage(msg *weixin.AppRxMessage) {
	s.log.Info("[HandleWxRxMessage] 开始处理接收到的 企业微信 App 消息", zap.String("from", msg.FromUserID))

	s.mu.RLock()
	cache := s.cache
	botType := s.cfg.BotType
	defaultPrompt := s.cfg.DefaultPrompt
	workflowID := s.cfg.WorkflowID
	s.mu.RUnlock()

	msgKey := fmt.Sprintf("msg:%d", msg.MsgID)
	if _, err := cache.Get(msgKey); err == nil {
		s.log.Info("[HandleWxRxMessage] 消息已处理过，跳过", zap.String("msgKey", msgKey), zap.Int64("msgID", msg.MsgID))
		return
	}
	cache.Set(msgKey, []byte("processed"))

	var (
		user           = msg.FromUserID
		filePath       string
		conversationID string
		file           map[string]interface{}
	)

	//用户相关信息处理，如 对话ID 确定等
	txUser := make([]string, 0)
	txUser = append(txUser, msg.FromUserID)
	recipient := &workwx.Recipient{
		UserIDs:  txUser,
		PartyIDs: nil,
		TagIDs:   nil,
		ChatID:   "",
		OpenKfID: "",
		Code:     "",
	}
	cid, _ := s.cache.Get(user)
	conversationID = string(cid)

	// 1. 消息预处理
	processedMessage, handled, err := s.preprocessMessage(msg)
	if err != nil {
		s.log.Error("[HandleWxRxMessage] 预处理 App消息 错误", zap.String("error", err.Error()))
		return
	}
	if handled {
		s.log.Info("[HandleWxRxMessage] 消息已在预处理阶段处理，直接返回。")
		// 如果预处理函数已经发送了消息或处理了逻辑，则直接返回
		// 这里的 processedMessage 可能是预处理后的回复，需要发送
		if processedMessage != "" {
			content := make(map[string]string)
			content["content"] = processedMessage
			txMsg := &weixin.AppTxMessage{
				Recipient: recipient,
				MsgType:   "text",
				Content:   content,
			}
			s.sendTxMessage(txMsg)
		}
		return
	}
	prompt := processedMessage // 使用预处理后的消息

	// 如果消息为空且配置了默认提示词，则使用默认提示词
	if prompt == "" && defaultPrompt != "" {
		prompt = defaultPrompt
		s.log.Info("[HandleWxRxMessage] 消息为空，使用默认提示词", zap.String("prompt", prompt))
	}

	// 如果消息仍然为空（即没有传入消息也没有配置默认提示词）且没有文件路径，则返回错误
	if prompt == "" {
		if msg.MsgType == "image" || msg.MsgType == "video" || msg.MsgType == "file" || msg.MsgType == "voice" {
			if _, ok := msg.Content["MediaID"]; !ok {
				s.log.Error("[HandleWxRxMessage] 提示词为空，并且请求的信息类型包含附件但未提供附件信息")
				return
			}

		}
	}

	// 发送确认消息给用户
	s.sendAckMessage(recipient, "我已经收到了您发来的消息，正抓紧时间处理，等有结果了再报告您！")

	//如果存在文件信息，则下载
	if msg.MsgType == "image" {
		srcpath, ok := msg.Content["PicURL"]
		if ok && srcpath != "" {
			tempDir := os.TempDir()
			dstfile, uuidErr := uuid.NewUUID()
			if uuidErr != nil {
				s.log.Error("[HandleWxRxMessage] 生成UUID失败", zap.Error(uuidErr))
			} else {
				filePath = filepath.Join(tempDir, dstfile.String())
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
			if ok && mediaID != "" && s.appService != nil {
				reader, err := s.appService.GetTempMedia(mediaID)
				if err != nil {
					s.log.Error("[HandleWxRxMessage] 获取图片媒体内容失败", zap.Error(err))
				} else {
					defer reader.Close()
					tempDir := os.TempDir()
					dstfile, uuidErr := uuid.NewUUID()
					if uuidErr != nil {
						s.log.Error("[HandleWxRxMessage] 生成UUID失败", zap.Error(uuidErr))
					} else {
						filePath = filepath.Join(tempDir, dstfile.String()+".jpg")
						out, err := os.Create(filePath)
						if err != nil {
							s.log.Error("[HandleWxRxMessage] 创建图片临时文件失败", zap.Error(err))
						} else {
							_, err = io.Copy(out, reader)
							out.Close() // 立即关闭，不使用defer
							if err != nil {
								s.log.Error("[HandleWxRxMessage] 保存图片文件失败", zap.Error(err))
								os.Remove(filePath)
								filePath = ""
							}
						}
					}
				}
			}
		}
	} else if msg.MsgType == "file" || msg.MsgType == "video" || msg.MsgType == "voice" {
		// 处理其他文件下载 (通过 MediaID)
		mediaID, ok := msg.Content["MediaID"]
		if ok && mediaID != "" && s.appService != nil {
			reader, err := s.appService.GetTempMedia(mediaID)
			if err == nil {
				defer reader.Close()
				tempDir := os.TempDir()
				dstfile, _ := uuid.NewUUID()
				fileName := msg.Content["FileName"]
				if fileName == "" {
					fileName = dstfile.String()
				}
				filePath = filepath.Join(tempDir, fileName)
				out, err := os.Create(filePath)
				if err == nil {
					defer out.Close()
					_, err = io.Copy(out, reader)
					if err != nil {
						s.log.Error("[HandleWxRxMessage] 保存媒体文件失败", zap.Error(err))
						os.Remove(filePath)
						filePath = ""
					}
				} else {
					s.log.Error("[HandleWxRxMessage] 创建临时文件失败", zap.Error(err))
				}
			} else {
				s.log.Error("[HandleWxRxMessage] 获取媒体内容失败", zap.Error(err))
			}
		}
	}

	// 如果下载了文件，则在处理完后删除
	if filePath != "" {
		defer os.Remove(filePath)
	}

	// 根据配置的 BotType 调用不同的 Dify API
	var difyResponse string // 用于存储 Dify API 的回复内容
	var difyErr error       // 用于捕获 API 调用过程中可能发生的错误

	promptLog := prompt
	if len(promptLog) > 50 {
		promptLog = promptLog[:50] + "..."
	}
	s.log.Info("[HandleWxRxMessage] 调用 Dify API", zap.String("Bot类型", botType), zap.String("prompt", promptLog))

	// 创建带超时的 context
	s.mu.RLock()
	timeout := s.httpClient.Timeout
	s.mu.RUnlock()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	switch botType {
	case "chat": // 如果 Bot 类型是 "chat" (聊天型应用)
		var files []map[string]interface{} // 用于存储上传到 Dify 的文件信息
		if filePath != "" {                // 如果存在文件路径，则先上传文件
			s.log.Debug("[HandleWxRxMessage] 开始上传文件到 Dify...", zap.String("filepath", filePath))
			uploadResp, uploadErr := s.UploadFile(filePath, user) // 调用 DifyService 上传文件
			if uploadErr != nil {
				difyErr = fmt.Errorf("上传文件到 Dify 发生错误: %w", uploadErr) // 文件上传失败则返回错误
				break                                                  // 跳出 switch
			}
			// 检查上传响应中是否包含文件 ID
			if fileID, ok := uploadResp["id"].(string); ok {
				fileType := utils.GetFileTypeFromPath(filePath) // 根据文件路径获取文件类型
				file = map[string]interface{}{                  // 构建文件信息结构
					"type":            fileType,     // 文件类型 (e.g., "image", "audio")
					"transfer_method": "local_file", // 传输方法
					"upload_file_id":  fileID,       // 上传后 Dify 返回的文件 ID
				}
				files = append(files, file)
				s.log.Info("[HandleWxRxMessage] 文件上传成功", zap.String("fileID", fileID), zap.String("fileType", fileType))
			} else {
				s.log.Info("[HandleWxRxMessage] 文件上传成功但未获取到文件ID") // 如果没有获取到文件 ID，记录警告
			}
		}

		// 构建 Dify 聊天请求体
		req := model.DifyChatRequest{
			DifyBaseRequest: model.DifyBaseRequest{
				Inputs:       map[string]interface{}{}, // 根据 Dify 应用的配置填充 inputs
				User:         user,                     // 用户标识
				ResponseMode: responseModeBlocking,     // 响应模式为阻塞
				Files:        files,                    // 包含上传的文件列表
			},
			Query:          prompt,         // 用户查询文本
			ConversationID: conversationID, // 对话 ID
		}
		req.Inputs["file"] = file

		resp, e := s.CallDifyChatAPIWithContext(ctx, req) // 调用 Dify 聊天 API（带超时）
		if e != nil {
			difyErr = fmt.Errorf("调用 Dify Chat API 失败: %w", e) // 如果调用失败，设置错误
		} else {
			difyResponse = resp.Answer // 获取 Dify 的回答
			s.log.Debug("[HandleWxRxMessage] Dify Chat API 响应成功", zap.String("difyResponse", difyResponse))
		}
	case "completion": // 如果 Bot 类型是 "completion" (补全型应用)
		// 构建 Dify 补全请求体
		req := model.DifyCompletionRequest{
			DifyBaseRequest: model.DifyBaseRequest{
				Inputs:       map[string]interface{}{}, // 根据 Dify 应用的配置填充 inputs
				User:         user,                     // 用户标识
				ResponseMode: responseModeBlocking,     // 响应模式为阻塞
			},
			Prompt: prompt, // 补全提示词
		}
		resp, e := s.CallDifyCompletionAPIWithContext(ctx, req) // 调用 Dify 补全 API（带超时）
		if e != nil {
			difyErr = fmt.Errorf("调用 Dify Completion Api 失败: %w", e) // 如果调用失败，设置错误
		} else {
			difyResponse = resp.Text // 获取 Dify 的补全文本
			s.log.Info("[HandleWxRxMessage] Dify Completion API 响应成功", zap.String("difyResponse", difyResponse))
		}
	case "workflow": // 如果 Bot 类型是 "workflow" (工作流型应用)
		// 构建 Dify 工作流请求体
		req := model.DifyWorkflowRequest{
			DifyBaseRequest: model.DifyBaseRequest{
				Inputs:       map[string]interface{}{"query": prompt}, // 工作流通常通过 inputs 字段传递数据
				User:         user,                                    // 用户标识
				ResponseMode: responseModeBlocking,                    // 响应模式为阻塞
			},
			WorkflowID: workflowID, // 工作流 ID，从配置中获取
		}
		resp, e := s.CallDifyWorkflowAPIWithContext(ctx, req) // 调用 Dify 工作流 API（带超时）
		if e != nil {
			difyErr = fmt.Errorf("dify workflow api call failed: %w", e) // 如果调用失败，设置错误
		} else {
			// 工作流的响应可能是一个复杂的数据结构，这里将其序列化为 JSON 字符串
			jsonBytes, marshalErr := json.MarshalIndent(resp.Data, "", "  ") // 格式化输出 JSON
			if marshalErr != nil {
				s.log.Error("[HandleWxRxMessage] 序列化 Dify Workflow 响应失败", zap.String("error", marshalErr.Error()))
				difyResponse = fmt.Sprintf("Error: failed to marshal workflow response: %v", marshalErr)
			} else {
				difyResponse = string(jsonBytes) // 将 JSON 字节转换为字符串
			}
			s.log.Info("[HandleWxRxMessage] Dify Workflow API 响应成功", zap.Int("data_length", len(difyResponse)))
		}
	default: // 如果 Bot 类型不支持
		difyErr = fmt.Errorf("unsupported dify bot type: %s", botType) // 返回不支持的 Bot 类型错误
	}

	// 如果 Dify API 调用过程中发生错误，则返回该错误
	if difyErr != nil {
		s.log.Error("[HandleWxRxMessage] 调用 Dify API错误", zap.String("error", difyErr.Error()))
		// 检查是否是超时错误
		if ctx.Err() == context.DeadlineExceeded {
			s.log.Warn("[HandleWxRxMessage] Dify API 调用超时", zap.Duration("timeout", timeout))
			s.sendTimeoutMessage(recipient, timeout)
		}
		return
	}

	// 2. Dify 响应后处理并发送到企业微信
	err = s.postprocessDifyResponse(recipient, difyResponse)
	if err != nil {
		s.log.Error("[HandleWxRxMessage] 发送 Dify 响应错误", zap.String("error", err.Error()))
		return
	}

	s.log.Debug("[HandleWxRxMessage] 消息成功发送到企业微信。")
	return
}

// sendAckMessage 发送确认消息给用户
func (s *DifyService) sendAckMessage(recipient *workwx.Recipient, content string) {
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
func (s *DifyService) sendTimeoutMessage(recipient *workwx.Recipient, timeout time.Duration) {
	timeoutMsg := fmt.Sprintf("后端执行任务超时了（超过 %v），请稍后重试或联系管理员。", timeout)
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

// preprocessMessage 对用户消息进行预处理，例如识别特定命令
// message: 原始用户消息
// 返回值：处理后的消息，是否已处理（如果为 true，则不再调用 Dify），错误
func (s *DifyService) preprocessMessage(msg *weixin.AppRxMessage) (string, bool, error) {
	if msg.MsgType == "text" {
		return msg.Content["content"], false, nil
	}
	if msg.MsgType == "image" {
		return "识别图片信息", false, nil
	}
	if msg.MsgType == "file" {
		return "分析文件: " + msg.Content["FileName"], false, nil
	}

	// 其他预处理逻辑...

	return "", false, nil // 默认情况下，不处理消息，继续调用 Dify
}

// postprocessDifyResponse 对 Dify 的响应进行后处理，根据内容发送不同类型的企业微信消息
// difyResponse: Dify API 的原始响应字符串
func (s *DifyService) postprocessDifyResponse(recipient *workwx.Recipient, difyResponse string) error {
	s.log.Debug("[postprocessDifyResponse] 开始后处理 Dify 响应")

	s.mu.RLock()
	botType := s.cfg.BotType
	s.mu.RUnlock()

	c := make(map[string]string)
	txMsg := weixin.AppTxMessage{
		Recipient: recipient,
		MsgType:   "text",
		Content:   nil,
	}
	// 尝试将 Dify 响应解析为 JSON，以便检查是否有结构化数据（如图片URL、文件URL）
	var jsonResponse map[string]interface{}
	if err := json.Unmarshal([]byte(difyResponse), &jsonResponse); err == nil {
		// 检查是否有图片 URL
		if imageUrl, ok := jsonResponse["image_url"].(string); ok && imageUrl != "" {
			s.log.Debug("[postprocessDifyResponse] Dify 响应包含图片 URL", zap.String("imageUrl", imageUrl))
			txMsg.MsgType = "image"
			// 发送图片消息到企业微信
			c["image_url"] = imageUrl
			txMsg.Content = c
			return s.sendTxMessage(&txMsg)
		}
		// 检查是否有文件 URL
		if fileUrl, ok := jsonResponse["file_url"].(string); ok && fileUrl != "" {
			s.log.Debug("[postprocessDifyResponse] Dify 响应包含文件 URL", zap.String("fileUrl", fileUrl))
			// 发送文件消息到企业微信
			txMsg.MsgType = "file"
			// 发送图片消息到企业微信
			c["file_url"] = fileUrl
			txMsg.Content = c
			return s.sendTxMessage(&txMsg)
		}
		// 检查是否有 Markdown 内容
		if markdownContent, ok := jsonResponse["markdown"].(string); ok && markdownContent != "" {
			s.log.Debug("[postprocessDifyResponse] Dify 响应包含 Markdown 内容")
			txMsg.MsgType = "markdown"
			// 发送图片消息到企业微信
			c["content"] = markdownContent
			txMsg.Content = c
			return s.sendTxMessage(&txMsg)
		}
		// 如果是工作流响应，并且是 JSON 格式，可以考虑发送为 Markdown 或文本
		if _, ok := jsonResponse["data"]; ok && botType == "workflow" {
			s.log.Debug("[postprocessDifyResponse] Dify Workflow 响应为 JSON 格式，将作为文本发送。")
			// 已经处理过截断，直接发送
			c["content"] = difyResponse
			txMsg.Content = c
			return s.sendTxMessage(&txMsg)
		}
	}

	// 如果不是结构化响应，或者没有识别到特定类型，则作为普通文本消息发送
	s.log.Debug("[postprocessDifyResponse] Dify 响应为纯文本或无法解析，将作为文本发送。")

	// 企业微信机器人文本消息最大长度为 2048 字节
	const maxWeComMessageLength = 2048
	if len(difyResponse) > maxWeComMessageLength {
		s.log.Debug(fmt.Sprintf("[postprocessDifyResponse] Dify 回复长度 (%d 字节) 超过企业微信消息限制 (%d 字节)，将进行截断。", len(difyResponse), maxWeComMessageLength))
		// 截断消息并添加提示信息
		limit := maxWeComMessageLength - 100 // 预留空间给提示语
		truncated := difyResponse
		if len(truncated) > limit {
			// 找到最后一个合法的 UTF-8 字符边界
			i := limit
			for i > 0 && (truncated[i]&0xc0 == 0x80) {
				i--
			}
			difyResponse = truncated[:i] + "\n... (消息已截断)"
		}
	}
	c["content"] = difyResponse
	txMsg.MsgType = "markdown"
	txMsg.Content = c
	return s.sendTxMessage(&txMsg)
}

func (s *DifyService) sendTxMessage(msg *weixin.AppTxMessage) error {
	if s.appService != nil {
		return s.appService.SendMessage(msg)
	}
	return fmt.Errorf("无法发送消息：AppService 未初始化")
}

func (s *DifyService) HandleFuiouNotify(pushData interface{}) error {
	s.log.Info("[HandleFuiouNotify] 开始处理富友支付通知")

	dataBytes, err := json.Marshal(pushData)
	if err != nil {
		s.log.Error("[HandleFuiouNotify] 序列化支付通知失败", zap.Error(err))
		return err
	}

	prompt := fmt.Sprintf("收到一笔富友支付通知，详情如下：%s。请简洁总结这条支付信息，包括：交易金额、支付方式、交易状态、订单号。", string(dataBytes))

	s.mu.RLock()
	botType := s.cfg.BotType
	workflowID := s.cfg.WorkflowID
	s.mu.RUnlock()

	var difyResponse string
	switch botType {
	case "workflow":
		req := model.DifyWorkflowRequest{
			DifyBaseRequest: model.DifyBaseRequest{
				Inputs:       map[string]interface{}{"query": prompt},
				User:         "fuiou",
				ResponseMode: responseModeBlocking,
			},
			WorkflowID: workflowID,
		}
		resp, e := s.CallDifyWorkflowAPI(req)
		if e != nil {
			s.log.Error("[HandleFuiouNotify] 调用 Dify Workflow API 失败", zap.Error(e))
			return e
		}
		jsonBytes, _ := json.MarshalIndent(resp.Data, "", "  ")
		difyResponse = string(jsonBytes)
	default:
		req := model.DifyCompletionRequest{
			DifyBaseRequest: model.DifyBaseRequest{
				Inputs:       map[string]interface{}{},
				User:         "fuiou",
				ResponseMode: responseModeBlocking,
			},
			Prompt: prompt,
		}
		resp, e := s.CallDifyCompletionAPI(req)
		if e != nil {
			s.log.Error("[HandleFuiouNotify] 调用 Dify Completion API 失败", zap.Error(e))
			return e
		}
		difyResponse = resp.Text
	}

	s.log.Info("[HandleFuiouNotify] Dify 处理结果", zap.String("content", difyResponse))

	s.mu.RLock()
	notifyUsers := s.cfg.NotifyUsers
	s.mu.RUnlock()

	if notifyUsers != "" {
		txUser := strings.Split(notifyUsers, ",")
		recipient := &workwx.Recipient{
			UserIDs: txUser,
		}
		c := make(map[string]string)
		c["content"] = difyResponse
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
