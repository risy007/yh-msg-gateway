package dify

type (
	// DifyAPIErrorResponse 定义 Dify API 错误响应的结构
	// 当 Dify API 返回非 200 状态码时，通常会返回此格式的错误信息。
	DifyAPIErrorResponse struct {
		Code    string `json:"code"`    // 错误码，Dify 内部定义的错误代码
		Message string `json:"message"` // 错误消息，描述具体的错误内容
		Status  int    `json:"status"`  // HTTP 状态码，例如 400, 401, 500 等
	}
	// DifyBaseRequest 定义 Dify API 请求的通用字段
	// 这是一个嵌入结构体，包含了所有 Dify API 请求共有的字段。
	DifyBaseRequest struct {
		Inputs       map[string]interface{}   `json:"inputs"`          // 输入变量，用于传递给 Dify 应用的自定义参数
		User         string                   `json:"user"`            // 用户唯一标识，用于 Dify 区分不同用户和管理对话上下文
		ResponseMode string                   `json:"response_mode"`   // 响应模式，可以是 "blocking" (阻塞) 或 "streaming" (流式)
		Files        []map[string]interface{} `json:"files,omitempty"` // 文件列表，支持多种文件类型，`omitempty` 表示如果为空则不序列化到 JSON
	}

	// DifyChatRequest 定义 Dify 聊天型应用请求体
	// 嵌入 DifyBaseRequest，并添加聊天应用特有的字段。
	DifyChatRequest struct {
		DifyBaseRequest
		Query          string `json:"query"`           // 用户查询文本，即用户发送给聊天机器人的消息
		ConversationID string `json:"conversation_id"` // 对话 ID，用于维持用户与 Dify 聊天机器人之间的对话上下文
	}

	// DifyCompletionRequest 定义 Dify 补全型应用请求体
	// 嵌入 DifyBaseRequest，并添加补全应用特有的字段。
	DifyCompletionRequest struct {
		DifyBaseRequest
		Prompt string `json:"prompt"` // 补全提示词，即发送给补全模型的文本
	}

	// DifyWorkflowRequest 定义 Dify 工作流型应用请求体
	// 嵌入 DifyBaseRequest，并添加工作流应用特有的字段。
	DifyWorkflowRequest struct {
		DifyBaseRequest
		// Workflow 应用可能没有 Query 或 Prompt 字段，主要依赖 Inputs 字段传递数据。
		WorkflowID string `json:"workflow_id"` // 工作流 ID，指定要运行的 Dify 工作流
	}

	// DifyChatResponse 定义 Dify 聊天型应用成功响应的结构
	DifyChatResponse struct {
		Answer         string `json:"answer"` // AI 回复的答案文本
		ConversationID string `json:"conversation_id"`
		// ... 其他聊天特有字段，根据 Dify 实际响应补充，例如 `conversation_id`, `message_id` 等
	}

	// DifyCompletionResponse 定义 Dify 补全型应用成功响应的结构
	DifyCompletionResponse struct {
		Text string `json:"text"` // AI 回复的补全文本
		// ... 其他补全特有字段，根据 Dify 实际响应补充
	}

	// DifyWorkflowResponse 定义 Dify 工作流型应用成功响应的结构
	DifyWorkflowResponse struct {
		Data map[string]interface{} `json:"data"` // 工作流执行结果数据，通常是一个 JSON 对象
		// ... 其他工作流特有字段，根据 Dify 实际响应补充
	}
)
