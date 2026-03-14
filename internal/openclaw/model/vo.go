package openclaw

type (
	OpenClawChatRequest struct {
		Model       string                   `json:"model"`
		Messages    []ChatMessage            `json:"messages"`
		Temperature float64                  `json:"temperature,omitempty"`
		MaxTokens   int                      `json:"max_tokens,omitempty"`
		Stream      bool                     `json:"stream,omitempty"`
		User        string                   `json:"user,omitempty"`
		Files       []map[string]interface{} `json:"files,omitempty"`
	}

	ChatMessage struct {
		Role    string      `json:"role"`
		Content interface{} `json:"content"` // string 或 []ContentBlock
	}

	ContentBlock struct {
		Type     string    `json:"type"` // "text", "image_url", "file_url", "file"
		Text     string    `json:"text,omitempty"`
		ImageURL *ImageURL `json:"image_url,omitempty"`
		FileURL  *FileURL  `json:"file_url,omitempty"`
		File     *FileData `json:"file,omitempty"`
	}

	ImageURL struct {
		URL    string `json:"url"`              // data:image/jpeg;base64,... 或 http(s)://...
		Detail string `json:"detail,omitempty"` // "auto", "low", "high"
	}

	FileURL struct {
		URL string `json:"url"` // https://... 或 data:application/pdf;base64,...
	}

	FileData struct {
		Filename string `json:"filename"`
		FileData string `json:"file_data"` // data:application/pdf;base64,...
	}

	OpenClawChatResponse struct {
		ID      string   `json:"id"`
		Object  string   `json:"object"`
		Created int64    `json:"created"`
		Model   string   `json:"model"`
		Choices []Choice `json:"choices"`
	}

	Choice struct {
		Index        int         `json:"index"`
		Message      ChatMessage `json:"message"`
		FinishReason string      `json:"finish_reason"`
	}

	OpenClawErrorResponse struct {
		Error ErrorDetail `json:"error"`
	}

	ErrorDetail struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    string `json:"code"`
	}

	// OpenClawStreamResponse 流式响应结构
	OpenClawStreamResponse struct {
		ID      string         `json:"id"`
		Object  string         `json:"object"`
		Created int64          `json:"created"`
		Model   string         `json:"model"`
		Choices []StreamChoice `json:"choices"`
	}

	StreamChoice struct {
		Index        int         `json:"index"`
		Delta        StreamDelta `json:"delta"`
		FinishReason string      `json:"finish_reason"`
	}

	StreamDelta struct {
		Role    string `json:"role,omitempty"`
		Content string `json:"content,omitempty"`
	}
)
