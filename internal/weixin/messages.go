package weixin

import (
	"github.com/xen0n/go-workwx/v2"
)

type (
	WecomTextMessage struct {
		MsgType string        `json:"msgtype"`
		Text    WecomTextBody `json:"text"`
	}
	WecomTextBody struct {
		Content  string           `json:"content"`
		Mentions *workwx.Mentions `json:"mentions"`
	}

	WecomMarkdownMessage struct {
		MsgType  string            `json:"msgtype"`
		MarkDown WecomMarkdownBody `json:"markdown"`
	}

	WecomMarkdownBody struct {
		Content string `json:"content"`
	}
)
