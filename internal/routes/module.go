package routes

import (
	"github.com/risy007/yh-msg-gateway/internal/feishu"
	"github.com/risy007/yh-msg-gateway/internal/qqbot"
	"go.uber.org/fx"
)

var Module = fx.Options(
	fx.Provide(NewPushNotifyRoute),
	fx.Provide(NewWeixinAppCallbackRoute),
	fx.Provide(NewRoutes),
)

// Routes contains multiple routes
type Routes []Route

// Route interface
type Route interface {
	Setup()
}

// NewRoutes sets up routes
func NewRoutes(
	fuiouRoute *PushNotifyRoute,
	wxAppRoute *WeixinAppCallbackRoute,
	qqbotRoute *qqbot.QQBotRoute,
	feishuRoute *feishu.FeishuRoute,
) Routes {
	return Routes{
		fuiouRoute,
		wxAppRoute,
		qqbotRoute,
		feishuRoute,
	}
}

// Setup all the route
func (a Routes) Setup() {
	for _, route := range a {
		route.Setup()
	}
}
