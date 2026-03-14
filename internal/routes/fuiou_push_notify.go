package routes

import (
	"github.com/risy007/yh-msg-gateway/internal/fuiou"
	"github.com/risy007/yh-msg-gateway/internal/httphandler"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

type (
	inParams struct {
		fx.In
		Logger  *zap.Logger
		Handler *httphandler.HttpHandler
		Service *fuiou.PushNotifyService
	}
	PushNotifyRoute struct {
		log     *zap.SugaredLogger
		handler *httphandler.HttpHandler
		service *fuiou.PushNotifyService
	}
)

func NewPushNotifyRoute(in inParams) *PushNotifyRoute {
	log := in.Logger.With(zap.Namespace("[PushNotifyRoute]")).Sugar()
	route := PushNotifyRoute{
		log:     log,
		handler: in.Handler,
		service: in.Service,
	}

	return &route
}

// Setup public routes
func (s PushNotifyRoute) Setup() {
	s.log.Info("注册 Fuiou Http 路由")
	api := s.handler.RouterV1.Group("/fuioy")
	{
		api.POST("/push/notify", s.service.HandlePushNotify)
	}
}
