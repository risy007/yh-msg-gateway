package middlewares

import (
	"github.com/labstack/echo/v4/middleware"
	"github.com/risy007/yh-msg-gateway/internal/httphandler"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

// CorsMiddleware middleware for cors
type (
	corsMiddlewareInParams struct {
		fx.In
		Logger  *zap.Logger
		Handler *httphandler.HttpHandler
	}
	CorsMiddleware struct {
		handler *httphandler.HttpHandler
		log     *zap.Logger
	}
)

// NewCorsMiddleware creates new cors middleware
func NewCorsMiddleware(in corsMiddlewareInParams) *CorsMiddleware {
	log := in.Logger.With(zap.Namespace("api.system.CorsMiddleware"))
	return &CorsMiddleware{
		handler: in.Handler,
		log:     log,
	}
}

func (a *CorsMiddleware) Setup() {
	a.log.Info("Setting up cors middleware")

	a.handler.Engine.Use(middleware.CORSWithConfig(middleware.CORSConfig{
		AllowOrigins:     []string{"*"},
		AllowCredentials: true,
		AllowHeaders:     []string{"*"},
		AllowMethods:     []string{"*"},
	}))
}
