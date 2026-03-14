package middlewares

import (
	"fmt"
	"github.com/labstack/echo/v4"
	"github.com/risy007/yh-msg-gateway/internal/httphandler"
	"go.uber.org/fx"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// ZapMiddleware middleware for logger
type (
	zapMiddlewareInParams struct {
		fx.In
		Logger  *zap.Logger
		Handler *httphandler.HttpHandler
	}
	ZapMiddleware struct {
		handler *httphandler.HttpHandler
		log     *zap.Logger
	}
)

// NewZapMiddleware creates new zap middleware
func NewZapMiddleware(in zapMiddlewareInParams) *ZapMiddleware {
	log := in.Logger.With(zap.Namespace("[echo.ZapMiddleware]"))
	return &ZapMiddleware{
		handler: in.Handler,
		log:     log,
	}
}

func (a *ZapMiddleware) core() echo.MiddlewareFunc {

	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(ctx echo.Context) error {
			start := time.Now()

			if err := next(ctx); err != nil {

				ctx.Error(err)
			}

			request := ctx.Request()
			response := ctx.Response()

			fields := []zapcore.Field{
				zap.String("remote_ip", ctx.RealIP()),
				zap.String("time", time.Since(start).String()),
				zap.String("host", request.Host),
				zap.String("request", fmt.Sprintf("%s %s", request.Method, request.RequestURI)),
				zap.Int("status", response.Status),
				zap.Int64("size", response.Size),
				zap.String("user_agent", request.UserAgent()),
			}

			id := request.Header.Get(echo.HeaderXRequestID)
			if id == "" {
				id = response.Header().Get(echo.HeaderXRequestID)
				fields = append(fields, zap.String("request_id", id))
			}

			n := response.Status
			switch {
			case n >= 500:
				a.log.Error("Server error", fields...)
			case n >= 400:

				a.log.Warn("Client error", fields...)
			case n >= 300:
				a.log.Info("Redirection", fields...)
			default:
				a.log.Info("Success", fields...)
			}

			return nil
		}
	}
}

func (a *ZapMiddleware) Setup() {
	a.log.Info("注册 zaplogger 中间件")
	a.handler.Engine.Use(a.core())
}
