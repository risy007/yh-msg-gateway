package middlewares

import (
	"go.uber.org/fx"
)

// Module Middleware exported
var Module = fx.Options(
	fx.Provide(NewCoreMiddleware),
	fx.Provide(NewCorsMiddleware),
	fx.Provide(NewZapMiddleware),
	fx.Provide(NewIPWhitelistMiddleware),
	fx.Provide(NewMiddlewares),
)

// IMiddleware middleware interface
type IMiddleware interface {
	Setup()
}

// Middlewares contains multiple middleware
type Middlewares []IMiddleware

// NewMiddlewares creates new middlewares
// Register the middleware that should be applied directly (globally)
func NewMiddlewares(
	//coreMiddleware *CoreMiddleware,
	corsMiddleware *CorsMiddleware,
	zapMiddleware *ZapMiddleware,
	ipWhitelistMiddleware *IPWhitelistMiddleware,
) Middlewares {
	return Middlewares{
		//coreMiddleware,
		zapMiddleware,
		corsMiddleware,
		ipWhitelistMiddleware,
	}
}

func (m Middlewares) Setup() {
	for _, route := range m {
		route.Setup()
	}
}
