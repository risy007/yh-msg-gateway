package middlewares

import (
	"fmt"
	"github.com/labstack/echo/v4"
	"github.com/risy007/yh-msg-gateway/internal/httphandler"
	"go.uber.org/fx"
	"gorm.io/gorm"
	"runtime"

	"go.uber.org/zap"
)

// core middleware is a functional extension to "echo",
// including database transactions and panic recovery
// and more
type (
	coreMiddlewareInParams struct {
		fx.In
		Logger  *zap.Logger
		DB      *gorm.DB
		Handler *httphandler.HttpHandler
	}
	CoreMiddleware struct {
		handler *httphandler.HttpHandler
		log     *zap.Logger
		db      *gorm.DB
	}
)

// statusInList function checks if context writer status is in provided list
func statusInList(status int, statusList []int) bool {
	for _, i := range statusList {
		if i == status {
			return true
		}
	}
	return false
}

// NewCoreMiddleware creates new database transactions middleware
func NewCoreMiddleware(in coreMiddlewareInParams) *CoreMiddleware {
	log := in.Logger.With(zap.Namespace("[httphandler.CoreMiddleware]"))
	return &CoreMiddleware{
		handler: in.Handler,
		log:     log,
		db:      in.DB,
	}
}

func (a *CoreMiddleware) core() echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(ctx echo.Context) error {
			txHandle := a.db.Begin()
			a.log.Info("beginning database transaction")

			defer func() {
				if r := recover(); r != nil {
					err, ok := r.(error)
					if !ok {
						err = fmt.Errorf("%v", r)
					}

					// recovery stack
					stack := make([]byte, 4<<10)
					length := runtime.Stack(stack, false)
					msg := fmt.Sprintf("[PANIC RECOVER] %v %s\n", err, stack[:length])
					a.log.Error(msg)

					// rollback database transaction
					a.log.Info("rolling back transaction due to panic")
					txHandle.Rollback()
					ctx.Error(err)
				}
			}()

			ctx.Set("db_trx", txHandle)

			// 执行后续处理器，如果出错则回滚事务
			if err := next(ctx); err != nil {
				a.log.Error(fmt.Sprintf("handler error: %v", err))
				txHandle.Rollback()
				return err
			}

			code := ctx.Response().Status
			// rollback transaction on server errors
			if code >= 400 {
				msg := fmt.Sprintf("rolling back transaction due to status code: %d", code)
				a.log.Info(msg)

				txHandle.Rollback()
			} else {
				a.log.Info("committing transactions")
				if err := txHandle.Commit().Error; err != nil {
					a.log.Error(fmt.Sprintf("trx commit error: %v", err))
					// 提交失败时回滚事务
					txHandle.Rollback()
					return err
				}
			}

			return nil
		}
	}
}

func (a CoreMiddleware) Setup() {
	a.log.Info("setting up core middleware")
	a.handler.Engine.Use(a.core())
}
