package natsmq

import "go.uber.org/fx"

var Module = fx.Module("natsmq",
	fx.Provide(NewService),
)
