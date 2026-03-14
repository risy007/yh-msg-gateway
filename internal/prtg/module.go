package prtg

import "go.uber.org/fx"

var Module = fx.Module("prtg",
	fx.Provide(NewService),
)
