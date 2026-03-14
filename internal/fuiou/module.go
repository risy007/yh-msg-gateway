package fuiou

import (
	"go.uber.org/fx"
)

var Module = fx.Module("fuiou",
	fx.Provide(NewPushNotifyService),
)
