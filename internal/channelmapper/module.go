package channelmapper

import (
	"go.uber.org/fx"
)

var Module = fx.Module("channelmapper",
	fx.Provide(NewChannelMapper),
	fx.Invoke(func(mapper *ChannelMapper) error {
		return mapper.Start()
	}),
)
