package server

import "go.uber.org/fx"

// Module 服务端模块
var Module = fx.Module("channelmapper-server",
	fx.Provide(NewChannelMapperServer),
	fx.Invoke(func(server *ChannelMapperServer) error {
		return server.Start()
	}),
)
