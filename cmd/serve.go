package cmd

import (
	"context"
	"github.com/risy007/kmyh-config"
	"github.com/risy007/yh-msg-gateway/internal"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

var configFile string

func init() {
	pf := ServeCmd.PersistentFlags()
	pf.StringVarP(&configFile, "config", "c",
		"./config.yaml", "这是服务配置文件默认位置，也可以通过命令行参数指定")

	rootCmd.AddCommand(ServeCmd)
}

var ServeCmd = &cobra.Command{
	Use:     "serve",
	Short:   "启动服务",
	Example: "{execfile} serve -c ./config.yaml",
	Run: func(cmd *cobra.Command, args []string) {
		runApplication()
	},
}

func runApplication() {
	v := viper.New()
	v.SetConfigFile(configFile)
	v.SetConfigType("yaml")
	if err := v.ReadInConfig(); err != nil {
		panic(err)
	}
	nolog := v.GetBool("fx_nolog")

	fxOpts := []fx.Option{
		fx.Provide(func() context.Context {
			return context.Background()
		}),
		config.NewConfigModule(),
		internal.Module,
		fx.Invoke(func(lc fx.Lifecycle, logger *zap.Logger) {
			lc.Append(fx.Hook{
				OnStart: func(ctx context.Context) error {
					logger.Info("Application started successfully")
					return nil
				},
				OnStop: func(ctx context.Context) error {
					logger.Info("Application stopping")
					return nil
				},
			})
		}),
	}

	if nolog {
		fxOpts = append(fxOpts, fx.NopLogger)
	}

	fx.New(fxOpts...).Run()
}
