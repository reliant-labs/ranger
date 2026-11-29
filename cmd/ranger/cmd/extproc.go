package cmd

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/reliant-labs/forge/pkg/cmdkit"
	"github.com/reliant-labs/forge/pkg/observe"

	"github.com/reliant-labs/ranger/internal/extproc"
	"github.com/reliant-labs/ranger/pkg/config"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// newExtprocCmd builds `ranger extproc`: the Envoy ext_proc endpoint picker
// (internal/extproc, docs/envoy.md). It is a subcommand of the one binary so
// users deploy one image; it reads its own typed config (config.ExtprocConfig,
// bound to this command), never the server's, and touches no database.
func newExtprocCmd(_ Deps) *cobra.Command {
	c := &cobra.Command{
		Use:   "extproc",
		Short: "Run the Envoy ext_proc endpoint picker that routes each request to its key's owner",
		Long: `Run an Envoy external processor (envoy.service.ext_proc.v3) that routes each
request to the task owning its key, so an unmodified service gets Ranger's key
affinity behind Envoy. Envoy sends the request headers; the picker extracts the
key, looks it up in a local copy of the job's assignment and answers with the
destination in the x-gateway-destination-endpoint header and envoy.lb dynamic
metadata (the Gateway API Inference Extension endpoint-picker protocol).

The route table (--routes) names the jobs to follow and how each route finds
its key. The API key comes from RANGER_API_KEY only. See docs/envoy.md.`,
		Example: `  RANGER_API_KEY=fk_... ranger extproc --ranger https://ranger:8080 --routes /etc/ranger/routes.yaml`,
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.LoadExtprocConfig(cmd)
			if err != nil {
				return err
			}
			routes, err := extproc.LoadFile(cfg.GetRoutesFile())
			if err != nil {
				return err
			}
			log := cmdkit.Logger(cmdkit.LoggerOptions{Name: ServiceName + "-extproc", Level: cmdkit.ParseLevel(cfg.GetLogLevel())})

			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			flush, metricsHandler, err := observe.Setup(ctx, observe.Config{
				ServiceName:  ServiceName + "-extproc",
				OTLPEndpoint: cfg.GetOtlpEndpoint(),
			})
			if err != nil {
				log.Warn("telemetry setup failed; continuing without export", "error", err)
			}
			if flush != nil {
				defer func() { _ = flush(context.Background()) }()
			}

			srv, err := extproc.New(extproc.Options{
				Routes: routes,
				Ranger: rangerclient.Config{
					Target: cfg.GetRangerUrl(),
					APIKey: cfg.GetApiKey(),
					Logger: log,
				},
				ResolveInterval: cfg.GetResolveInterval().AsDuration(),
				Logger:          log,
			})
			if err != nil {
				return err
			}

			l := extproc.Listeners{Metrics: metricsHandler}
			if cert, key := cfg.GetTlsCertPath(), cfg.GetTlsKeyPath(); cert != "" || key != "" {
				pair, err := tls.LoadX509KeyPair(cert, key)
				if err != nil {
					return fmt.Errorf("extproc: load TLS key pair: %w", err)
				}
				l.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12, NextProtos: []string{"h2"}}
			}
			var lc net.ListenConfig
			if l.GRPC, err = lc.Listen(ctx, "tcp", cfg.GetListenAddr()); err != nil {
				return fmt.Errorf("extproc: listen %s: %w", cfg.GetListenAddr(), err)
			}
			if a := cfg.GetAdminAddr(); a != "" {
				if l.Admin, err = lc.Listen(ctx, "tcp", a); err != nil {
					return fmt.Errorf("extproc: listen %s: %w", a, err)
				}
			}
			return srv.Run(ctx, l)
		},
	}
	config.RegisterExtprocConfigFlags(c)
	return c
}
