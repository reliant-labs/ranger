package cmd

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/reliant-labs/forge/pkg/cmdkit"
	"github.com/reliant-labs/forge/pkg/observe"

	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/extproc"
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

			identity, err := extprocCallerIdentity(cfg.GetCallerIdentity(), cfg.GetTlsCertPath(), cfg.GetTlsClientCaPath())
			if err != nil {
				return err
			}
			srv, err := extproc.New(extproc.Options{
				CallerIdentity: identity,
				Routes:         routes,
				Ranger: rangerclient.Config{
					Target: cfg.GetRangerUrl(),
					APIKey: cfg.GetApiKey(),
					Logger: log,
				},
				ResolveInterval: cfg.GetResolveInterval().AsDuration(),
				ReadyTimeout:    cfg.GetReadyTimeout().AsDuration(),
				Logger:          log,
			})
			if err != nil {
				return err
			}

			streams := cfg.GetMaxConcurrentStreams()
			if streams < 1 || streams > extproc.MaxConcurrentStreamsLimit {
				return fmt.Errorf("extproc: --max-concurrent-streams %d must be between 1 and %d", streams, extproc.MaxConcurrentStreamsLimit)
			}
			l := extproc.Listeners{Metrics: metricsHandler, Pprof: cfg.GetAdminPprof(), MaxConcurrentStreams: uint32(streams)}
			if l.TLS, err = extprocTLS(cfg.GetTlsCertPath(), cfg.GetTlsKeyPath(), cfg.GetTlsClientCaPath()); err != nil {
				return err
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

// extprocCallerIdentity validates --caller-identity against the listener's
// TLS settings: tls-client-cert needs a client CA (only a verified
// certificate identifies anyone), and forwarded-client-cert needs a
// plaintext listener behind extproc's own Istio sidecar, which terminates
// mTLS and sets the header; with TLS of its own, extproc is not behind one.
func extprocCallerIdentity(value, tlsCert, clientCA string) (extproc.CallerIdentity, error) {
	identity, err := extproc.ParseCallerIdentity(value)
	if err != nil {
		return "", err
	}
	switch {
	case identity == extproc.CallerIdentityTLSClientCert && clientCA == "":
		return "", errors.New("extproc: --caller-identity tls-client-cert needs --tls-client-ca: only a verified client certificate identifies the caller")
	case identity == extproc.CallerIdentityForwardedClientCert && tlsCert != "":
		return "", errors.New("extproc: --caller-identity forwarded-client-cert cannot be combined with --tls-cert: the header is trusted only from extproc's own Istio sidecar, which terminates mTLS and connects in plaintext; with TLS of its own, extproc is not behind one (use tls-client-cert)")
	}
	return identity, nil
}

// extprocTLS builds the ext_proc listener's TLS config: nil (plaintext h2c)
// with no certificate, server TLS with one, and mutual TLS — a client
// certificate signed by clientCA required and verified — with a client CA too.
func extprocTLS(cert, key, clientCA string) (*tls.Config, error) {
	if cert == "" && key == "" {
		if clientCA != "" {
			return nil, errors.New("extproc: --tls-client-ca needs --tls-cert and --tls-key")
		}
		return nil, nil
	}
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return nil, fmt.Errorf("extproc: load TLS key pair: %w", err)
	}
	c := &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12, NextProtos: []string{"h2"}}
	if clientCA != "" {
		pem, err := os.ReadFile(clientCA) //nolint:gosec // the operator names the CA bundle
		if err != nil {
			return nil, fmt.Errorf("extproc: read client CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("extproc: %s holds no PEM certificate", clientCA)
		}
		c.ClientCAs, c.ClientAuth = pool, tls.RequireAndVerifyClientCert
	}
	return c, nil
}
