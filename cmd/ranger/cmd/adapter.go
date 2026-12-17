package cmd

import (
	"context"
	"errors"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/reliant-labs/forge/pkg/cmdkit"
	"github.com/reliant-labs/forge/pkg/observe"

	"github.com/reliant-labs/ranger/internal/adapter"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// resolveAdapter turns the loaded typed config (and the repeated --label
// flag) into an adapter.Config. In rangelet mode it applies the task-identity
// fallbacks shared with `ranger sidecar`; hostname is injected so tests need
// no real one.
func resolveAdapter(cfg *config.AdapterConfig, labels []string, hostname func() (string, error)) (adapter.Config, error) {
	out := adapter.Config{
		Mode: adapter.Mode(cfg.GetMode()),
		Ranger: rangerclient.Config{
			Target: cfg.GetRangerUrl(),
			APIKey: cfg.GetApiKey(),
			Job:    rangerclient.Job{Namespace: cfg.GetNamespace(), Name: cfg.GetJob()},
		},
		Picker:       cfg.GetPicker(),
		HotPicker:    cfg.GetHotPicker(),
		ReportLoad:   cfg.GetReportLoad(),
		ReporterID:   cfg.GetReporterId(),
		TaskID:       cfg.GetTaskId(),
		Address:      cfg.GetAddress(),
		Capacity:     cfg.GetCapacity(),
		Zone:         cfg.GetZone(),
		AutoStart:    cfg.GetAutoStart(),
		DrainTimeout: cfg.GetDrainTimeout().AsDuration(),
		Linger:       cfg.GetLinger().AsDuration(),
		HandleTTL:    cfg.GetHandleTtl().AsDuration(),
		MaxHandles:   int(cfg.GetMaxHandles()),
		MaxWatchers:  int(cfg.GetMaxWatchers()),
	}
	if out.Mode != adapter.ModeRangelet {
		if len(labels) > 0 || cfg.GetAutoStart() {
			return out, errors.New("--label and --auto-start are for --mode rangelet")
		}
		return out, nil
	}
	var err error
	if out.TaskID, out.Address, err = resolveTaskIdentity(out.TaskID, out.Address, cfg.GetPodIp(), cfg.GetAppPort(), hostname); err != nil {
		return out, err
	}
	out.Labels, err = parseLabels(labels)
	return out, err
}

// adapterListeners opens the API listeners (the unix socket and the opt-in
// TCP one) and the admin listener.
func adapterListeners(ctx context.Context, cfg *config.AdapterConfig) (adapter.Listeners, error) {
	var l adapter.Listeners
	fail := func(err error) (adapter.Listeners, error) {
		for _, lis := range append(l.API, l.Loopback...) {
			_ = lis.Close()
		}
		return adapter.Listeners{}, err
	}
	if p := cfg.GetSocket(); p != "" {
		mode, err := adapter.ParseSocketMode(cfg.GetSocketMode())
		if err != nil {
			return fail(err)
		}
		var opts []adapter.UnixOption
		if cfg.GetAllowSharedSocketDir() {
			opts = append(opts, adapter.AllowSharedSocketDir())
		}
		lis, err := adapter.ListenUnix(ctx, p, mode, opts...)
		if err != nil {
			return fail(err)
		}
		l.API = append(l.API, lis)
	}
	if a := cfg.GetListenTcp(); a != "" {
		lis, err := adapter.ListenTCP(ctx, a, cfg.GetListenTcpAllowRemote())
		if err != nil {
			return fail(err)
		}
		// A loopback-only listener is Host-checked against DNS rebinding;
		// an allow-remote one is reached by remote names, so it cannot be.
		if cfg.GetListenTcpAllowRemote() {
			l.API = append(l.API, lis)
		} else {
			l.Loopback = append(l.Loopback, lis)
		}
	}
	if len(l.API)+len(l.Loopback) == 0 {
		return fail(errors.New("adapter: nothing to serve on: set --socket or --listen-tcp"))
	}
	if a := cfg.GetAdminAddr(); a != "" {
		var lc net.ListenConfig
		lis, err := lc.Listen(ctx, "tcp", a)
		if err != nil {
			return fail(err)
		}
		l.Admin = lis
	}
	return l, nil
}

// newAdapterCmd builds `ranger adapter`: Ranger's Router and Rangelet for an
// application in any language, over a local gRPC API (internal/adapter,
// docs/adapter.md).
func newAdapterCmd(_ Deps) *cobra.Command {
	var labels []string
	c := &cobra.Command{
		Use:   "adapter",
		Short: "Serve Ranger's router and rangelet to an app in any language over a local gRPC API",
		Long: `Run Ranger's Go Router (and, in rangelet mode, Rangelet) beside an application
and expose them over a local gRPC API, ranger.adapter.v1, so any language can
route keys and own them with stubs generated from the published proto
(proto/ranger/adapter/v1; a Python client is in clients/python).

--mode router serves RouterService: Route, RouteBatch, WatchAssignment (the
routing table, for clients that route in process) and RecordLoad (with
--report-load and a proxy key). --mode rangelet also makes the app a task of
the job and serves RangeletService: Start, Owns, AcquireHandle/CheckHandle,
OwnedRanges, WatchOwnership, RecordLoad and Drain.

The API is served on a unix socket (--socket, mode --socket-mode): whoever
can open it can use the adapter, so keep it in a directory only the app's
containers share (a directory others can write is refused unless
--allow-shared-socket-dir, as a Kubernetes emptyDir needs). --listen-tcp adds a loopback TCP listener. The API key (a
dataplane key for rangelet mode, routing or proxy for router mode) comes only
from RANGER_API_KEY. In rangelet mode SIGTERM drains (the ranges move away
while the app keeps serving), lingers and deregisters; the API answers until
the end. /healthz, /readyz and /metrics are on --admin-addr.`,
		Example: `  RANGER_API_KEY=... ranger adapter --mode rangelet --ranger https://ranger:8080 --job cache \
      --address "$POD_IP:8080" --socket /run/ranger/adapter.sock
  RANGER_API_KEY=... ranger adapter --mode router --ranger https://ranger:8080 --job cache`,
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			loaded, err := config.LoadAdapterConfig(cmd)
			if err != nil {
				return err
			}
			cfg, err := resolveAdapter(loaded, labels, os.Hostname)
			if err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			log := cmdkit.Logger(cmdkit.LoggerOptions{Name: ServiceName + "-adapter", Level: cmdkit.ParseLevel(loaded.GetLogLevel())}).
				With("job", cfg.Ranger.Job.String(), "mode", string(cfg.Mode))
			if cfg.TaskID != "" {
				log = log.With("task", cfg.TaskID)
			}
			cfg.Ranger.Logger = log

			a, err := adapter.New(cfg, log)
			if err != nil {
				return err
			}
			flush, metricsHandler, err := observe.Setup(ctx, observe.Config{
				ServiceName:  ServiceName + "-adapter",
				OTLPEndpoint: loaded.GetOtlpEndpoint(),
			})
			if err != nil {
				log.Warn("telemetry setup failed; continuing without export", "error", err)
			}
			if flush != nil {
				defer func() { _ = flush(context.Background()) }()
			}
			l, err := adapterListeners(ctx, loaded)
			if err != nil {
				return err
			}
			l.Metrics = metricsHandler
			return a.Run(ctx, l)
		},
	}
	config.RegisterAdapterConfigFlags(c)
	c.Flags().StringArrayVar(&labels, "label", nil, "rangelet mode: task label key=value; repeatable")
	return c
}
