package cmd

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/reliant-labs/ranger/internal/sidecar"
)

// sidecarEnv reads one environment variable for `ranger sidecar`.
//
// Why the environment is read here rather than through the typed config
// (pkg/config): config.Load validates the WHOLE AppConfig, whose required
// DATABASE_URL a sidecar — which runs beside an app and never touches the
// database — must not need or be handed, and the project has a single global
// AppConfig, not per-binary ones, so a command-scoped config block would mean
// restructuring every other command's config. The sidecar's settings are a
// small closed set that exist only for this command, so they are read in one
// place (resolveSidecar) and the API key is env-only: it has no flag, so it
// never lands in a process listing. This is the same trade db.go makes for
// DATABASE_URL.
func sidecarEnv(key string) string {
	return os.Getenv(key) //nolint:forbidigo // see above: the sidecar must not load the server's config
}

// sidecarFlags are the raw flag values; resolveSidecar turns them into a
// sidecar.Config.
type sidecarFlags struct {
	ranger, namespace, job, taskID, address, zone string
	appPort                                       int
	capacity                                      float64
	labels                                        []string
	appReadyURL                                   string
	appReadyInterval, appUnreadyDrain             time.Duration
	drainTimeout, linger                          time.Duration
	healthAddr                                    string
}

// firstNonEmpty returns the first argument that is not empty.
func firstNonEmpty(vs ...string) string {
	for _, v := range vs {
		if v != "" {
			return v
		}
	}
	return ""
}

// resolveSidecar applies the environment defaults to f. A flag that was set
// wins over its environment variable.
func resolveSidecar(f sidecarFlags, env func(string) string, hostname func() (string, error)) (sidecar.Config, error) {
	var cfg sidecar.Config
	cfg.Target = firstNonEmpty(f.ranger, env("RANGER_URL"))
	if cfg.Target == "" {
		return cfg, errors.New("--ranger (or RANGER_URL) is required")
	}
	cfg.APIKey = env("RANGER_API_KEY")
	cfg.Namespace = firstNonEmpty(f.namespace, env("RANGER_NAMESPACE"), "default")
	cfg.Name = firstNonEmpty(f.job, env("RANGER_JOB"))
	if cfg.Name == "" {
		return cfg, errors.New("--job (or RANGER_JOB) is required")
	}
	cfg.TaskID = firstNonEmpty(f.taskID, env("TASK_ID"), env("POD_NAME"))
	if cfg.TaskID == "" {
		h, err := hostname()
		if err != nil || h == "" {
			return cfg, errors.New("--task-id (or TASK_ID, or POD_NAME) is required: the hostname is unavailable")
		}
		cfg.TaskID = h
	}
	cfg.Address = firstNonEmpty(f.address, env("ADVERTISE_ADDR"))
	if cfg.Address == "" {
		ip := env("POD_IP")
		if ip == "" || f.appPort <= 0 {
			return cfg, errors.New("--address (or ADVERTISE_ADDR) is required unless POD_IP is set and --app-port is given")
		}
		if f.appPort > 65535 {
			return cfg, fmt.Errorf("--app-port %d is not a port", f.appPort)
		}
		cfg.Address = net.JoinHostPort(ip, strconv.Itoa(f.appPort))
	}
	cfg.Capacity = f.capacity
	cfg.Zone = firstNonEmpty(f.zone, env("RANGER_ZONE"))
	if len(f.labels) > 0 {
		cfg.Labels = make(map[string]string, len(f.labels))
		for _, kv := range f.labels {
			k, v, ok := strings.Cut(kv, "=")
			if !ok || k == "" {
				return cfg, fmt.Errorf("--label %q: want key=value", kv)
			}
			cfg.Labels[k] = v
		}
	}
	cfg.AppReadyURL = f.appReadyURL
	cfg.AppReadyInterval = f.appReadyInterval
	cfg.AppUnreadyDrain = f.appUnreadyDrain
	cfg.DrainTimeout = f.drainTimeout
	cfg.Linger = f.linger
	cfg.HealthAddr = f.healthAddr
	return cfg, nil
}

// newSidecarCmd builds `ranger sidecar`: membership for an application that
// does not link the SDK. See internal/sidecar and docs/design/envoy.md.
func newSidecarCmd(_ Deps) *cobra.Command {
	var f sidecarFlags
	c := &cobra.Command{
		Use:   "sidecar",
		Short: "Join a job on behalf of an unmodified app running beside it",
		Long: `Run a Rangelet for an application that does not embed the SDK: register the
task, heartbeat, report nothing but membership, and leave gracefully on
SIGTERM (drain, wait for the ranges to move away, linger, deregister).

Settings default from the environment: --ranger RANGER_URL, --namespace
RANGER_NAMESPACE, --job RANGER_JOB, --task-id TASK_ID then POD_NAME then the
hostname, --address ADVERTISE_ADDR (else $POD_IP:<--app-port>), --zone
RANGER_ZONE. The API key (a dataplane key scoped to the job) comes only from
RANGER_API_KEY: it has no flag, so it never appears in a process listing.

With --app-ready-url the sidecar registers only once the app answers 2xx
there, and its /readyz (on --health-addr) reports "registered and app ready",
so a pod can put it in its readiness gate. An app that turns unready later
fails /readyz but stays registered, so a blip does not move ranges; set
--app-unready-drain to drain and exit after a sustained outage instead.

Exits non-zero if a newer process registered under the same task ID.`,
		Example: `  RANGER_API_KEY=... ranger sidecar --ranger https://ranger:8080 --job cache \
      --address "$POD_IP:8080" --app-ready-url http://localhost:8080/healthz`,
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := resolveSidecar(f, sidecarEnv, os.Hostname)
			if err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			log := slog.Default().With("task", cfg.TaskID, "job", cfg.Namespace+"/"+cfg.Name)
			return sidecar.Run(ctx, cfg, log)
		},
	}
	fl := c.Flags()
	fl.StringVar(&f.ranger, "ranger", "", "Ranger server base URL (env RANGER_URL)")
	fl.StringVar(&f.namespace, "namespace", "", `job namespace (env RANGER_NAMESPACE, default "default")`)
	fl.StringVar(&f.job, "job", "", "job name (env RANGER_JOB, required)")
	fl.StringVar(&f.taskID, "task-id", "", "stable task ID (env TASK_ID, then POD_NAME, then the hostname)")
	fl.StringVar(&f.address, "address", "", "host:port clients reach the APP at (env ADVERTISE_ADDR; default $POD_IP:<--app-port>)")
	fl.IntVar(&f.appPort, "app-port", 0, "the app's port, used with $POD_IP when --address is not given")
	fl.Float64Var(&f.capacity, "capacity", 0, "relative capacity of this task (0 means 1)")
	fl.StringVar(&f.zone, "zone", "", "failure domain of this task (env RANGER_ZONE)")
	fl.StringArrayVar(&f.labels, "label", nil, "task label key=value; repeatable")
	fl.StringVar(&f.appReadyURL, "app-ready-url", "", "register only once this URL answers 2xx, and report it in /readyz")
	fl.DurationVar(&f.appReadyInterval, "app-ready-interval", sidecar.DefaultAppReadyInterval, "pause between --app-ready-url probes")
	fl.DurationVar(&f.appUnreadyDrain, "app-unready-drain", 0, "drain and exit once the app has been unready this long (0 = never; /readyz fails but the task stays registered)")
	fl.DurationVar(&f.drainTimeout, "drain-timeout", 30*time.Second, "on SIGTERM, wait at most this long for the ranges to move away")
	fl.DurationVar(&f.linger, "linger", 2*time.Second, "keep the registration this long after the ranges moved away, so routers on the old generation finish")
	fl.StringVar(&f.healthAddr, "health-addr", ":9004", `listen address of /healthz and /readyz (empty disables)`)
	return c
}
