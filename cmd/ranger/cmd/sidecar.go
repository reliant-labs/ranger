package cmd

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/reliant-labs/forge/pkg/cmdkit"

	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/sidecar"
)

// resolveSidecar turns the loaded typed config (and the repeated --label
// flag, which forge config cannot express) into a sidecar.Config. It owns the
// two fallbacks config cannot: the task ID falls back to the hostname, and
// the address to pod_ip:app_port. hostname is injected so tests need no real
// one.
func resolveSidecar(cfg *config.SidecarConfig, labels []string, hostname func() (string, error)) (sidecar.Config, error) {
	out := sidecar.Config{
		Target:           cfg.GetRangerUrl(),
		APIKey:           cfg.GetApiKey(),
		Namespace:        cfg.GetNamespace(),
		Name:             cfg.GetJob(),
		TaskID:           cfg.GetTaskId(),
		Address:          cfg.GetAddress(),
		Capacity:         cfg.GetCapacity(),
		Zone:             cfg.GetZone(),
		AppReadyURL:      cfg.GetAppReadyUrl(),
		AppReadyInterval: cfg.GetAppReadyInterval().AsDuration(),
		AppUnreadyDrain:  cfg.GetAppUnreadyDrain().AsDuration(),
		DrainTimeout:     cfg.GetDrainTimeout().AsDuration(),
		Linger:           cfg.GetLinger().AsDuration(),
		HealthAddr:       cfg.GetHealthAddr(),
		DrainAllowRemote: cfg.GetDrainAllowRemote(),
	}
	var err error
	if out.TaskID, out.Address, err = resolveTaskIdentity(out.TaskID, out.Address, cfg.GetPodIp(), cfg.GetAppPort(), hostname); err != nil {
		return out, err
	}
	if out.Labels, err = parseLabels(labels); err != nil {
		return out, err
	}
	return out, nil
}

// resolveTaskIdentity applies the fallbacks typed config cannot express, for
// every command that registers a task on an app's behalf (sidecar, adapter):
// the task ID falls back to the hostname (after the TASK_ID and POD_NAME
// environment defaults), and the address to podIP:appPort.
func resolveTaskIdentity(taskID, address, podIP string, appPort int32, hostname func() (string, error)) (string, string, error) {
	if taskID == "" {
		h, err := hostname()
		if err != nil || h == "" {
			return "", "", errors.New("--task-id (or TASK_ID, or POD_NAME) is required: the hostname is unavailable")
		}
		taskID = h
	}
	if address == "" {
		port := int(appPort)
		if podIP == "" || port <= 0 {
			return "", "", errors.New("--address (or ADVERTISE_ADDR) is required unless POD_IP and --app-port are both set")
		}
		if port > 65535 {
			return "", "", fmt.Errorf("--app-port %d is not a port", port)
		}
		address = net.JoinHostPort(podIP, strconv.Itoa(port))
	}
	return taskID, address, nil
}

// parseLabels parses repeated --label key=value flags; nil for none.
func parseLabels(labels []string) (map[string]string, error) {
	if len(labels) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(labels))
	for _, kv := range labels {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" {
			return nil, fmt.Errorf("--label %q: want key=value", kv)
		}
		out[k] = v
	}
	return out, nil
}

// newSidecarCmd builds `ranger sidecar`: membership for an application that
// does not link the SDK. See internal/sidecar and docs/design/envoy.md.
func newSidecarCmd(_ Deps) *cobra.Command {
	var labels []string
	c := &cobra.Command{
		Use:   "sidecar",
		Short: "Join a job on behalf of an unmodified app running beside it",
		Long: `Run a Rangelet for an application that does not embed the SDK: register the
task, heartbeat, report nothing but membership, and leave gracefully on
SIGTERM (drain, wait for the ranges to move away, linger, deregister).

Settings default from the environment (see --help for each flag's variable):
--ranger RANGER_URL, --namespace RANGER_NAMESPACE, --job RANGER_JOB, --task-id
TASK_ID then POD_NAME then the hostname, --address ADVERTISE_ADDR (else
POD_IP:<--app-port>), --zone RANGER_ZONE. The API key (a dataplane key scoped
to the job) comes only from RANGER_API_KEY: it has no flag, so it never
appears in a process listing.

With --app-ready-url the sidecar registers only once the app answers 2xx
there, and its /readyz (on --health-addr) reports "registered and app ready",
so a pod can put it in its readiness gate. An app that turns unready later
fails /readyz but stays registered, so a blip does not move ranges; set
--app-unready-drain to drain and exit after a sustained outage instead.

The app's preStop hook can drain before the app is stopped by calling
POST /drain on --health-addr (loopback only unless --drain-allow-remote): it
blocks until the ranges moved away and the linger is over. SIGTERM then only
deregisters. See the internal/sidecar package documentation.

Refuses LEASED jobs: an app that does not check Owns cannot get the exclusive
ownership they promise, so the sidecar exits non-zero before registering (use
the Go SDK in the app, or an EVENTUAL job).

Exits non-zero if a newer process registered under the same task ID.`,
		Example: `  RANGER_API_KEY=... ranger sidecar --ranger https://ranger:8080 --job cache \
      --address "$POD_IP:8080" --app-ready-url http://localhost:8080/healthz`,
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			loaded, err := config.LoadSidecarConfig(cmd)
			if err != nil {
				return err
			}
			cfg, err := resolveSidecar(loaded, labels, os.Hostname)
			if err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			log := cmdkit.Logger(cmdkit.LoggerOptions{Name: ServiceName + "-sidecar", Level: cmdkit.ParseLevel(loaded.GetLogLevel())}).
				With("task", cfg.TaskID, "job", cfg.Namespace+"/"+cfg.Name)
			return sidecar.Run(ctx, cfg, log)
		},
	}
	config.RegisterSidecarConfigFlags(c)
	c.Flags().StringArrayVar(&labels, "label", nil, "task label key=value; repeatable")
	return c
}
