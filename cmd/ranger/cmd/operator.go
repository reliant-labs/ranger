package cmd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"
	"k8s.io/klog/v2"

	"github.com/reliant-labs/forge/pkg/cmdkit"
	"github.com/reliant-labs/forge/pkg/observe"

	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/operator"
)

// resolveOperator turns the loaded typed config into operator.Options. It owns
// the one fallback config cannot express: the leader-election identity falls
// back from POD_NAME to the hostname. hostname is injected so tests need no
// real one. The admin listener and metrics handler are the caller's.
func resolveOperator(cfg *config.OperatorConfig, hostname func() (string, error)) (operator.Options, error) {
	out := operator.Options{
		RangerURL:                 cfg.GetRangerUrl(),
		APIKey:                    cfg.GetApiKey(),
		AdvertiseURL:              cfg.GetAdvertiseUrl(),
		Namespaces:                cfg.GetNamespaces(),
		LeaderElect:               cfg.GetLeaderElect(),
		LeaseName:                 cfg.GetLeaseName(),
		LeaseNamespace:            cfg.GetLeaseNamespace(),
		Identity:                  cfg.GetIdentity(),
		ResyncInterval:            cfg.GetResyncInterval().AsDuration(),
		Workers:                   int(cfg.GetWorkers()),
		AllowJobNamespaceOverride: cfg.GetAllowJobNamespaceOverride(),
		Kubeconfig:                cfg.GetKubeconfig(),
		Instance:                  cfg.GetInstance(),
		ClaimUnassigned:           cfg.GetClaimUnassigned(),
	}
	var err error
	out.Policy, err = operator.ParsePolicy(cfg.GetPolicyLoadSources(), cfg.GetPolicyMaxReplicas(),
		cfg.GetPolicyMinRebalanceInterval().AsDuration(), cfg.GetPolicyMinTaskTtl().AsDuration())
	if err != nil {
		return out, err
	}
	if err := operator.ValidateInstance(out.Instance); err != nil {
		return out, fmt.Errorf("--instance: %w", err)
	}
	if out.Identity == "" {
		h, err := hostname()
		if err != nil || h == "" {
			return out, errors.New("--identity (or POD_NAME) is required: the hostname is unavailable")
		}
		out.Identity = h
	}
	return out, nil
}

// newOperatorCmd builds `ranger operator`: the Kubernetes controller that
// reconciles RangerJob custom resources into Ranger jobs and API-key Secrets
// (internal/operator, docs/design/operator.md). It is a subcommand of the one
// binary so users deploy one image; it is a client of the public API (an admin
// key, no database) and reads its own typed config (config.OperatorConfig).
func newOperatorCmd(_ Deps) *cobra.Command {
	c := &cobra.Command{
		Use:   "operator",
		Short: "Run the Kubernetes operator that turns RangerJob resources into Ranger jobs and credential Secrets",
		Long: `Run the RangerJob operator. It watches RangerJob custom resources
(ranger.reliantlabs.io/v1alpha1) and keeps Ranger equal to them: it creates the
job, reverts changes made to it through the API, mints the job-scoped API keys
each RangerJob asks for into Kubernetes Secrets, and deletes the job and
revokes the keys when the RangerJob is deleted.

The operator calls the Ranger control plane over its public API (--ranger) with
an admin key from RANGER_API_KEY, which has no flag so it never appears in a
process listing. It needs no database. In a cluster it uses its pod's
ServiceAccount; --kubeconfig (RANGER_KUBECONFIG) is for development only and
$KUBECONFIG is ignored.

With --leader-elect (the default) replicas take a coordination.k8s.io Lease in
--lease-namespace (POD_NAMESPACE) and one works at a time; a replica that loses
the Lease exits non-zero and Kubernetes restarts it. The admin address serves
/healthz, /readyz and /metrics.

See docs/kubernetes.md for the CRD, the Helm chart (operator.enabled) and RBAC.`,
		Example: `  RANGER_API_KEY=fk_... POD_NAMESPACE=ranger ranger operator --ranger http://ranger.ranger:8080
  RANGER_API_KEY=fk_... ranger operator --ranger http://localhost:8080 --kubeconfig ~/.kube/config \
      --namespaces '*' --leader-elect=false --lease-namespace default`,
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.LoadOperatorConfig(cmd)
			if err != nil {
				return err
			}
			opts, err := resolveOperator(cfg, os.Hostname)
			if err != nil {
				return err
			}
			log := cmdkit.Logger(cmdkit.LoggerOptions{Name: ServiceName + "-operator", Level: cmdkit.ParseLevel(cfg.GetLogLevel())})
			opts.Logger = log
			// client-go logs through klog (cache syncs, watch errors); keep
			// those lines in the operator's own format and level.
			klog.SetSlogLogger(log)

			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			flush, metricsHandler, err := observe.Setup(ctx, observe.Config{
				ServiceName:  ServiceName + "-operator",
				OTLPEndpoint: cfg.GetOtlpEndpoint(),
			})
			if err != nil {
				log.Warn("telemetry setup failed; continuing without export", "error", err)
			}
			if flush != nil {
				defer func() { _ = flush(context.Background()) }()
			}
			opts.Metrics = metricsHandler

			if a := cfg.GetAdminAddr(); a != "" {
				var lc net.ListenConfig
				if opts.AdminListener, err = lc.Listen(ctx, "tcp", a); err != nil {
					return fmt.Errorf("operator: listen %s: %w", a, err)
				}
			}
			return operator.Run(ctx, opts)
		},
	}
	config.RegisterOperatorConfigFlags(c)
	return c
}
