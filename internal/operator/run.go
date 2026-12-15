package operator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"

	"github.com/reliant-labs/forge/pkg/observe"

	"github.com/reliant-labs/ranger/gen/services/apikeys/v1/apikeysv1connect"
	"github.com/reliant-labs/ranger/gen/services/jobs/v1/jobsv1connect"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

const (
	// MinResyncInterval bounds Options.ResyncInterval: each resync is a
	// handful of Ranger calls per RangerJob, so a shorter interval is a
	// self-inflicted load test.
	MinResyncInterval = 5 * time.Second

	// rangerHTTPTimeout is the backstop on one Ranger HTTP exchange; the
	// reconciler's own per-call deadline (10 s) normally fires first.
	rangerHTTPTimeout = 30 * time.Second
	// rangerReadMax bounds one Ranger response. GetJobStatus lists every task
	// of a job, so Connect's 4 MiB default is too small for a big job; the
	// operator is a trusted, authenticated reader of its own control plane.
	rangerReadMax = 16 << 20
)

// Options configures Run. It mirrors config.OperatorConfig (the typed config
// behind `ranger operator`), so this package does not import the config
// package.
type Options struct {
	// RangerURL is the control plane the operator calls; APIKey is its admin
	// key (never logged). AdvertiseURL is written into credential Secrets as
	// RANGER_URL; empty means RangerURL.
	RangerURL    string
	APIKey       string
	AdvertiseURL string

	// Namespaces is a comma-separated list of namespaces to watch, or "*" for
	// all of them; empty means LeaseNamespace.
	Namespaces string

	LeaderElect    bool
	LeaseName      string
	LeaseNamespace string
	// Identity names this replica in the Lease (the pod name).
	Identity string

	ResyncInterval            time.Duration
	Workers                   int
	AllowJobNamespaceOverride bool

	// Kubeconfig is a development-only kubeconfig path; empty means the
	// in-cluster ServiceAccount.
	Kubeconfig string

	// AdminListener serves /healthz, /readyz and, with Metrics, /metrics; nil
	// serves no admin endpoint.
	AdminListener net.Listener
	Metrics       http.Handler

	Logger *slog.Logger

	// Client replaces the Kubernetes client built from Kubeconfig or the
	// in-cluster ServiceAccount, and HTTPClient the one that calls Ranger.
	// Both are for tests.
	Client     dynamic.Interface
	HTTPClient *http.Client
}

// resolved is Options after validation.
type resolved struct {
	Options
	watch []string // namespaces; [""] is all
}

// validate checks every setting and returns the resolved namespaces. Every
// refusal says which flag to fix: an operator that starts with a bad setting
// and fails later is much harder to debug than one that will not start.
func (o Options) validate() (resolved, error) {
	r := resolved{Options: o}
	u, err := url.Parse(o.RangerURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return r, fmt.Errorf("operator: --ranger %q must be an http:// or https:// URL", o.RangerURL)
	}
	if o.APIKey == "" {
		return r, errors.New("operator: RANGER_API_KEY (an admin key) is required")
	}
	if o.AdvertiseURL != "" {
		if a, err := url.Parse(o.AdvertiseURL); err != nil || (a.Scheme != "http" && a.Scheme != "https") || a.Host == "" {
			return r, fmt.Errorf("operator: --advertise-url %q must be an http:// or https:// URL", o.AdvertiseURL)
		}
	}
	if o.ResyncInterval < MinResyncInterval {
		return r, fmt.Errorf("operator: --resync-interval %s is below the %s minimum", o.ResyncInterval, MinResyncInterval)
	}
	if o.Workers < MinWorkers || o.Workers > MaxWorkers {
		return r, fmt.Errorf("operator: --workers %d must be between %d and %d", o.Workers, MinWorkers, MaxWorkers)
	}
	if o.LeaderElect {
		if o.LeaseName == "" || o.Identity == "" {
			return r, errors.New("operator: leader election needs --lease-name and --identity (POD_NAME)")
		}
	}
	if (o.LeaderElect || strings.TrimSpace(o.Namespaces) == "") && o.LeaseNamespace == "" {
		return r, errors.New("operator: --lease-namespace (POD_NAMESPACE, from the downward API) is required for leader election and when --namespaces is empty")
	}
	if r.watch, err = parseNamespaces(o.Namespaces, o.LeaseNamespace); err != nil {
		return r, err
	}
	return r, nil
}

// parseNamespaces splits a --namespaces value. "*" is all namespaces and
// cannot be mixed with names; empty is fallback; every name must be a
// DNS-1123 label so a typo fails at startup instead of as a watch that never
// syncs.
func parseNamespaces(list, fallback string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	for _, ns := range strings.Split(list, ",") {
		ns = strings.TrimSpace(ns)
		if ns == "" || seen[ns] {
			continue
		}
		seen[ns] = true
		if ns == "*" {
			continue
		}
		if errs := validation.IsDNS1123Label(ns); len(errs) > 0 {
			return nil, fmt.Errorf("operator: --namespaces entry %q is not a namespace name: %s", ns, strings.Join(errs, "; "))
		}
		out = append(out, ns)
	}
	if seen["*"] {
		if len(seen) > 1 {
			return nil, errors.New(`operator: --namespaces "*" cannot be combined with namespace names`)
		}
		return []string{""}, nil
	}
	if len(out) == 0 {
		return []string{fallback}, nil
	}
	return out, nil
}

// warnInsecureKey warns when the admin key would cross plain http to a host
// that is not the local machine or cluster-internal. Inside a cluster that is
// the usual shape (a Service name), so it is a warning, as for the SDK.
func warnInsecureKey(log *slog.Logger, target string) {
	u, err := url.Parse(target)
	if err != nil || u.Scheme != "http" {
		return
	}
	host := u.Hostname()
	if host == "localhost" {
		return
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return
	}
	log.Warn("sending the admin API key over plain http to a non-loopback host; use an https:// --ranger URL unless the path is inside a trusted network", "ranger", target)
}

// rangerClients builds the Connect clients for Ranger's public API,
// authenticated with the admin key in the X-API-Key header.
func rangerClients(o resolved) (jobsv1connect.JobsServiceClient, apikeysv1connect.APIKeysServiceClient) {
	hc := o.HTTPClient
	if hc == nil {
		hc = observe.NewHTTPClient(observe.HTTPClientOptions{Timeout: rangerHTTPTimeout})
	}
	key := o.APIKey
	auth := func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			if info, ok := connect.CallInfoForClientContext(ctx); ok {
				info.RequestHeader().Set(rangerclient.APIKeyHeader, key)
			}
			return next(ctx, spec)
		}
	}
	c := connect.NewClient(connecthttp.NewTransport(hc, o.RangerURL, connecthttp.WithReadMaxBytes(rangerReadMax)), auth)
	return jobsv1connect.NewJobsServiceClient(c), apikeysv1connect.NewAPIKeysServiceClient(c)
}

// Run is `ranger operator`: it serves the admin endpoints, takes the
// leader-election Lease (when enabled) and reconciles RangerJobs until ctx
// ends. It returns nil on a requested shutdown and an error when it cannot
// start or has lost the Lease (ErrLeadershipLost; the process should exit and
// be restarted by Kubernetes as a follower).
func Run(ctx context.Context, opts Options) error {
	o, err := opts.validate()
	if err != nil {
		return err
	}
	log := o.Logger
	if log == nil {
		log = slog.Default()
	}
	warnInsecureKey(log, o.RangerURL)

	client := o.Client
	if client == nil {
		cfg, err := RESTConfig(o.Kubeconfig)
		if err != nil {
			return err
		}
		if client, err = NewDynamicClient(cfg); err != nil {
			return err
		}
	}
	jobs, keys := rangerClients(o)
	recorder, stopEvents := NewEventRecorder(client)
	defer stopEvents()

	ctrl, err := NewController(ControllerConfig{Client: client, Namespaces: o.watch, Workers: o.Workers, Logger: log})
	if err != nil {
		return err
	}
	advertise := o.AdvertiseURL
	if advertise == "" {
		advertise = o.RangerURL
	}
	rec, err := NewReconciler(Deps{
		Jobs:                      jobs,
		APIKeys:                   keys,
		Dynamic:                   client,
		RangerJobs:                ctrl.RangerJobs,
		Secrets:                   ctrl.Secrets,
		Recorder:                  recorder,
		AdvertiseURL:              advertise,
		AllowJobNamespaceOverride: o.AllowJobNamespaceOverride,
		ResyncInterval:            o.ResyncInterval,
		Logger:                    log,
	})
	if err != nil {
		return err
	}

	// A replica that is not leading is ready: it has nothing to do, and a
	// rollout must not wait on a follower that will not sync caches.
	var leading atomic.Bool
	ready := func() (bool, string) {
		if o.LeaderElect && !leading.Load() {
			return true, ""
		}
		if ctrl.Ready() {
			return true, ""
		}
		return false, "waiting for the Kubernetes caches to sync"
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	adminErr := make(chan error, 1)
	if o.AdminListener != nil {
		go func() {
			err := serveAdmin(ctx, o.AdminListener, AdminHandler(ready, o.Metrics))
			if err != nil {
				cancel() // probes and metrics are gone: let Kubernetes restart us
			}
			adminErr <- err
		}()
		log.InfoContext(ctx, "admin endpoint listening", "addr", o.AdminListener.Addr().String())
	} else {
		adminErr <- nil
	}

	work := func(ctx context.Context) error {
		leading.Store(true)
		defer leading.Store(false)
		return ctrl.Run(ctx, rec.Reconcile)
	}
	var runErr error
	if o.LeaderElect {
		var e *Elector
		e, err = NewElector(ElectorConfig{
			Client: client, Namespace: o.LeaseNamespace, Name: o.LeaseName, Identity: o.Identity, Logger: log,
		})
		if err != nil {
			return err
		}
		runErr = e.Run(ctx, work)
	} else {
		log.WarnContext(ctx, "leader election is off: run exactly one replica")
		runErr = work(ctx)
	}
	cancel()
	if err := <-adminErr; err != nil && runErr == nil {
		runErr = fmt.Errorf("operator: admin endpoint: %w", err)
	}
	return runErr
}
