// Package loadsource turns whatever a job measures into the per-key-range
// load its balancer consumes. A job selects a source by name in
// JobSpec.load_source, with free-form parameters in load_source_params:
//
//   - "rangelet" (the default): the per-range load reports live tasks send
//     with their heartbeats (table task_load_reports), summed over a window
//     (the job's rebalance_interval, or its `window` parameter).
//   - "router": the per-range load reports routers (an Envoy ext_proc, an SDK
//     client) send through LoadService.ReportLoad (table router_load_reports),
//     summed over a window and over reporters. For jobs whose servers run no
//     Rangelet, or whose proxies see the traffic.
//   - "prometheus": one PromQL value per task, spread over the task's ranges
//     in proportion to their key-space width. Coarser — it cannot find a hot
//     range — but needs nothing from the application.
//   - "none": no measurements; balancers then weigh every range by its width.
//
// Sources register themselves by name from this package's init functions.
package loadsource

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Default is the source a job gets when JobSpec.load_source is empty.
const Default = "rangelet"

// ErrUnknown is returned for a source name nothing registered.
var ErrUnknown = errors.New("loadsource: unknown load source")

// Source measures the load of one job.
type Source interface {
	// Load returns the job's measured load per key range. tasks are the
	// job's live tasks (draining ones included: they still serve); prev is
	// the job's latest assignment, nil before the first. An empty result
	// means "no measurements". Ranges may overlap; loads over the same keys
	// add (balancer.Input.Load).
	Load(ctx context.Context, job store.Job, tasks []store.Task, prev *keyspace.Assignment) ([]keyspace.RangeLoad, error)
}

// Timeouter is implemented by a Source that bounds its own calls. Spec
// validation uses it to refuse a timeout that could outlast the assigner's
// lease (see jobspec.Validate).
type Timeouter interface {
	// Timeout is the longest one Load call may take.
	Timeout() time.Duration
}

// Store is the part of the store the sources read.
type Store interface {
	ListLoadReports(ctx context.Context, jobID string, within time.Duration) ([]store.LoadReport, error)
	ListRouterLoadReports(ctx context.Context, jobID string, within time.Duration) ([]store.RouterLoadReport, error)
}

// Env is what a source may use besides its parameters. A Factory must not do
// I/O: Validate builds sources with the server's Env to check a JobSpec.
type Env struct {
	// Store serves the rangelet and router sources' load reports.
	Store Store
	// HTTPClient carries the prometheus source's queries.
	HTTPClient *http.Client
	// PrometheusURL is the server-wide default Prometheus base URL.
	PrometheusURL string
	// PrometheusAllowedHosts is a comma-separated list of extra hosts
	// ("host" or "host:port") a job's prometheus "url" parameter may name
	// besides the host of PrometheusURL. Without it a job could aim the
	// control plane's HTTP client at any address it can reach.
	PrometheusAllowedHosts string
	// MaxReportAge is how old a rangelet or router load report may be and still count.
	MaxReportAge time.Duration
	// LoadWindow is the rangelet and router sources' default window for this job: the
	// assigner sets it to the job's effective rebalance_interval. Zero means
	// DefaultLoadWindow.
	LoadWindow time.Duration
}

// Factory builds a source from its parameters. It must reject unknown
// parameter names so a typo fails at CreateJob/UpdateJob time.
type Factory func(p Params, env Env) (Source, error)

var (
	mu        sync.RWMutex
	factories = map[string]Factory{}
)

// Register makes a source available by name. It panics on a duplicate name.
func Register(name string, f Factory) {
	mu.Lock()
	defer mu.Unlock()
	if _, dup := factories[name]; dup {
		panic(fmt.Sprintf("loadsource: %q registered twice", name))
	}
	factories[name] = f
}

// New builds the named source ("" means Default).
func New(name string, p Params, env Env) (Source, error) {
	if name == "" {
		name = Default
	}
	mu.RLock()
	f, ok := factories[name]
	mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w %q (known: %v)", ErrUnknown, name, Names())
	}
	src, err := f(p, env)
	if err != nil {
		return nil, fmt.Errorf("load source %q: %w", name, err)
	}
	return src, nil
}

// Validate reports whether a job may use the named source with params p on
// a server with env.
func Validate(name string, p Params, env Env) error {
	_, err := New(name, p, env)
	return err
}

// Names lists the registered sources, sorted.
func Names() []string {
	mu.RLock()
	defer mu.RUnlock()
	out := make([]string, 0, len(factories))
	for n := range factories {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Params are a source's free-form parameters, decoded from
// JobSpec.load_source_params (a google.protobuf.Struct): numbers arrive as
// float64, booleans as bool, strings as string.
type Params map[string]any

// String returns p[key] as a string, or def when absent. A present value of
// another type is an error.
func (p Params) String(key, def string) (string, error) {
	v, ok := p[key]
	if !ok {
		return def, nil
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("parameter %q: want a string, got %T", key, v)
	}
	return s, nil
}

// Duration returns p[key], a Go duration string ("30s"), or def when absent.
func (p Params) Duration(key string, def time.Duration) (time.Duration, error) {
	s, err := p.String(key, "")
	if err != nil || s == "" {
		return def, err
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("parameter %q: %w", key, err)
	}
	return d, nil
}

// Check returns an error naming any key of p not in known.
func (p Params) Check(known ...string) error {
	for k := range p {
		found := false
		for _, kn := range known {
			if k == kn {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("unknown parameter %q (known: %v)", k, known)
		}
	}
	return nil
}
