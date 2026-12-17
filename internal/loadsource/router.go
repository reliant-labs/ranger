package loadsource

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func init() { Register("router", newRouter) }

const (
	// DefaultReporterTTL is how long a router incarnation counts after its
	// newest report when the job's `reporter_ttl` parameter does not say:
	// three of the default 5s report intervals.
	DefaultReporterTTL = 15 * time.Second
	// MinReporterTTL is the shortest reporter_ttl the router source accepts;
	// a shorter one would drop a router for one late report.
	MinReporterTTL = 2 * time.Second
	// paramReporterTTL names the router source's liveness parameter.
	paramReporterTTL = "reporter_ttl"
)

// router serves the per-range load reports routers (an Envoy ext_proc, an SDK
// client) send through LoadService.ReportLoad, summed over a window and over
// reporters.
type router struct {
	store  Store
	maxAge time.Duration
	window time.Duration
	ttl    time.Duration
}

func newRouter(p Params, env Env) (Source, error) {
	if err := p.Check(paramWindow, paramReporterTTL); err != nil {
		return nil, err
	}
	maxAge := env.MaxReportAge
	if maxAge <= 0 {
		maxAge = defaultMaxReportAge
	}
	window, err := LoadWindow(p, env.LoadWindow, maxAge)
	if err != nil {
		return nil, err
	}
	ttl, err := p.Duration(paramReporterTTL, DefaultReporterTTL)
	if err != nil {
		return nil, err
	}
	if _, set := p[paramReporterTTL]; set && (ttl < MinReporterTTL || ttl > maxAge) {
		return nil, fmt.Errorf("parameter %q: %v must be between %v and the server's load_report_max_age %v", paramReporterTTL, ttl, MinReporterTTL, maxAge)
	}
	// An unset TTL on a server whose retention is shorter than the default
	// must not exceed what is stored.
	ttl = min(ttl, maxAge)
	return &router{store: env.Store, maxAge: maxAge, window: window, ttl: ttl}, nil
}

// Load returns the load routers reported over the window, summed over
// reporters: every router sees a share of the traffic, and the load of a
// range is what each of them routed to it.
//
// The window algorithm is the rangelet source's, unchanged (sumWindow): each
// reporter's clock is aligned to the database's by its fastest delivery, all
// reporters share one window anchor and one divisor. A reporter here is one
// router incarnation (reporter_id plus incarnation), and what differs is
// liveness. A router is not a task, so there is no membership to consult: an
// incarnation counts while its newest report is younger than reporter_ttl.
// A restarted proxy's old incarnation therefore stops holding the anchor back
// within seconds of its last report instead of after the whole window, and
// a proxy that is gone from the job is dropped by the same rule. Reports
// describe the ranges of whatever generation the router held, not the ranges
// a task owns; they may overlap and the balancers add them
// (balancer.Input.Load).
func (s *router) Load(ctx context.Context, job store.Job, _ []store.Task, _ *keyspace.Assignment) ([]keyspace.RangeLoad, error) {
	if s.store == nil {
		return nil, errors.New("router load source: no store configured")
	}
	reports, err := s.store.ListRouterLoadReports(ctx, job.ID, min(max(2*s.window, s.ttl), s.maxAge))
	if err != nil {
		return nil, fmt.Errorf("router load source: list router load reports of job %q: %w", job.ID, err)
	}
	// Liveness: the age of each incarnation's newest report. Reports arrive
	// ordered by reporter, incarnation and window, but nothing here relies
	// on it.
	newest := map[string]time.Duration{}
	for i := range reports {
		k := reporterKey(&reports[i])
		if a, ok := newest[k]; !ok || reports[i].Age < a {
			newest[k] = reports[i].Age
		}
	}
	var b seriesBuilder
	for i := range reports {
		r := &reports[i]
		if r.Age >= s.maxAge || newest[reporterKey(r)] >= s.ttl {
			continue
		}
		b.add(reporterKey(r), "", r.WindowStart, r.WindowEnd, r.Age, r.Report)
	}
	return sumWindow(b.series(), s.window), nil
}

// reporterKey names one router process. The NUL cannot appear in either part
// of a valid pair of identifiers a router sends in practice, and a collision
// would only merge two series of the same job.
func reporterKey(r *store.RouterLoadReport) string { return r.ReporterID + "\x00" + r.Incarnation }
