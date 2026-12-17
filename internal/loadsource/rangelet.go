package loadsource

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func init() { Register("rangelet", newRangelet) }

const (
	// defaultMaxReportAge applies when Env.MaxReportAge is not positive.
	defaultMaxReportAge = 5 * time.Minute
	// DefaultLoadWindow is the rangelet source's window when neither the
	// job's `window` parameter nor Env.LoadWindow sets one.
	DefaultLoadWindow = 60 * time.Second
	// MinLoadWindow is the shortest window the rangelet source accepts.
	MinLoadWindow = time.Second
	// paramWindow names the rangelet source's window parameter.
	paramWindow = "window"
)

// rangelet serves the per-range load reports tasks send with their
// heartbeats, summed over a window.
type rangelet struct {
	store  Store
	maxAge time.Duration
	window time.Duration
}

func newRangelet(p Params, env Env) (Source, error) {
	if err := p.Check(paramWindow); err != nil {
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
	return &rangelet{store: env.Store, maxAge: maxAge, window: window}, nil
}

// LoadWindow is the window the rangelet source measures a job's load over:
// its `window` parameter (a duration string) when set, which must lie in
// [MinLoadWindow, maxAge]; otherwise def — the job's rebalance interval, as
// the assigner passes it — clamped into that range, or DefaultLoadWindow when
// def is not positive. Reports older than maxAge are pruned, so a longer
// window would have nothing to read.
func LoadWindow(p Params, def, maxAge time.Duration) (time.Duration, error) {
	w, err := p.Duration(paramWindow, 0)
	if err != nil {
		return 0, err
	}
	if _, set := p[paramWindow]; set {
		if w < MinLoadWindow || w > maxAge {
			return 0, fmt.Errorf("parameter %q: %v must be between %v and the server's load_report_max_age %v", paramWindow, w, MinLoadWindow, maxAge)
		}
		return w, nil
	}
	if def <= 0 {
		def = DefaultLoadWindow
	}
	return min(max(def, MinLoadWindow), maxAge), nil
}

// Load returns the live tasks' load over the window: Load as a per-second
// rate per reported range, and Samples as the count of measurements behind
// that rate. Every live task reports one window per heartbeat; sumWindow
// (window.go) explains how the series of reports is placed and summed.
func (s *rangelet) Load(ctx context.Context, job store.Job, tasks []store.Task, _ *keyspace.Assignment) ([]keyspace.RangeLoad, error) {
	if s.store == nil {
		return nil, errors.New("rangelet load source: no store configured")
	}
	// A task's window ends at its newest report, normally less than a
	// heartbeat ago; twice the window covers it with room for a few missed
	// heartbeats without reading the whole retention.
	reports, err := s.store.ListLoadReports(ctx, job.ID, min(2*s.window, s.maxAge))
	if err != nil {
		return nil, fmt.Errorf("rangelet load source: list load reports of job %q: %w", job.ID, err)
	}
	live := make(map[string]struct{}, len(tasks))
	for _, t := range tasks {
		live[t.TaskID] = struct{}{}
	}
	var b seriesBuilder
	for i := range reports {
		r := &reports[i]
		if _, ok := live[r.TaskID]; !ok || r.Age >= s.maxAge {
			continue
		}
		b.add(r.TaskID, keyspace.TaskID(r.TaskID), r.WindowStart, r.WindowEnd, r.Age, r.Report)
	}
	return sumWindow(b.series(), s.window), nil
}
