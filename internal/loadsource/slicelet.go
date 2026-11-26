package loadsource

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func init() { Register("slicelet", newSlicelet) }

const (
	// defaultMaxReportAge applies when Env.MaxReportAge is not positive.
	defaultMaxReportAge = 5 * time.Minute
	// DefaultLoadWindow is the slicelet source's window when neither the
	// job's `window` parameter nor Env.LoadWindow sets one.
	DefaultLoadWindow = 60 * time.Second
	// MinLoadWindow is the shortest window the slicelet source accepts.
	MinLoadWindow = time.Second
	// paramWindow names the slicelet source's window parameter.
	paramWindow = "window"
)

// slicelet serves the per-slice load reports tasks send with their
// heartbeats, summed over a window.
type slicelet struct {
	store  Store
	maxAge time.Duration
	window time.Duration
}

func newSlicelet(p Params, env Env) (Source, error) {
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
	return &slicelet{store: env.Store, maxAge: maxAge, window: window}, nil
}

// LoadWindow is the window the slicelet source measures a job's load over:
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

// Load returns the live tasks' load over the window, as a per-second rate
// per reported range.
//
// Every task reports one window per heartbeat, so the store holds a series
// of reports per task. Each report is placed in time by the database's
// clock (it ended Age ago and lasted WindowEnd-WindowStart; only durations of
// the task's own clock are used, so clock skew between tasks does not
// matter) and is taken to have been uniform over its duration. Per task, the
// window is anchored at the end of its newest report rather than at "now":
// heartbeats are not synchronized, and anchoring at now would cut up to one
// heartbeat of data from some tasks and not others — a bias of
// heartbeat/window per task, larger than the noise the window removes.
//
// Every range's load in the window is divided by ONE duration D, the window
// (or, for a job younger than it, the longest history any task has), not by
// each task's own history: keys that moved during the window were reported
// by the old owner for part of it and by the new owner for the rest, and only
// a common divisor makes those parts add up to the keys' rate. The cost is
// that load whose reporter is gone — a task that left, whose reports are no
// longer read — is undercounted until the window has rolled past it.
func (s *slicelet) Load(ctx context.Context, job store.Job, tasks []store.Task, _ *keyspace.Assignment) ([]keyspace.RangeLoad, error) {
	if s.store == nil {
		return nil, errors.New("slicelet load source: no store configured")
	}
	// A task's window ends at its newest report, normally less than a
	// heartbeat ago; twice the window covers it with room for a few missed
	// heartbeats without reading the whole retention.
	reports, err := s.store.ListLoadReports(ctx, job.ID, min(2*s.window, s.maxAge))
	if err != nil {
		return nil, fmt.Errorf("slicelet load source: list load reports of job %q: %w", job.ID, err)
	}
	live := make(map[string]struct{}, len(tasks))
	for _, t := range tasks {
		live[t.TaskID] = struct{}{}
	}

	type placed struct {
		r                *store.LoadReport
		endAge, startAge float64 // seconds before now
		duration         float64
	}
	byTask := map[string][]placed{}
	var order []string
	for i := range reports {
		r := &reports[i]
		if _, ok := live[r.TaskID]; !ok || r.Age >= s.maxAge || r.Report == nil {
			continue
		}
		d := r.WindowEnd.Sub(r.WindowStart).Seconds()
		if d <= 0 {
			continue
		}
		if _, seen := byTask[r.TaskID]; !seen {
			order = append(order, r.TaskID)
		}
		end := r.Age.Seconds()
		byTask[r.TaskID] = append(byTask[r.TaskID], placed{r: r, endAge: end, startAge: end + d, duration: d})
	}

	// Anchor and history length of every task; D is the common divisor.
	anchor := make(map[string]float64, len(byTask))
	var history float64
	for task, ps := range byTask {
		a, oldest := ps[0].endAge, ps[0].startAge
		for _, p := range ps[1:] {
			a, oldest = min(a, p.endAge), max(oldest, p.startAge)
		}
		anchor[task] = a
		history = max(history, oldest-a)
	}
	d := min(s.window.Seconds(), history)
	if !(d > 0) {
		return nil, nil
	}

	var out []keyspace.RangeLoad
	for _, task := range order {
		a := anchor[task]
		for _, p := range byTask[task] {
			lo, hi := max(p.endAge, a), min(p.startAge, a+d)
			if hi <= lo {
				continue
			}
			scale := (hi - lo) / p.duration / d
			for _, rl := range keyspace.LoadFromProto(p.r.Report) {
				out = append(out, keyspace.RangeLoad{Range: rl.Range, Load: rl.Load * scale})
			}
		}
	}
	return out, nil
}
