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

// Load returns the live tasks' load over the window: Load as a per-second
// rate per reported range, and Samples as the count of measurements behind
// that rate.
//
// Every task reports one window per heartbeat, so the store holds a series
// of reports per task, each taken to have been uniform over its duration.
// Reports are placed on the database's clock, so clock skew between tasks
// does not matter, but not at their receipt time: a heartbeat's delivery
// latency varies (a busy task, a slow write), and placing a report where it
// arrived shifts it by that jitter, which at a window's edges adds or cuts
// load in proportion to jitter/window — 5-10% per task per round at a 1s
// window and 50-100ms of jitter, an error no sample count accounts for.
// Instead each task's clock is mapped onto the database's by its fastest
// delivery: offset = min over its reports of (receipt time - WindowEnd), and
// a report ends at WindowEnd + offset. Its spacing then follows the task's
// own clock exactly, and the remaining error is the jitter of the fastest
// heartbeat, not of each one.
//
// All tasks share ONE window [anchor, anchor+D] ago-wise: the anchor is the
// oldest of the tasks' newest-report ends, so every task has data up to it
// and none is cut short. Heartbeats are not synchronized, and anchoring each
// task at its own newest report would compare different time spans: when
// the rate varies within the window (a bursty generator, a starved runner),
// a task whose last heartbeat was a moment later sees a different rate than
// its neighbour at the same true load, a systematic bias the balancer would
// then "fix" every round. A common span is unbiased under rate variation.
// A task whose newest report is older than the window itself does not drag
// the anchor back further than that; it is covered only partially, so its
// load is undercounted until it reports again or is no longer live.
//
// Every range's load in the window is divided by ONE duration D, the window
// (or, for a job younger than it, the longest history any task has from the
// anchor), not by each task's own history: keys that moved during the window
// were reported by the old owner for part of it and by the new owner for the
// rest, and only a common divisor makes those parts add up to the keys' rate.
// The cost is that load whose reporter is gone — a task that left, whose
// reports are no longer read — is undercounted until the window has rolled
// past it.
//
// Samples stays a count, not a rate: the clipped fraction of each report's
// measurements, (overlap)/(report duration) of its Samples, with no division
// by D. A balancer comparing a range's rate against its sampling noise needs
// how many measurements the window really holds. A report from an older SDK
// has Samples 0 and contributes 0 (unknown).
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
		byTask[r.TaskID] = append(byTask[r.TaskID], placed{r: r, duration: d})
	}
	for _, ps := range byTask {
		base := ps[0].r.WindowEnd
		// Align against a report-local origin to avoid losing precision in
		// large epoch timestamps. Pick the latest age implied by any receipt:
		// every report must have ended no later than it reached the database.
		var baseAge float64
		for _, p := range ps {
			baseAge = max(baseAge, p.r.Age.Seconds()+p.r.WindowEnd.Sub(base).Seconds())
		}
		for i := range ps {
			end := max(baseAge-ps[i].r.WindowEnd.Sub(base).Seconds(), 0)
			ps[i].endAge, ps[i].startAge = end, end+ps[i].duration
		}
	}

	// The common anchor: the oldest of the tasks' newest-report ends, no
	// further back than the window.
	var anchor float64
	for _, ps := range byTask {
		newest := ps[0].endAge
		for _, p := range ps[1:] {
			newest = min(newest, p.endAge)
		}
		anchor = max(anchor, newest)
	}
	anchor = min(anchor, s.window.Seconds())
	var history float64
	for _, ps := range byTask {
		for _, p := range ps {
			history = max(history, p.startAge-anchor)
		}
	}
	d := min(s.window.Seconds(), history)
	if !(d > 0) {
		return nil, nil
	}

	var out []keyspace.RangeLoad
	for _, task := range order {
		for _, p := range byTask[task] {
			lo, hi := max(p.endAge, anchor), min(p.startAge, anchor+d)
			if hi <= lo {
				continue
			}
			frac := (hi - lo) / p.duration
			for _, rl := range keyspace.LoadFromProto(p.r.Report) {
				out = append(out, keyspace.RangeLoad{Range: rl.Range, Load: rl.Load * frac / d, Samples: rl.Samples * frac})
			}
		}
	}
	return out, nil
}
