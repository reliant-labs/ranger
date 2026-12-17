package loadsource

import (
	"time"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// A reporter's series: the windows one reporter (a task or one router
// incarnation) reported, oldest first as the store returns them.
type series struct {
	key string
	// task is the reporting task, for the rangelet source; empty for the
	// router source, whose reporters are routers.
	task    keyspace.TaskID
	reports []placed
}

// placed is one report positioned on the reader's timeline.
type placed struct {
	report           *sharedv1.LoadReport
	windowEnd        time.Time
	age              float64 // seconds since the database received it
	endAge, startAge float64 // seconds before now, once aligned
	duration         float64
}

// seriesBuilder groups reports by reporter in first-seen order.
type seriesBuilder struct {
	idx map[string]int
	out []series
}

// add files one report under reporter key, which is task (or empty, for a
// reporter that is not a task). A report without ranges data (nil) or with a
// non-positive window carries nothing and is skipped.
func (b *seriesBuilder) add(key string, task keyspace.TaskID, start, end time.Time, age time.Duration, r *sharedv1.LoadReport) {
	d := end.Sub(start).Seconds()
	if r == nil || d <= 0 {
		return
	}
	if b.idx == nil {
		b.idx = map[string]int{}
	}
	i, ok := b.idx[key]
	if !ok {
		i = len(b.out)
		b.idx[key] = i
		b.out = append(b.out, series{key: key, task: task})
	}
	b.out[i].reports = append(b.out[i].reports, placed{report: r, windowEnd: end, age: age.Seconds(), duration: d})
}

func (b *seriesBuilder) series() []series { return b.out }

// sumWindow sums the reporters' series over the trailing window and returns
// the load per reported range (see the algorithm below). It is shared by the
// rangelet source (one reporter per task) and the router source (one per
// router incarnation): reporters add, so the load of a range is what every
// reporter measured on it.
//
// Every reporter (a task, for the rangelet source; a router incarnation, for
// the router source) reports one window per interval, so the store holds a
// series of reports per reporter, each taken to have been uniform over its duration.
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
func sumWindow(all []series, window time.Duration) []keyspace.RangeLoad {
	for _, s := range all {
		ps := s.reports
		base := ps[0].windowEnd
		// Align against a report-local origin to avoid losing precision in
		// large epoch timestamps. Pick the latest age implied by any receipt:
		// every report must have ended no later than it reached the database.
		var baseAge float64
		for _, p := range ps {
			baseAge = max(baseAge, p.age+p.windowEnd.Sub(base).Seconds())
		}
		for i := range ps {
			end := max(baseAge-ps[i].windowEnd.Sub(base).Seconds(), 0)
			ps[i].endAge, ps[i].startAge = end, end+ps[i].duration
		}
	}

	// The common anchor: the oldest of the reporters' newest-report ends, no
	// further back than the window.
	var anchor float64
	for _, s := range all {
		ps := s.reports
		newest := ps[0].endAge
		for _, p := range ps[1:] {
			newest = min(newest, p.endAge)
		}
		anchor = max(anchor, newest)
	}
	anchor = min(anchor, window.Seconds())
	var history float64
	for _, s := range all {
		for _, p := range s.reports {
			history = max(history, p.startAge-anchor)
		}
	}
	d := min(window.Seconds(), history)
	if !(d > 0) {
		return nil
	}

	var out []keyspace.RangeLoad
	for _, s := range all {
		for _, p := range s.reports {
			lo, hi := max(p.endAge, anchor), min(p.startAge, anchor+d)
			if hi <= lo {
				continue
			}
			frac := (hi - lo) / p.duration
			for _, rl := range keyspace.LoadFromProto(p.report) {
				out = append(out, keyspace.RangeLoad{Range: rl.Range, Load: rl.Load * frac / d, Samples: rl.Samples * frac, Task: s.task})
			}
		}
	}
	return out
}
