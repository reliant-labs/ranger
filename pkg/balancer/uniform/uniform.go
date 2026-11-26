// Package uniform is the "uniform" balancer: an equal-width split of the key
// space, blind to load. It is the baseline weighted-move is measured against
// and a sensible first assignment for a new job.
//
// With no previous assignment it cuts the key space into
// len(tasks)*ranges_per_task equal ranges and deals them round-robin over the
// tasks sorted by ID (each range also goes to the next MinReplicas-1 tasks).
// With a previous assignment it only repairs: replicas on tasks that left are
// replaced by the task holding the least key space, and replica counts are
// forced into bounds. RangeAssignment boundaries never change after bootstrap, and a
// task that joins later gets ranges only as others leave; that is the
// baseline's defining limitation.
package uniform

import (
	"fmt"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Name is the registered balancer name.
const Name = "uniform"

// DefaultRangesPerTask is ranges_per_task when unset: enough ranges that a
// task leaving spreads its keys over several others, few enough to stay
// cheap to publish.
const DefaultRangesPerTask = 8

func init() { balancer.Register(Name, New) }

// Balancer implements balancer.Balancer.
type Balancer struct {
	rangesPerTask int
	maxTotal      int
}

// New is the balancer.Factory. Parameters: ranges_per_task (default 8, at
// most balancer.MaxRangesPerTask) and max_total_ranges (default
// balancer.DefaultMaxTotalRanges, at most keyspace.MaxWireRanges), which caps
// the bootstrap assignment's ranges however many tasks there are.
func New(p balancer.Params) (balancer.Balancer, error) {
	if err := balancer.CheckParams(Name, p, "ranges_per_task", "max_total_ranges"); err != nil {
		return nil, err
	}
	n, err := p.Int("ranges_per_task", DefaultRangesPerTask)
	if err != nil {
		return nil, err
	}
	if n < 1 || n > balancer.MaxRangesPerTask {
		return nil, fmt.Errorf("balancer %q: ranges_per_task must be in [1, %d], got %d", Name, balancer.MaxRangesPerTask, n)
	}
	total, err := p.Int("max_total_ranges", balancer.DefaultMaxTotalRanges)
	if err != nil {
		return nil, err
	}
	if total < 1 || total > keyspace.MaxWireRanges {
		return nil, fmt.Errorf("balancer %q: max_total_ranges must be in [1, %d], got %d", Name, keyspace.MaxWireRanges, total)
	}
	return &Balancer{rangesPerTask: n, maxTotal: total}, nil
}

// Name implements balancer.Balancer.
func (*Balancer) Name() string { return Name }

// Balance implements balancer.Balancer.
func (b *Balancer) Balance(in balancer.Input) (balancer.Result, error) {
	if err := balancer.CheckInput(in); err != nil {
		return balancer.Result{}, err
	}
	tasks := balancer.SortedTasks(in.Tasks)
	lo, hi := balancer.ReplicaBounds(in)
	prof := balancer.NewLoadProfile(in.Load)

	var (
		ranges []keyspace.RangeAssignment
		reason string
	)
	if in.Previous == nil || len(in.Previous.Ranges) == 0 {
		ranges = b.bootstrap(tasks, lo)
		reason = "bootstrap: equal split"
	} else {
		ranges = repair(in.Previous, tasks, lo, hi)
		reason = "repair"
	}
	next, err := balancer.NewAssignment(in.Previous, tasks, ranges)
	if err != nil {
		return balancer.Result{}, err
	}
	balancer.FillStats(next, tasks, prof, Name, reason)
	changed := !balancer.SameAssignment(in.Previous, next)
	if !changed {
		next.Stats.Reason = "unchanged"
	}
	return balancer.Result{Assignment: next, Changed: changed}, nil
}

func (b *Balancer) bootstrap(tasks []keyspace.Task, replicas int) []keyspace.RangeAssignment {
	starts := balancer.EvenStarts(max(balancer.RangeLimit(b.rangesPerTask, len(tasks), b.maxTotal), 1))
	ranges := make([]keyspace.RangeAssignment, len(starts))
	for i, start := range starts {
		reps := make([]keyspace.Replica, replicas)
		for k := range reps {
			reps[k] = keyspace.Replica{Task: tasks[(i+k)%len(tasks)].ID}
		}
		ranges[i] = keyspace.RangeAssignment{Start: start, Replicas: reps}
	}
	return ranges
}

// repair keeps prev's boundaries and replicas, replacing departed replicas
// and fixing replica counts. "Least loaded" is by key-space width held,
// since uniform is load-blind.
func repair(prev *keyspace.Assignment, tasks []keyspace.Task, lo, hi int) []keyspace.RangeAssignment {
	idx := make(map[keyspace.TaskID]int, len(tasks))
	for i, t := range tasks {
		idx[t.ID] = i
	}
	ranges := balancer.RangeBounds(prev.Ranges)
	held := make([]uint64, len(tasks)) // keys held; may exceed 2^63 only with absurd replica counts, still < 2^64 for any real job
	out := make([]keyspace.RangeAssignment, len(prev.Ranges))
	for i, s := range prev.Ranges {
		reps := make([]keyspace.Replica, 0, len(s.Replicas))
		for _, r := range s.Replicas {
			if t, ok := idx[r.Task]; ok {
				reps = append(reps, r)
				held[t] += ranges[i].Width()
			}
		}
		out[i] = keyspace.RangeAssignment{Start: s.Start, Replicas: reps}
	}
	for i := range out {
		w := ranges[i].Width()
		reps := out[i].Replicas
		for len(reps) > hi {
			// Drop the replica on the task holding the most.
			worst := 0
			for k := 1; k < len(reps); k++ {
				a, b := idx[reps[k].Task], idx[reps[worst].Task]
				if held[a] > held[b] || (held[a] == held[b] && a > b) {
					worst = k
				}
			}
			held[idx[reps[worst].Task]] -= w
			reps = append(reps[:worst], reps[worst+1:]...)
		}
		for len(reps) < lo {
			best := -1
			for t := range tasks {
				if hasTask(reps, tasks[t].ID) {
					continue
				}
				if best < 0 || held[t] < held[best] {
					best = t
				}
			}
			held[best] += w
			reps = append(reps, keyspace.Replica{Task: tasks[best].ID})
		}
		out[i].Replicas = reps
	}
	return out
}

func hasTask(reps []keyspace.Replica, id keyspace.TaskID) bool {
	for _, r := range reps {
		if r.Task == id {
			return true
		}
	}
	return false
}
