package balancer

import (
	"fmt"
	"math"
	"math/bits"
	"sort"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// SortedTasks returns a copy of tasks ordered by ID. Balancers index tasks by
// their position in this order so their output never depends on the order the
// caller listed them in.
func SortedTasks(tasks []keyspace.Task) []keyspace.Task {
	out := append([]keyspace.Task(nil), tasks...)
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// CheckInput validates the parts of an Input every balancer relies on: at
// least one task, unique non-empty task IDs, and sane replica bounds. It does
// not reject a task's Capacity: Task.EffectiveCapacity maps zero, negative,
// non-finite and out-of-range capacities to a usable value, so a bad capacity
// means "unknown, count it as 1" in every balancer rather than an error. Load
// is likewise sanitized by NewLoadProfile.
func CheckInput(in Input) error {
	if len(in.Tasks) == 0 {
		return fmt.Errorf("balancer: no tasks")
	}
	seen := make(map[keyspace.TaskID]struct{}, len(in.Tasks))
	for _, t := range in.Tasks {
		if t.ID == "" {
			return fmt.Errorf("balancer: task with empty ID")
		}
		if _, dup := seen[t.ID]; dup {
			return fmt.Errorf("balancer: duplicate task %q", t.ID)
		}
		seen[t.ID] = struct{}{}
	}
	if in.MinReplicas < 1 || in.MaxReplicas < in.MinReplicas {
		return fmt.Errorf("balancer: replica bounds [%d, %d] invalid: need 1 <= min <= max", in.MinReplicas, in.MaxReplicas)
	}
	if in.Previous != nil && len(in.Previous.Ranges) > 0 {
		if err := in.Previous.Validate(); err != nil {
			return fmt.Errorf("balancer: previous assignment: %w", err)
		}
	}
	return nil
}

// ReplicaBounds returns the replica bounds a balancer can actually honour
// with len(in.Tasks) tasks: min(MinReplicas, n) and min(MaxReplicas, n).
func ReplicaBounds(in Input) (lo, hi int) {
	n := len(in.Tasks)
	return min(in.MinReplicas, n), min(in.MaxReplicas, n)
}

// EvenStarts returns the starts of n equal-width ranges of the key space
// (the last range absorbs the rounding remainder). n must be in
// [1, keyspace.Size).
func EvenStarts(n int) []uint64 {
	out := make([]uint64, n)
	for i := range out {
		// floor(i * Size / n) without overflowing 64 bits.
		hi, lo := bits.Mul64(uint64(i), keyspace.Size)
		out[i], _ = bits.Div64(hi, lo, uint64(n))
	}
	return out
}

// TasksOf builds an assignment's Tasks map: exactly the tasks the ranges
// reference, taken from tasks. A range naming a task not in tasks is an error.
func TasksOf(tasks []keyspace.Task, ranges []keyspace.RangeAssignment) (map[keyspace.TaskID]keyspace.Task, error) {
	byID := make(map[keyspace.TaskID]keyspace.Task, len(tasks))
	for _, t := range tasks {
		byID[t.ID] = t
	}
	out := make(map[keyspace.TaskID]keyspace.Task)
	for i, s := range ranges {
		for _, r := range s.Replicas {
			t, ok := byID[r.Task]
			if !ok {
				return nil, fmt.Errorf("balancer: range %d names task %q that is not eligible", i, r.Task)
			}
			out[r.Task] = t
		}
	}
	return out, nil
}

// AssignmentOf is NewAssignment for a caller that already built the Tasks map
// (exactly the tasks the ranges reference).
func AssignmentOf(prev *keyspace.Assignment, tasks map[keyspace.TaskID]keyspace.Task, ranges []keyspace.RangeAssignment) *keyspace.Assignment {
	a := &keyspace.Assignment{Tasks: tasks, Ranges: ranges}
	if prev != nil {
		a.JobID, a.Namespace, a.JobName, a.Generation = prev.JobID, prev.Namespace, prev.JobName, prev.Generation
	}
	return a
}

// NewAssignment assembles an assignment from ranges, filling its Tasks map
// from tasks and carrying the job identity and generation over from prev (nil
// for none), as Result.Assignment requires.
func NewAssignment(prev *keyspace.Assignment, tasks []keyspace.Task, ranges []keyspace.RangeAssignment) (*keyspace.Assignment, error) {
	m, err := TasksOf(tasks, ranges)
	if err != nil {
		return nil, err
	}
	return AssignmentOf(prev, m, ranges), nil
}

// SameAssignment reports whether next would be indistinguishable to clients
// from prev: identical range boundaries, identical replica sets (order
// ignored) and identical identity (incarnation, address, zone) for every task
// referenced. Capacity is not compared; it is not published.
func SameAssignment(prev, next *keyspace.Assignment) bool {
	if prev == nil || next == nil {
		return prev == next
	}
	if len(prev.Ranges) != len(next.Ranges) || len(prev.Tasks) != len(next.Tasks) {
		return false
	}
	for i, ps := range prev.Ranges {
		ns := next.Ranges[i]
		if ps.Start != ns.Start || len(ps.Replicas) != len(ns.Replicas) {
			return false
		}
		for _, r := range ps.Replicas {
			if !ns.HasTask(r.Task) {
				return false
			}
		}
	}
	for id, pt := range prev.Tasks {
		nt, ok := next.Tasks[id]
		if !ok || pt.Incarnation != nt.Incarnation || pt.Address != nt.Address || pt.Zone != nt.Zone {
			return false
		}
	}
	return true
}

// Unchanged builds the Result for "the previous assignment stands": a clone
// of prev with its task table refreshed from tasks (so a task that restarted
// under the same ID is described correctly) and fresh stats.
func Unchanged(prev *keyspace.Assignment, tasks []keyspace.Task, p *LoadProfile, name, reason string) (Result, error) {
	a, err := unchangedClone(prev, tasks)
	if err != nil {
		return Result{}, err
	}
	FillStats(a, tasks, p, name, reason)
	return Result{Assignment: a}, nil
}

// UnchangedWithImbalance is Unchanged for a balancer that already knows the
// imbalance of prev under p.
func UnchangedWithImbalance(prev *keyspace.Assignment, tasks []keyspace.Task, imbalance float64, p *LoadProfile, name, reason string) (Result, error) {
	a, err := unchangedClone(prev, tasks)
	if err != nil {
		return Result{}, err
	}
	SetStats(a, imbalance, p, name, reason)
	return Result{Assignment: a}, nil
}

func unchangedClone(prev *keyspace.Assignment, tasks []keyspace.Task) (*keyspace.Assignment, error) {
	a := prev.Clone()
	m, err := TasksOf(tasks, a.Ranges)
	if err != nil {
		return nil, err
	}
	a.Tasks = m
	return a, nil
}

// FillStats sets the stats a balancer owns on a: Imbalance and TotalLoad
// under load model p, Balancer and Reason.
func FillStats(a *keyspace.Assignment, tasks []keyspace.Task, p *LoadProfile, name, reason string) {
	SetStats(a, AssignmentImbalance(tasks, a, p), p, name, reason)
}

// SetStats is FillStats for a balancer that already knows the imbalance of a
// under p.
//
// Stats.Imbalance is the imbalance of a under the load the balancer saw:
// max/mean utilization over the eligible tasks, with measured load. When no
// load was measured (p.Measured() false; Stats.TotalLoad is 0) there is
// nothing to be imbalanced about, so it is 1, as the documentation of
// Imbalance promises for "no load at all" — not the width-proportional model
// imbalance, which is high for any assignment earlier rounds tuned to uneven
// load and would make an idle job look badly skewed. A non-finite or
// sub-1 imbalance is reported as 1. NoLoadNote is appended to the reason in
// the unmeasured case.
func SetStats(a *keyspace.Assignment, imbalance float64, p *LoadProfile, name, reason string) {
	if !p.Measured() || math.IsNaN(imbalance) || math.IsInf(imbalance, 0) || imbalance < 1 {
		imbalance = 1
	}
	a.Stats.Imbalance = imbalance
	a.Stats.TotalLoad = p.Reported()
	a.Stats.Balancer = name
	a.Stats.Reason = reason
	if !p.Measured() {
		a.Stats.Reason += NoLoadNote
	}
}

// NoLoadNote is appended to Stats.Reason when no load was measured.
const NoLoadNote = " [no load measured: stats imbalance is 1; the figure above is by key-space width]"

// MaxRangesPerTask bounds every "ranges per task" parameter of the built-in
// balancers. The paper's split limit is 150; 10,000 is far past any useful
// granularity and small enough that RangeLimit cannot overflow for any
// realistic task count.
const MaxRangesPerTask = 10_000

// DefaultMaxTotalRanges is the default cap on the ranges of one assignment
// (the max_total_ranges parameter). An assignment is published as one
// message of about 12-15 bytes per range for realistic task ids, so 300,000
// ranges is about 3.3-4.4 MiB: what a default 4 MiB message cap carries for a
// one-replica job (e.g. 2,000 tasks x 150 ranges). A job with more replicas
// or a larger cap tunes it; keyspace.MaxWireRanges is the hard ceiling.
const DefaultMaxTotalRanges = 300_000

// RangeLimit is perTask ranges for each of n tasks, capped at maxTotal,
// computed without overflow. It is a bound on a count, never an allocation
// size: callers grow ranges by append.
func RangeLimit(perTask, n, maxTotal int) int {
	if n <= 0 || perTask <= 0 || maxTotal <= 0 {
		return 0
	}
	if perTask > maxTotal/n {
		return maxTotal
	}
	return perTask * n
}
