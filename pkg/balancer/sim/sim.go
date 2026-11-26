// Package sim drives a balancer.Balancer through many rebalancing rounds
// against a synthetic workload, with tasks joining and leaving, and records
// how balanced the result is and how many keys moved. It exercises balancers
// exactly as the control plane does (previous assignment in, measured load
// in, generation and since-stamps applied to what comes out) without a
// database, so algorithms can be tested and compared quickly.
package sim

import (
	"fmt"
	"sort"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Event changes the task set at the start of a round.
type Event struct {
	Join  []keyspace.Task
	Leave []keyspace.TaskID
}

// Config describes one simulation.
type Config struct {
	Balancer balancer.Balancer
	Workload Workload
	// Tasks is the initial task set; it must be non-empty.
	Tasks []keyspace.Task
	// MinReplicas and MaxReplicas bound tasks per slice; zero means 1.
	MinReplicas, MaxReplicas int
	// Rounds is the number of rebalancing rounds after the bootstrap.
	Rounds int
	// Events maps a round number to the membership change at its start.
	Events map[int]Event
	// MembershipOnlyOnEvents makes a round that has an Event run the
	// balancer with Input.MembershipOnly, as the control plane does when a
	// task joins or leaves between scheduled rebalances; other rounds are
	// full rebalances.
	MembershipOnlyOnEvents bool
}

// Round is what one round did.
type Round struct {
	Round          int
	Tasks          int
	Slices         int
	Generation     uint64
	Changed        bool
	MembershipOnly bool
	// Imbalance is the true imbalance of the assignment in force after the
	// round: each slice's actual workload load, split equally among its
	// replicas, over task capacity. ModelImbalance is what the balancer
	// itself reported (it sees only projected measurements).
	Imbalance      float64
	ModelImbalance float64
	// Churn is the fraction of the key space whose replica set changed this
	// round. RepairChurn is the part of it on slices that had lost a
	// replica to a departed task or violated the replica bounds before the
	// round, i.e. forced rather than chosen.
	Churn       float64
	RepairChurn float64
}

// ChosenChurn is the churn the balancer spent by choice.
func (r Round) ChosenChurn() float64 { return r.Churn - r.RepairChurn }

// Trace is a finished simulation.
type Trace struct {
	Rounds []Round
	// Final is the assignment in force after the last round; Bootstrap is
	// the first one.
	Final, Bootstrap *keyspace.Assignment
}

// MeanImbalance averages the true imbalance over rounds [from, to).
func (t *Trace) MeanImbalance(from, to int) float64 {
	to = min(to, len(t.Rounds))
	if from >= to {
		return 0
	}
	var s float64
	for _, r := range t.Rounds[from:to] {
		s += r.Imbalance
	}
	return s / float64(to-from)
}

// MaxChosenChurn is the largest per-round ChosenChurn.
func (t *Trace) MaxChosenChurn() float64 {
	var m float64
	for _, r := range t.Rounds {
		m = max(m, r.ChosenChurn())
	}
	return m
}

// Run executes the simulation. It checks balancer.CheckResult after every
// call, so a contract violation fails the run with the round it happened in.
func Run(cfg Config) (*Trace, error) {
	if cfg.Balancer == nil || cfg.Workload == nil || len(cfg.Tasks) == 0 {
		return nil, fmt.Errorf("sim: Balancer, Workload and Tasks are required")
	}
	minR, maxR := max(cfg.MinReplicas, 1), max(cfg.MaxReplicas, 1)
	maxR = max(maxR, minR)

	live := make(map[keyspace.TaskID]keyspace.Task)
	for _, t := range cfg.Tasks {
		live[t.ID] = t
	}
	call := func(prev *keyspace.Assignment, load []keyspace.RangeLoad, membershipOnly bool) (*keyspace.Assignment, balancer.Result, error) {
		in := balancer.Input{
			Previous: prev, Tasks: liveTasks(live), Load: load,
			MinReplicas: minR, MaxReplicas: maxR, MembershipOnly: membershipOnly,
		}
		res, err := cfg.Balancer.Balance(in)
		if err != nil {
			return nil, res, err
		}
		if err := balancer.CheckResult(in, res); err != nil {
			return nil, res, err
		}
		if !res.Changed {
			return prev, res, nil
		}
		next := res.Assignment
		next.Generation = 1
		if prev != nil {
			next.Generation = prev.Generation + 1
		}
		keyspace.StampSince(prev, next)
		next.Stats.KeyChurn = keyspace.KeyChurn(prev, next)
		next.Stats.SliceCount, next.Stats.TaskCount = len(next.Slices), len(next.Tasks)
		return next, res, nil
	}

	cur, _, err := call(nil, nil, false)
	if err != nil {
		return nil, fmt.Errorf("sim: bootstrap: %w", err)
	}
	tr := &Trace{Bootstrap: cur}

	for round := 0; round < cfg.Rounds; round++ {
		ev, hasEvent := cfg.Events[round]
		for _, id := range ev.Leave {
			delete(live, id)
		}
		for _, t := range ev.Join {
			live[t.ID] = t
		}
		if len(live) == 0 {
			return nil, fmt.Errorf("sim: round %d: no tasks left", round)
		}
		load := measure(cur, live, cfg.Workload, round)
		forced := forcedSlices(cur, live, minR, maxR)

		membershipOnly := hasEvent && cfg.MembershipOnlyOnEvents
		next, res, err := call(cur, load, membershipOnly)
		if err != nil {
			return nil, fmt.Errorf("sim: round %d: %w", round, err)
		}
		rec := Round{
			Round: round, Tasks: len(live), Slices: len(next.Slices), Generation: next.Generation,
			Changed: res.Changed, MembershipOnly: membershipOnly,
			Imbalance:      TrueImbalance(next, liveTasks(live), cfg.Workload, round),
			ModelImbalance: res.Assignment.Stats.Imbalance,
		}
		if res.Changed {
			rec.Churn, rec.RepairChurn = churnSplit(cur, next, forced)
		}
		tr.Rounds = append(tr.Rounds, rec)
		cur = next
	}
	tr.Final = cur
	return tr, nil
}

func liveTasks(live map[keyspace.TaskID]keyspace.Task) []keyspace.Task {
	out := make([]keyspace.Task, 0, len(live))
	for _, t := range live {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// measure is what the live tasks would report for round: each replica of a
// slice reports its equal share of the slice's workload against the slice's
// own boundaries. Replicas on departed tasks report nothing.
func measure(a *keyspace.Assignment, live map[keyspace.TaskID]keyspace.Task, w Workload, round int) []keyspace.RangeLoad {
	var out []keyspace.RangeLoad
	for i, s := range a.Slices {
		r := a.SliceRange(i)
		share := w.Load(round, r) / float64(len(s.Replicas))
		for _, rep := range s.Replicas {
			if _, ok := live[rep.Task]; ok {
				out = append(out, keyspace.RangeLoad{Range: r, Load: share})
			}
		}
	}
	return out
}

// TrueImbalance is the imbalance of a over tasks under the workload's actual
// per-slice load in round.
func TrueImbalance(a *keyspace.Assignment, tasks []keyspace.Task, w Workload, round int) float64 {
	per := make([]float64, len(a.Slices))
	for i := range a.Slices {
		per[i] = w.Load(round, a.SliceRange(i))
	}
	return balancer.Imbalance(tasks, balancer.TaskLoads(a.Slices, per))
}

// forcedSlices marks the previous assignment's slices whose replica set was
// invalid for the new membership: one holds a departed task, or its replica
// count is outside the bounds achievable now.
func forcedSlices(prev *keyspace.Assignment, live map[keyspace.TaskID]keyspace.Task, minR, maxR int) []bool {
	lo, hi := min(minR, len(live)), min(maxR, len(live))
	out := make([]bool, len(prev.Slices))
	for i, s := range prev.Slices {
		out[i] = len(s.Replicas) < lo || len(s.Replicas) > hi
		for _, r := range s.Replicas {
			if _, ok := live[r.Task]; !ok {
				out[i] = true
			}
		}
	}
	return out
}

// churnSplit returns the total key churn between prev and next and the part
// of it inside forced slices of prev.
func churnSplit(prev, next *keyspace.Assignment, forced []bool) (total, repair float64) {
	var moved, forcedMoved uint64
	keyspace.Overlay(prev, next, func(s keyspace.Segment) {
		if !sameReplicaSet(prev.Slices[s.A].Replicas, next.Slices[s.B].Replicas) {
			moved += s.Range.Width()
			if forced[s.A] {
				forcedMoved += s.Range.Width()
			}
		}
	})
	return float64(moved) / float64(keyspace.Size), float64(forcedMoved) / float64(keyspace.Size)
}

func sameReplicaSet(a, b []keyspace.Replica) bool {
	if len(a) != len(b) {
		return false
	}
	for _, x := range a {
		found := false
		for _, y := range b {
			if x.Task == y.Task {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}
