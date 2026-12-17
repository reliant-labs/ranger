// Package sim drives a balancer.Balancer through many rebalancing rounds
// against a synthetic workload, with tasks joining and leaving, and records
// how balanced the result is and how many keys moved. It exercises balancers
// exactly as the control plane does (previous assignment in, measured load
// in, generation and since-stamps applied to what comes out) without a
// database, so algorithms can be tested and compared quickly.
package sim

import (
	"fmt"
	"math"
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
	// MinReplicas and MaxReplicas bound tasks per range; zero means 1.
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
	// Noise, when set, replaces exact measurements with sampled request
	// counts (see Noise). Nil measures the workload exactly.
	Noise *Noise
	// WorkloadLag makes round r measure the workload of round r-1: the
	// window that just ended, as a real load report is. The assignment
	// measured is always the one in force before the round (the control
	// plane can only measure the assignment tasks were serving); this adds
	// the time lag, so a workload shift is seen one round after it happens.
	// The true imbalance of a round's result is judged against round r's
	// workload either way.
	WorkloadLag bool
	// WindowRounds is how many rounds of measurements the balancer sees,
	// as the rangelet load source sums every report in its window (a
	// `window` longer than rebalance_interval): the last WindowRounds
	// rounds' measurements, each taken against the assignment then in force,
	// summed and divided by the rounds included. Zero means 1. A longer
	// window averages noise down (by sqrt(WindowRounds)) and reacts to a
	// shift later.
	WindowRounds int
}

// Noise models load measurement as counting requests in a window: each
// replica of each range reports a Poisson-distributed number of requests
// whose mean is its true share of RequestsPerRound, rather than its exact
// load, and reports that count as the range's sample count
// (keyspace.RangeLoad.Samples), as a Rangelet does. Without Noise samples are
// unknown (0). A round is one rebalance_interval, which is also the control plane's
// default load window, so RequestsPerRound is the job's request rate times
// rebalance_interval. Low request rates make measurements noisy; a balancer with
// hysteresis should not chase that noise.
type Noise struct {
	// RequestsPerRound is the total number of requests the job serves in
	// one measurement window. It must be positive.
	RequestsPerRound float64
	// Seed seeds the sampler; runs with the same seed are identical.
	Seed int64
}

// Round is what one round did.
type Round struct {
	Round          int
	Tasks          int
	Ranges         int
	Generation     uint64
	Changed        bool
	MembershipOnly bool
	// Imbalance is the true imbalance of the assignment in force after the
	// round: each range's actual workload load, split equally among its
	// replicas, over task capacity. ModelImbalance is what the balancer
	// itself reported (it sees only projected measurements).
	Imbalance      float64
	ModelImbalance float64
	// Churn is the fraction of the key space whose replica set changed this
	// round. RepairChurn is the part of it on ranges that had lost a
	// replica to a departed task or violated the replica bounds before the
	// round, i.e. forced rather than chosen.
	Churn       float64
	RepairChurn float64
	// Fingerprint identifies the key-to-owners mapping after the round
	// (see Fingerprint).
	Fingerprint uint64
	// Replicas is the census of the assignment after the round (see
	// Replicas): how many ranges were replicated for load.
	Replicas Replicas
}

// Replicas counts an assignment's replication beyond min_replicas, which is
// what hot-range replication adds (docs/design/hot-range-replication.md).
type Replicas struct {
	// Ranges is the number of ranges with more than min_replicas replicas
	// (load-replicated); Extra the replicas above min_replicas, summed over
	// them; Max the most replicas any range has.
	Ranges int `json:"ranges"`
	Extra  int `json:"extra"`
	Max    int `json:"max"`
}

// CountReplicas is the Replicas census of a for a job with minReplicas.
func CountReplicas(a *keyspace.Assignment, minReplicas int) Replicas {
	var c Replicas
	if a == nil {
		return c
	}
	for _, s := range a.Ranges {
		n := len(s.Replicas)
		c.Max = max(c.Max, n)
		if n > minReplicas {
			c.Ranges++
			c.Extra += n - minReplicas
		}
	}
	return c
}

// ChosenChurn is the churn the balancer spent by choice.
func (r Round) ChosenChurn() float64 { return r.Churn - r.RepairChurn }

// Trace is a finished simulation.
type Trace struct {
	Rounds []Round
	// Final is the assignment in force after the last round; Bootstrap is
	// the first one.
	Final, Bootstrap *keyspace.Assignment
	// FinalTasks is the live task set after the last round, sorted by ID
	// (it includes tasks Final assigns nothing to).
	FinalTasks []keyspace.Task
	// BootstrapImbalance is the true imbalance of the bootstrap assignment
	// under round 0's workload: the initial skew.
	BootstrapImbalance float64
	// Disturbances lists the rounds at whose start the task set changed or
	// the workload shifted (see Shifter), sorted.
	Disturbances []int
	// MinReplicas is the min_replicas the run used (the floor Replicas
	// counts above).
	MinReplicas int
}

// PeakReplicas is the largest Replicas.Max over the rounds (the bootstrap
// included): the most replicas any range had at any point.
func (t *Trace) PeakReplicas() int {
	peak := CountReplicas(t.Bootstrap, t.MinReplicas).Max
	for _, r := range t.Rounds {
		peak = max(peak, r.Replicas.Max)
	}
	return peak
}

// Samples is the trace as the series Analyze reads: the bootstrap state,
// then the state after every round.
func (t *Trace) Samples() []Sample {
	out := make([]Sample, 0, len(t.Rounds)+1)
	out = append(out, Sample{Imbalance: t.BootstrapImbalance, Fingerprint: Fingerprint(t.Bootstrap)})
	for _, r := range t.Rounds {
		out = append(out, Sample{Imbalance: r.Imbalance, Churn: r.Churn, Fingerprint: r.Fingerprint})
	}
	return out
}

// Equilibrium analyzes the trace against c (see Analyze).
func (t *Trace) Equilibrium(c Criteria) Equilibrium {
	return Analyze(t.Samples(), t.Disturbances, c)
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
	var sampler *sampler
	if cfg.Noise != nil {
		if !(cfg.Noise.RequestsPerRound > 0) || math.IsInf(cfg.Noise.RequestsPerRound, 0) {
			return nil, fmt.Errorf("sim: Noise.RequestsPerRound must be positive and finite, got %v", cfg.Noise.RequestsPerRound)
		}
		sampler = newSampler(*cfg.Noise)
	}
	if cfg.WindowRounds < 0 {
		return nil, fmt.Errorf("sim: WindowRounds must not be negative, got %d", cfg.WindowRounds)
	}
	window := &measureWindow{rounds: max(cfg.WindowRounds, 1)}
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
		next.Stats.RangeCount, next.Stats.TaskCount = len(next.Ranges), len(next.Tasks)
		return next, res, nil
	}

	cur, _, err := call(nil, nil, false)
	if err != nil {
		return nil, fmt.Errorf("sim: bootstrap: %w", err)
	}
	tr := &Trace{
		Bootstrap:          cur,
		BootstrapImbalance: TrueImbalance(cur, liveTasks(live), cfg.Workload, 0),
		Disturbances:       disturbances(cfg),
	}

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
		measured := round
		if cfg.WorkloadLag && round > 0 {
			measured = round - 1
		}
		load := window.add(measure(cur, live, cfg.Workload, measured, sampler))
		forced := forcedRanges(cur, live, minR, maxR)

		membershipOnly := hasEvent && cfg.MembershipOnlyOnEvents
		next, res, err := call(cur, load, membershipOnly)
		if err != nil {
			return nil, fmt.Errorf("sim: round %d: %w", round, err)
		}
		rec := Round{
			Round: round, Tasks: len(live), Ranges: len(next.Ranges), Generation: next.Generation,
			Changed: res.Changed, MembershipOnly: membershipOnly,
			Imbalance:      TrueImbalance(next, liveTasks(live), cfg.Workload, round),
			ModelImbalance: res.Assignment.Stats.Imbalance,
			Fingerprint:    Fingerprint(next),
			Replicas:       CountReplicas(next, minR),
		}
		if res.Changed {
			rec.Churn, rec.RepairChurn = churnSplit(cur, next, forced)
		}
		tr.Rounds = append(tr.Rounds, rec)
		cur = next
	}
	tr.Final = cur
	tr.FinalTasks = liveTasks(live)
	tr.MinReplicas = minR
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
// range reports its equal share of the range's workload against the range's
// own boundaries (a sampled request count of it, with noise). Replicas on
// departed tasks report nothing.
func measure(a *keyspace.Assignment, live map[keyspace.TaskID]keyspace.Task, w Workload, round int, smp *sampler) []keyspace.RangeLoad {
	var out []keyspace.RangeLoad
	var total float64
	if smp != nil {
		total = w.Load(round, keyspace.Range{Start: 0, End: keyspace.Size})
	}
	for i, s := range a.Ranges {
		r := a.Range(i)
		share := w.Load(round, r) / float64(len(s.Replicas))
		for _, rep := range s.Replicas {
			if _, ok := live[rep.Task]; ok {
				rl := keyspace.RangeLoad{Range: r, Load: share}
				if smp != nil {
					rl.Load, rl.Samples = smp.measure(share, total)
				}
				out = append(out, rl)
			}
		}
	}
	return out
}

// measureWindow keeps the last rounds rounds of measurements.
type measureWindow struct {
	rounds int
	past   [][]keyspace.RangeLoad
}

// add records one round's measurement and returns what the balancer sees:
// every measurement in the window, its load divided by the number of rounds
// in it (a per-round rate) and its sample count not (counts over the whole
// window, as the rangelet load source reports them).
func (m *measureWindow) add(load []keyspace.RangeLoad) []keyspace.RangeLoad {
	if m.rounds == 1 {
		return load
	}
	m.past = append(m.past, load)
	if len(m.past) > m.rounds {
		m.past = m.past[1:]
	}
	n := float64(len(m.past))
	var out []keyspace.RangeLoad
	for _, p := range m.past {
		for _, rl := range p {
			out = append(out, keyspace.RangeLoad{Range: rl.Range, Load: rl.Load / n, Samples: rl.Samples})
		}
	}
	return out
}

// disturbances lists the rounds with a membership event or a workload shift.
func disturbances(cfg Config) []int {
	seen := map[int]bool{}
	for r := range cfg.Events {
		if r >= 0 && r < cfg.Rounds {
			seen[r] = true
		}
	}
	if sh, ok := cfg.Workload.(Shifter); ok {
		for _, r := range sh.Shifts(cfg.Rounds) {
			seen[r] = true
		}
	}
	out := make([]int, 0, len(seen))
	for r := range seen {
		out = append(out, r)
	}
	sort.Ints(out)
	return out
}

// TrueImbalance is the imbalance of a over tasks under the workload's actual
// per-range load in round.
func TrueImbalance(a *keyspace.Assignment, tasks []keyspace.Task, w Workload, round int) float64 {
	per := make([]float64, len(a.Ranges))
	for i := range a.Ranges {
		per[i] = w.Load(round, a.Range(i))
	}
	return balancer.Imbalance(tasks, balancer.TaskLoads(a.Ranges, per))
}

// forcedRanges marks the previous assignment's ranges whose replica set was
// invalid for the new membership: one holds a departed task, or its replica
// count is outside the bounds achievable now.
func forcedRanges(prev *keyspace.Assignment, live map[keyspace.TaskID]keyspace.Task, minR, maxR int) []bool {
	lo, hi := min(minR, len(live)), min(maxR, len(live))
	out := make([]bool, len(prev.Ranges))
	for i, s := range prev.Ranges {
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
// of it inside forced ranges of prev.
func churnSplit(prev, next *keyspace.Assignment, forced []bool) (total, repair float64) {
	var moved, forcedMoved uint64
	keyspace.Overlay(prev, next, func(s keyspace.Segment) {
		if !sameReplicaSet(prev.Ranges[s.A].Replicas, next.Ranges[s.B].Replicas) {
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
