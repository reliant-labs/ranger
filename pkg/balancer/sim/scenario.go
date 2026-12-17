package sim

import (
	"fmt"
	"path"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Scenario is a named, fully specified simulation: a workload thrown at a
// task set, with optional membership changes, capacities and measurement
// noise. Catalog lists the built-in ones; a caller can build its own.
//
// Every scenario runs the way the control plane does: a membership change
// triggers a membership-only step (orphans move, nothing else), and load is
// measured one round late (Config.WorkloadLag) against the assignment tasks
// were serving.
type Scenario struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	// Tasks is the initial task count.
	Tasks int `json:"tasks"`
	// MaxReplicas bounds replicas per range (min_replicas is 1).
	MaxReplicas int `json:"max_replicas"`
	// Rounds is the number of rebalances after the bootstrap.
	Rounds   int      `json:"rounds"`
	Workload Workload `json:"-"`
	// Capacities cycle over tasks: task i has Capacities[i%len]. Empty
	// means every task has capacity 1.
	Capacities []float64 `json:"capacities,omitempty"`
	// JoinAt, when positive, adds round(JoinFraction x Tasks) tasks at the
	// start of that round (capacity 1).
	JoinAt       int     `json:"join_at,omitempty"`
	JoinFraction float64 `json:"join_fraction,omitempty"`
	// LeaveAt, when positive, removes round(LeaveFraction x Tasks) of the
	// initial tasks, evenly spread over them, at the start of that round.
	LeaveAt       int     `json:"leave_at,omitempty"`
	LeaveFraction float64 `json:"leave_fraction,omitempty"`
	// Noise, when set, samples measurements (see Noise).
	Noise *Noise `json:"noise,omitempty"`
	// WindowRounds is the load window in rounds (Config.WindowRounds).
	WindowRounds int `json:"window_rounds,omitempty"`
}

// TaskSet returns the scenario's initial tasks, named t0000, t0001, ...
func (s Scenario) TaskSet() []keyspace.Task {
	out := make([]keyspace.Task, s.Tasks)
	for i := range out {
		out[i] = scenarioTask(i)
		if len(s.Capacities) > 0 {
			out[i].Capacity = s.Capacities[i%len(s.Capacities)]
		}
	}
	return out
}

func scenarioTask(i int) keyspace.Task {
	return keyspace.Task{
		ID: keyspace.TaskID(fmt.Sprintf("t%04d", i)), Incarnation: "i1",
		Address: fmt.Sprintf("10.%d.%d.%d:9000", i>>16&0xff, i>>8&0xff, i&0xff),
	}
}

// Events returns the scenario's membership changes by round.
func (s Scenario) Events() map[int]Event {
	ev := map[int]Event{}
	if n := int(float64(s.Tasks)*s.JoinFraction + 0.5); s.JoinAt > 0 && n > 0 {
		e := ev[s.JoinAt]
		for i := range n {
			e.Join = append(e.Join, scenarioTask(s.Tasks+i))
		}
		ev[s.JoinAt] = e
	}
	if n := int(float64(s.Tasks)*s.LeaveFraction + 0.5); s.LeaveAt > 0 && n > 0 {
		n = min(n, s.Tasks-1)
		e := ev[s.LeaveAt]
		for i := range n {
			e.Leave = append(e.Leave, scenarioTask(i*s.Tasks/n).ID)
		}
		ev[s.LeaveAt] = e
	}
	if len(ev) == 0 {
		return nil
	}
	return ev
}

// Config is the simulation of s driven by b.
func (s Scenario) Config(b balancer.Balancer) Config {
	return Config{
		Balancer: b, Workload: s.Workload, Tasks: s.TaskSet(),
		MinReplicas: 1, MaxReplicas: max(s.MaxReplicas, 1), Rounds: s.Rounds,
		Events: s.Events(), MembershipOnlyOnEvents: true, Noise: s.Noise, WorkloadLag: true, WindowRounds: s.WindowRounds,
	}
}

// Result is one scenario run, reduced to the figures a report shows.
type Result struct {
	Scenario    string `json:"scenario"`
	Description string `json:"description,omitempty"`
	Workload    string `json:"workload"`
	Balancer    string `json:"balancer"`
	// Tasks is the initial task count, FinalTasks the count at the end.
	Tasks       int  `json:"tasks"`
	FinalTasks  int  `json:"final_tasks"`
	MaxReplicas int  `json:"max_replicas"`
	Rounds      int  `json:"rounds"`
	Noisy       bool `json:"noisy"`
	// InitialImbalance is the bootstrap's true imbalance.
	InitialImbalance float64 `json:"initial_imbalance"`
	// LowerBound is LowerBound over the final task set and workload;
	// BoundRatio is FinalImbalance / LowerBound (1 is optimal).
	LowerBound float64 `json:"lower_bound"`
	BoundRatio float64 `json:"bound_ratio"`
	// AchievableTarget is max(Criteria.Target, B x (1 + AchievableSlack))
	// with B the lower bound for the initial task set and workload: the
	// target where the scenario's hottest key makes Criteria.Target
	// impossible. RoundsToAchievable is RoundsToTarget against it (for the
	// convergence from the initial skew, like RoundsToTarget), so a
	// hot-key-bound scenario still has a convergence time.
	AchievableTarget   float64 `json:"achievable_target"`
	RoundsToAchievable int     `json:"rounds_to_achievable"`
	// FinalReplicas is the replica census of the final assignment and
	// PeakReplicas the most replicas any range had during the run: what
	// hot-range replication did (docs/design/hot-range-replication.md).
	FinalReplicas Replicas `json:"final_replicas"`
	PeakReplicas  int      `json:"peak_replicas"`
	Equilibrium
}

// AchievableSlack is how far above the lower bound counts as having reached
// it (see Result.AchievableTarget).
const AchievableSlack = 0.05

// RunScenario simulates s with b and analyzes the trace against c.
func RunScenario(s Scenario, b balancer.Balancer, c Criteria) (Result, *Trace, error) {
	if s.Workload == nil || s.Tasks <= 0 || s.Rounds <= 0 {
		return Result{}, nil, fmt.Errorf("sim: scenario %q needs a workload, tasks and rounds", s.Name)
	}
	tr, err := Run(s.Config(b))
	if err != nil {
		return Result{}, nil, fmt.Errorf("scenario %s: %w", s.Name, err)
	}
	eq := tr.Equilibrium(c)
	lb := LowerBound(s.Workload, s.Rounds-1, tr.FinalTasks, s.MaxReplicas)
	ach := c.normalized()
	ach.Target = max(ach.Target, LowerBound(s.Workload, 0, s.TaskSet(), s.MaxReplicas)*(1+AchievableSlack))
	return Result{
		AchievableTarget: ach.Target, RoundsToAchievable: tr.Equilibrium(ach).RoundsToTarget,
		Scenario: s.Name, Description: s.Description, Workload: s.Workload.Name(), Balancer: b.Name(),
		Tasks: s.Tasks, FinalTasks: len(tr.FinalTasks), MaxReplicas: max(s.MaxReplicas, 1), Rounds: s.Rounds,
		Noisy: s.Noise != nil, InitialImbalance: tr.BootstrapImbalance,
		LowerBound: lb, BoundRatio: eq.FinalImbalance / lb, Equilibrium: eq,
		FinalReplicas: CountReplicas(tr.Final, tr.MinReplicas), PeakReplicas: tr.PeakReplicas(),
	}, tr, nil
}

// Catalog sizes. Rounds is long enough for every catalog scenario to settle
// and then show whether it stays settled.
const (
	catalogTasks  = 100
	catalogRounds = 60
	catalogKeys   = 100_000
	catalogLoad   = 1e6
)

// Catalog is the built-in scenario matrix, each at 100 tasks with one and
// with three replicas unless its name says otherwise:
//
//   - uniform: no skew; nothing should move.
//   - zipf-<s>: Zipf over 100k keys, s in {0.6, 0.8, 1.0, 1.2, 1.5}, 5% of
//     load as a uniform long tail.
//   - hotkey-<p>: one key carries p% of the load (10, 30, 50); hotkey-30 also
//     with eight replicas.
//   - hotkey-cooling: one key carries 30% of the load until round 30, then
//     none (also with eight replicas): replicas must come and go.
//   - hotrange: half the load on 0.1% of the key space (splittable).
//   - hotspot-shift: the hot range moves every 10 rounds.
//   - capacity-mixed: zipf 0.8 over tasks of capacity 1, 2 and 4.
//   - scale-out: zipf 0.8, 50% more tasks join at round 20.
//   - failure: zipf 0.8, 20% of tasks leave at round 20.
//   - zipf-0.8 at 10 and 1000 tasks, for size scaling.
//   - *-noisy: uniform, zipf 1.0 and hotkey 30% with measurements sampled
//     at 1,000 requests per task per round (and uniform at 100: noisy-low).
//
// Names are "<scenario>/t<tasks>/r<replicas>".
func Catalog() []Scenario {
	type base struct {
		name, desc string
		w          Workload
		tune       func(*Scenario)
	}
	zipf := func(s float64) Workload { return Zipf(catalogKeys, s, 0.05, catalogLoad) }
	bases := []base{
		{"uniform", "even load: the bootstrap is already balanced", Uniform(catalogLoad), nil},
		{"zipf-0.6", "Zipf s=0.6 over 100k keys", zipf(0.6), nil},
		{"zipf-0.8", "Zipf s=0.8 over 100k keys", zipf(0.8), nil},
		{"zipf-1.0", "Zipf s=1.0 over 100k keys", zipf(1.0), nil},
		{"zipf-1.2", "Zipf s=1.2 over 100k keys", zipf(1.2), nil},
		{"zipf-1.5", "Zipf s=1.5 over 100k keys", zipf(1.5), nil},
		{"hotkey-10", "one key carries 10% of load", HotKey(0.10, catalogLoad), nil},
		{"hotkey-30", "one key carries 30% of load", HotKey(0.30, catalogLoad), nil},
		{"hotkey-50", "one key carries 50% of load", HotKey(0.50, catalogLoad), nil},
		{"hotkey-cooling", "one key carries 30% of load until round 30, then none", CoolingHotKey(0.30, catalogLoad, catalogRounds/2), nil},
		{"hotrange", "50% of load on 0.1% of the key space", HotRange(11, 0.001, 0.5, catalogLoad), nil},
		{"hotspot-shift", "50% of load on 0.1% of keys, moving every 10 rounds", ShiftingHotspot(13, 10, 0.001, 0.5, catalogLoad), nil},
		{"capacity-mixed", "Zipf 0.8 over tasks of capacity 1x/2x/4x", zipf(0.8), func(s *Scenario) { s.Capacities = []float64{1, 2, 4} }},
		{"scale-out", "Zipf 0.8; 50% more tasks join at round 20", zipf(0.8), func(s *Scenario) { s.JoinAt, s.JoinFraction = 20, 0.5 }},
		{"failure", "Zipf 0.8; 20% of tasks leave at round 20", zipf(0.8), func(s *Scenario) { s.LeaveAt, s.LeaveFraction = 20, 0.2 }},
	}
	noisy := func(perTask float64) func(*Scenario) {
		return func(s *Scenario) { s.Noise = &Noise{RequestsPerRound: perTask * float64(s.Tasks), Seed: 1} }
	}
	var out []Scenario
	add := func(b base, tasks, replicas int, suffix string, tune ...func(*Scenario)) {
		s := Scenario{
			Name:        fmt.Sprintf("%s%s/t%d/r%d", b.name, suffix, tasks, replicas),
			Description: b.desc, Tasks: tasks, MaxReplicas: replicas, Rounds: catalogRounds, Workload: b.w,
		}
		if b.tune != nil {
			b.tune(&s)
		}
		for _, f := range tune {
			f(&s)
		}
		out = append(out, s)
	}
	for _, b := range bases {
		for _, r := range []int{1, 3} {
			add(b, catalogTasks, r, "")
		}
	}
	for _, i := range []int{7, 9} {
		add(bases[i], catalogTasks, 8, "")
	}
	for _, n := range []int{10, 1000} {
		for _, r := range []int{1, 3} {
			add(bases[2], n, r, "")
		}
	}
	for _, i := range []int{0, 3, 7} {
		add(bases[i], catalogTasks, 1, "-noisy", noisy(1000))
	}
	add(bases[0], catalogTasks, 1, "-noisy-low", noisy(100))
	return out
}

// Select returns the scenarios whose name matches any of the path.Match
// patterns (all of them when there are none). A pattern without a '/' also
// matches the scenario part of the name alone, so "zipf-*" selects every
// size and replica count of every zipf scenario.
func Select(scenarios []Scenario, patterns ...string) ([]Scenario, error) {
	if len(patterns) == 0 {
		return scenarios, nil
	}
	var out []Scenario
	for _, s := range scenarios {
		head := s.Name
		for i := range len(head) {
			if head[i] == '/' {
				head = head[:i]
				break
			}
		}
		for _, p := range patterns {
			full, err := path.Match(p, s.Name)
			if err != nil {
				return nil, fmt.Errorf("pattern %q: %w", p, err)
			}
			short, _ := path.Match(p, head)
			if full || short {
				out = append(out, s)
				break
			}
		}
	}
	return out, nil
}
