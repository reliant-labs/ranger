package sim_test

import (
	"strings"
	"sync"
	"testing"

	"github.com/reliant-labs/forge/pkg/testkit"

	"github.com/reliant-labs/ranger/pkg/balancer/sim"
	"github.com/reliant-labs/ranger/pkg/balancer/weightedmove"
)

// Equilibrium bounds every catalog scenario must meet with weighted-move's
// defaults. They come from measured runs (docs/simulation.md has the table)
// with headroom:
//
//   - steady state within maxRoundsToSteady rounds (measured: at most 28, the
//     1000-task Zipf; at most 17 at 100 tasks, 6 at 20);
//   - final imbalance within maxBoundRatio of the lower bound (measured: at
//     most 1.05 — the min_imbalance hysteresis stops phase 4 at 1.05);
//   - after a disturbance, steady again within maxRecoveryRounds (measured:
//     at most 3) and back under target within as many rounds when the
//     bound allows it;
//   - no oscillation, and chosen churn per round within the merge + move
//     budget (times max replicas: a replica removal is budgeted as a share
//     of the range but counts as the whole range in key churn).
const (
	maxRoundsToSteady = 40
	maxBoundRatio     = 1.10
	maxRecoveryRounds = 8
)

func checkEquilibrium(t *testing.T, s sim.Scenario, res sim.Result, tr *sim.Trace) {
	t.Helper()
	cfg := weightedmove.DefaultConfig()
	budget := (cfg.MergeChurn+cfg.MoveChurn)*float64(s.MaxReplicas) + 1e-9
	for _, r := range tr.Rounds {
		if r.ChosenChurn() > budget {
			t.Errorf("round %d: chosen churn %.4f over budget %.4f", r.Round, r.ChosenChurn(), budget)
		}
	}
	// No run may beat the lower bound: it would mean the bound is wrong.
	if res.FinalImbalance < res.LowerBound*(1-1e-9) {
		t.Errorf("final imbalance %.4f beats the lower bound %.4f", res.FinalImbalance, res.LowerBound)
	}
	if res.RoundsToSteady < 0 || res.RoundsToSteady > maxRoundsToSteady {
		t.Errorf("rounds to steady state %d, want 0..%d", res.RoundsToSteady, maxRoundsToSteady)
	}
	if res.RoundsToAchievable < 0 || res.RoundsToAchievable > maxRoundsToSteady {
		t.Errorf("rounds to achievable target %.3f: %d, want 0..%d", res.AchievableTarget, res.RoundsToAchievable, maxRoundsToSteady)
	}
	if res.BoundRatio > maxBoundRatio {
		t.Errorf("final imbalance %.3f is %.3fx the lower bound %.3f, want <= %.2f", res.FinalImbalance, res.BoundRatio, res.LowerBound, maxBoundRatio)
	}
	// Rounds to target measure the convergence from the initial skew, so
	// the initial bound (AchievableTarget) says whether it is reachable: a
	// hot key that cools later (hotkey-cooling) makes only the final one 1.
	if res.AchievableTarget <= res.Criteria.Target && res.RoundsToTarget < 0 {
		t.Errorf("target %.2f is achievable (initial bound under %.3f) but never reached", res.Criteria.Target, res.AchievableTarget)
	}
	if res.Oscillating {
		t.Errorf("oscillating: relapses %d, reversals %d, cycle %d", res.Relapses, res.Reversals, res.CyclePeriod)
	}
	for _, rc := range res.Recoveries {
		if rc.RoundsToSteady < 0 || rc.RoundsToSteady > maxRecoveryRounds {
			t.Errorf("after the disturbance at round %d: steady after %d rounds, want 0..%d", rc.Round, rc.RoundsToSteady, maxRecoveryRounds)
		}
		if res.LowerBound*(1+sim.AchievableSlack) <= res.Criteria.Target && (rc.RoundsToTarget < 0 || rc.RoundsToTarget > maxRecoveryRounds) {
			t.Errorf("after the disturbance at round %d: back under target after %d rounds, want 1..%d", rc.Round, rc.RoundsToTarget, maxRecoveryRounds)
		}
	}
}

// runCatalog runs every scenario (shrunk by shrink) with weighted-move and
// uniform, in parallel, and checks equilibrium and the comparison.
func runCatalog(t *testing.T, scenarios []sim.Scenario) {
	t.Helper()
	results, traces, err := sim.RunMatrix(scenarios, []sim.Contender{{Name: "weighted-move"}, {Name: "uniform"}}, sim.DefaultCriteria(), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	for i, s := range scenarios {
		w, u := results[2*i], results[2*i+1]
		t.Run(s.Name, func(t *testing.T) {
			mu.Lock()
			defer mu.Unlock()
			t.Logf("weighted-move: initial %.2f target %d achievable %d steady %d final %.3f bound %.3f churn %.4f osc %v recoveries %+v; uniform final %.3f",
				w.InitialImbalance, w.RoundsToTarget, w.RoundsToAchievable, w.RoundsToSteady, w.FinalImbalance, w.LowerBound,
				w.CumulativeChurn, w.Oscillating, w.Recoveries, u.FinalImbalance)
			checkEquilibrium(t, s, w, traces[2*i])
			// weighted-move is never worse than the load-blind baseline
			// (below min_imbalance it deliberately leaves a job alone: a
			// cooled hot key leaves 1.04 where the baseline, blind to the
			// load it no longer has, is even), and clearly better wherever
			// the baseline is skewed and the bound leaves room.
			if w.FinalImbalance > u.FinalImbalance*(1+1e-9) && w.FinalImbalance >= weightedmove.DefaultConfig().MinImbalance {
				t.Errorf("weighted-move %.3f worse than uniform %.3f", w.FinalImbalance, u.FinalImbalance)
			}
			if u.FinalImbalance > 1.3 && w.LowerBound < u.FinalImbalance/1.5 && w.FinalImbalance > 0.7*u.FinalImbalance {
				t.Errorf("weighted-move %.3f not clearly better than uniform %.3f (bound %.3f)", w.FinalImbalance, u.FinalImbalance, w.LowerBound)
			}
		})
	}
}

// TestCatalogEquilibriumSmall runs every catalog scenario shrunk to 20 tasks
// and 40 rounds: the same workloads, events and per-task noise.
func TestCatalogEquilibriumSmall(t *testing.T) {
	var ss []sim.Scenario
	seen := map[string]bool{}
	for _, s := range sim.Catalog() {
		s = scaled(s, 20, 40)
		s.Name = strings.Replace(s.Name, s.Name[strings.Index(s.Name, "/t"):strings.LastIndex(s.Name, "/")], "/t20", 1)
		if !seen[s.Name] {
			seen[s.Name] = true
			ss = append(ss, s)
		}
	}
	runCatalog(t, ss)
}

// TestCatalogEquilibrium runs the catalog at its own sizes, as `ranger sim`
// does, except the 1000-task scenarios (TestCatalogEquilibriumLarge).
func TestCatalogEquilibrium(t *testing.T) {
	testkit.Slow(t, "the scenario catalog: 34 scenarios x 2 balancers at 10-100 tasks x 60 rounds")
	if raceEnabled {
		// The race detector adds nothing to single-goroutine simulations
		// and makes this test alone take most of `task test`'s 120s
		// package budget; TestCatalogEquilibriumSmall covers every
		// scenario under it. `task sim:test` runs this one.
		t.Skip("too slow under the race detector; run `task sim:test`")
	}
	var ss []sim.Scenario
	for _, s := range sim.Catalog() {
		if s.Tasks <= 100 {
			ss = append(ss, s)
		}
	}
	runCatalog(t, ss)
}

// TestCatalogEquilibriumLarge runs the 1000-task catalog scenarios. Under
// the race detector (`task test`) they alone would outlast the package's
// 120s budget, so they run only without it (`task sim:test`).
func TestCatalogEquilibriumLarge(t *testing.T) {
	testkit.Slow(t, "1000 tasks x 60 rounds x 2 replica settings x 2 balancers")
	if raceEnabled {
		t.Skip("too slow under the race detector; run `task sim:test`")
	}
	var ss []sim.Scenario
	for _, s := range sim.Catalog() {
		if s.Tasks > 100 {
			ss = append(ss, s)
		}
	}
	runCatalog(t, ss)
}

// TestNoiseAboveFloorSettles: with min_imbalance above the noise floor of
// the measurement (sim.NoiseFloor plus a margin), weighted-move ignores
// noise: it reaches steady state and does not oscillate, from a balanced
// start and from a skewed one.
func TestNoiseAboveFloorSettles(t *testing.T) {
	for _, tc := range []struct {
		name   string
		w      sim.Workload
		tasks  int
		lambda float64 // requests per task per round
	}{
		{"uniform, 1000 req/task", sim.Uniform(1e6), 50, 1000},
		{"uniform, 100 req/task", sim.Uniform(1e6), 50, 100},
		{"zipf 0.6, 2000 req/task", sim.Zipf(100_000, 0.6, 0.05, 1e6), 50, 2000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mi := sim.NoiseFloor(tc.tasks, tc.lambda) + 0.05
			b := wm(t, map[string]any{weightedmove.ParamMinImbalance: mi})
			s := sim.Scenario{
				Name: tc.name, Tasks: tc.tasks, MaxReplicas: 1, Rounds: 60, Workload: tc.w,
				Noise: &sim.Noise{RequestsPerRound: tc.lambda * float64(tc.tasks), Seed: 3},
			}
			res, _, err := sim.RunScenario(s, b, sim.DefaultCriteria())
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("min_imbalance %.3f: steady %d final %.3f total churn %.4f relapses %d reversals %d",
				mi, res.RoundsToSteady, res.FinalImbalance, res.TotalChurn, res.Relapses, res.Reversals)
			if res.RoundsToSteady < 0 || res.RoundsToSteady > maxRoundsToSteady || res.Oscillating {
				t.Errorf("steady %d oscillating %v", res.RoundsToSteady, res.Oscillating)
			}
			if res.FinalImbalance > mi {
				t.Errorf("final imbalance %.3f above min_imbalance %.3f", res.FinalImbalance, mi)
			}
		})
	}
}

// TestNoiseAwareIgnoresNoise is the regression test for noise chasing:
// with measurements sampled at 1,000 and at 100 requests per task per
// round, a perfectly even job used to be "rebalanced" every round, because
// the max-of-N sampling noise (about 1.10 and 1.30 at 50 tasks) exceeds
// min_imbalance 1.05. The default noise-aware balancer must leave it alone;
// with noise_aware off it still chases, which pins the mechanism.
func TestNoiseAwareIgnoresNoise(t *testing.T) {
	for _, perTask := range []float64{1000, 100} {
		s := sim.Scenario{
			Name: "uniform-noisy", Tasks: 50, MaxReplicas: 1, Rounds: 40, Workload: sim.Uniform(1e6),
			Noise: &sim.Noise{RequestsPerRound: perTask * 50, Seed: 3},
		}
		res, _, err := sim.RunScenario(s, wm(t, nil), sim.DefaultCriteria())
		if err != nil {
			t.Fatal(err)
		}
		if res.RoundsToSteady != 0 || res.TotalChurn > 0.005 || res.Oscillating {
			t.Errorf("%v req/task: noise-aware default: steady %d, churn %.4f, oscillating %v", perTask, res.RoundsToSteady, res.TotalChurn, res.Oscillating)
		}
		blind, _, err := sim.RunScenario(s, wm(t, map[string]any{weightedmove.ParamNoiseAware: false}), sim.DefaultCriteria())
		if err != nil {
			t.Fatal(err)
		}
		if blind.TotalChurn < 0.02 {
			t.Errorf("%v req/task: noise_aware=false no longer chases noise (churn %.4f); this test no longer proves the mechanism", perTask, blind.TotalChurn)
		}
	}
}

// TestLongerWindowAveragesNoise checks the trade-off: longer observation
// suppresses noise even without the sample-aware policy, but costs reaction
// time to a real workload shift.
func TestLongerWindowAveragesNoise(t *testing.T) {
	noisy := sim.Scenario{Name: "noisy", Tasks: 20, MaxReplicas: 1, Rounds: 30, Workload: sim.Uniform(1e6),
		Noise: &sim.Noise{RequestsPerRound: 100 * 20, Seed: 5}}
	shift := sim.Scenario{Name: "shift", Tasks: 20, MaxReplicas: 1, Rounds: 30, Workload: sim.ShiftingHotspot(9, 15, 0.001, 0.5, 1e6)}
	legacy := wm(t, map[string]any{weightedmove.ParamNoiseAware: false, weightedmove.ParamMinImprovement: 0.0})
	run := func(s sim.Scenario, window int) sim.Result {
		s.WindowRounds = window
		res, _, err := sim.RunScenario(s, legacy, sim.DefaultCriteria())
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	short, long := run(noisy, 1), run(noisy, 8)
	t.Logf("noise churn: window 1 %.3f, window 8 %.3f", short.TotalChurn, long.TotalChurn)
	if long.TotalChurn > short.TotalChurn/3 {
		t.Errorf("an 8-round window churned %.3f, not well below one round's %.3f", long.TotalChurn, short.TotalChurn)
	}
	fast, slow := run(shift, 1), run(shift, 8)
	if len(fast.Recoveries) != 1 || len(slow.Recoveries) != 1 {
		t.Fatalf("recoveries %+v %+v", fast.Recoveries, slow.Recoveries)
	}
	t.Logf("shift recovery to target: window 1 %d rounds, window 8 %d rounds", fast.Recoveries[0].RoundsToTarget, slow.Recoveries[0].RoundsToTarget)
	if f, sl := fast.Recoveries[0].RoundsToTarget, slow.Recoveries[0].RoundsToTarget; f < 0 || (sl >= 0 && sl < f) {
		t.Errorf("window 8 recovered in %d rounds, window 1 in %d: a longer window should not react sooner", sl, f)
	}
	if _, err := sim.Run(sim.Config{Balancer: wm(t, nil), Workload: sim.Uniform(1), Tasks: tasksN(2), Rounds: 1, WindowRounds: -1}); err == nil {
		t.Error("negative WindowRounds accepted")
	}
}
