package sim_test

import (
	"testing"

	"github.com/reliant-labs/forge/pkg/testkit"

	"github.com/reliant-labs/ranger/pkg/balancer/sim"
)

// Hot-range replication (docs/design/hot-range-replication.md) through the
// simulator: one key carries half the load of 20 tasks, ten times a task's
// fair share. Without replicas no assignment gets below 10x the mean; with
// up to 8 the key's range gets all 8 at once and the job reaches its bound
// of 1.25 as fast as move_churn allows: the 8 replica tasks must shed all
// their other ranges, 40% of the key space at 9% a round. When the key
// cools, the replicas go in one round and stay gone.
func TestHotKeyReplicationEquilibrium(t *testing.T) {
	const tasks, rounds, coolAt = 20, 40, 20
	run := func(maxR int, w sim.Workload) (sim.Result, *sim.Trace) {
		t.Helper()
		s := sim.Scenario{Name: "hot", Tasks: tasks, MaxReplicas: maxR, Rounds: rounds, Workload: w}
		res, tr, err := sim.RunScenario(s, wm(t, nil), sim.DefaultCriteria())
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("max_replicas %d %s: final %.3f bound %.3f steady %d churn %.4f replicated %+v peak %d recoveries %+v",
			maxR, w.Name(), res.FinalImbalance, res.LowerBound, res.RoundsToSteady, res.CumulativeChurn, res.FinalReplicas, res.PeakReplicas, res.Recoveries)
		if res.Oscillating {
			t.Errorf("max_replicas %d: oscillating", maxR)
		}
		return res, tr
	}

	// Exclusive: the plateau is the key itself, 10x.
	excl, _ := run(1, sim.HotKey(0.5, 1e6))
	if excl.FinalImbalance < 9.9 {
		t.Errorf("max_replicas 1: final %.3f, want the hot key's 10x", excl.FinalImbalance)
	}
	// Replicated: the key's range on 8 replicas, nothing else replicated,
	// the bound reached in a round or two.
	repl, tr := run(8, sim.HotKey(0.5, 1e6))
	if repl.FinalImbalance > 1.05*repl.LowerBound || repl.RoundsToAchievable < 0 || repl.RoundsToAchievable > 6 {
		t.Errorf("max_replicas 8: final %.3f (bound %.3f) after %d rounds", repl.FinalImbalance, repl.LowerBound, repl.RoundsToAchievable)
	}
	if repl.FinalReplicas.Ranges != 1 || repl.FinalReplicas.Max != 8 {
		t.Errorf("max_replicas 8: replicas %+v, want one range on 8", repl.FinalReplicas)
	}
	// No flapping: the key's range holds 8 replicas from the first round
	// on. Until phase 5 has split the range down to the one key (about 54
	// halvings at up to 9 a round here), cold pieces split off it inherit
	// replicas and lose them the next round; once it has, nothing changes.
	for _, r := range tr.Rounds {
		if r.Replicas.Max != 8 {
			t.Errorf("round %d: the hot key's range on %d replicas", r.Round, r.Replicas.Max)
		}
		if r.Round >= 10 && r.Replicas != repl.FinalReplicas {
			t.Errorf("round %d: replicas %+v after steady state, %+v at the end", r.Round, r.Replicas, repl.FinalReplicas)
		}
	}

	// Cooling: replicas while hot, none a round after the key cools (the
	// load is measured one round late), and none again after.
	cool, tr := run(8, sim.CoolingHotKey(0.5, 1e6, coolAt))
	if cool.PeakReplicas != 8 || cool.FinalReplicas.Ranges != 0 {
		t.Errorf("cooling: peak %d final %+v, want 8 then none", cool.PeakReplicas, cool.FinalReplicas)
	}
	for _, r := range tr.Rounds {
		hot := r.Round < coolAt
		switch {
		case hot && r.Replicas.Max != 8:
			t.Errorf("round %d (hot): max replicas %d, want 8", r.Round, r.Replicas.Max)
		case !hot && r.Round >= coolAt+1 && r.Replicas.Ranges != 0:
			t.Errorf("round %d (cooled): %d ranges still replicated", r.Round, r.Replicas.Ranges)
		}
	}
	// Recovery is budget-bound like the way in: the 8 tasks take load
	// back, 40% of the key space at 9% a round.
	if len(cool.Recoveries) != 1 || cool.Recoveries[0].RoundsToSteady < 0 || cool.Recoveries[0].RoundsToSteady > 7 {
		t.Errorf("cooling: recoveries %+v, want steady within 7 rounds", cool.Recoveries)
	}
}

// Replication is asymmetric: at catalog size, a continuous hot spot that
// splitting fixes ends with no replicated range (2,505 under the v0.6
// balancer, whose phase 4 replicated any range it found convenient), and a
// skew of many keys replicates only the few that are hotter than a task.
func TestReplicationStaysAsymmetric(t *testing.T) {
	testkit.Slow(t, "catalog-size scenarios: 100 tasks x 60 rounds")
	scenarios, err := sim.Select(sim.Catalog(), "hotrange/t100/r3", "hotspot-shift/t100/r3", "zipf-0.8/t100/r3", "zipf-1.0/t100/r3", "hotkey-30/t100/r8")
	if err != nil || len(scenarios) != 5 {
		t.Fatalf("select: %d scenarios, %v", len(scenarios), err)
	}
	results, _, err := sim.RunMatrix(scenarios, []sim.Contender{{Name: "weighted-move"}}, sim.DefaultCriteria(), 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range results {
		t.Logf("%s: final %.3f bound %.3f replicated %+v peak %d", r.Scenario, r.FinalImbalance, r.LowerBound, r.FinalReplicas, r.PeakReplicas)
		// Only keys hotter than a task's 1% fair share: the top 2 of Zipf
		// 0.8 (2.1%, 1.2%), the top 7 of Zipf 1.0 (7.4% down to 1.06%),
		// the one hot key.
		if r.FinalReplicas.Ranges > 8 {
			t.Errorf("%s: %d ranges replicated at the end, want <= 8", r.Scenario, r.FinalReplicas.Ranges)
		}
		if r.BoundRatio > 1.06 {
			t.Errorf("%s: final %.3f is %.3fx its bound", r.Scenario, r.FinalImbalance, r.BoundRatio)
		}
		if (r.Scenario == "hotrange/t100/r3" || r.Scenario == "hotspot-shift/t100/r3") && r.FinalReplicas.Ranges != 0 {
			t.Errorf("%s: a splittable hot spot left %d ranges replicated", r.Scenario, r.FinalReplicas.Ranges)
		}
	}
}
