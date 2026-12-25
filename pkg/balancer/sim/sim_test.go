package sim_test

import (
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/reliant-labs/forge/pkg/testkit"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/balancer/sim"
	_ "github.com/reliant-labs/ranger/pkg/balancer/uniform"
	"github.com/reliant-labs/ranger/pkg/balancer/weightedmove"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func tasksN(n int) []keyspace.Task {
	out := make([]keyspace.Task, n)
	for i := range out {
		out[i] = keyspace.Task{ID: keyspace.TaskID(fmt.Sprintf("t%03d", i)), Incarnation: "i1", Address: fmt.Sprintf("10.0.0.%d:80", i)}
	}
	return out
}

func wm(t testing.TB, p balancer.Params) balancer.Balancer {
	t.Helper()
	b, err := balancer.New("weighted-move", p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func uni(t testing.TB) balancer.Balancer {
	t.Helper()
	b, err := balancer.New("uniform", nil)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func run(t testing.TB, cfg sim.Config) *sim.Trace {
	t.Helper()
	tr, err := sim.Run(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

// invariants checks, after every round, what the control plane relies on.
// sim.Run already applies balancer.CheckResult to every call; this re-checks
// the published assignment and the ranges-per-task bounds.
func checkTrace(t *testing.T, tr *sim.Trace, cfg weightedmove.Config) {
	t.Helper()
	for _, r := range tr.Rounds {
		if r.Imbalance < 1-1e-9 || math.IsNaN(r.Imbalance) {
			t.Fatalf("round %d: imbalance %v", r.Round, r.Imbalance)
		}
		if r.Churn < 0 || r.Churn > 1 || r.RepairChurn > r.Churn+1e-12 {
			t.Fatalf("round %d: churn %v repair %v", r.Round, r.Churn, r.RepairChurn)
		}
		if r.Ranges < 1 {
			t.Fatalf("round %d: %d ranges", r.Round, r.Ranges)
		}
	}
	if err := tr.Final.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := tr.Bootstrap.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestZipfWeightedMoveBeatsUniform(t *testing.T) {
	workload := sim.Zipf(20000, 1.0, 0.05, 1000)
	for _, tc := range []struct {
		name     string
		maxRep   int
		wantBest float64 // weighted-move's final imbalance must be below this
	}{
		{"exclusive", 1, 2.0},
		{"replicated", 3, 1.15},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := sim.Config{Workload: workload, Tasks: tasksN(20), Rounds: 12, MaxReplicas: tc.maxRep}
			base.Balancer = uni(t)
			u := run(t, base)
			base.Balancer = wm(t, nil)
			w := run(t, base)
			checkTrace(t, w, weightedmove.DefaultConfig())

			uFinal, wFinal := u.Rounds[len(u.Rounds)-1].Imbalance, w.Rounds[len(w.Rounds)-1].Imbalance
			t.Logf("zipf(1.0) %s: uniform %.3f, weighted-move %.3f (round 0 %.3f); churn r0 %.4f, steady %.4f",
				tc.name, uFinal, wFinal, w.Rounds[0].Imbalance, w.Rounds[0].Churn, w.Rounds[len(w.Rounds)-1].Churn)
			if wFinal >= tc.wantBest {
				t.Errorf("weighted-move imbalance %.3f, want < %.2f", wFinal, tc.wantBest)
			}
			// Clearly better than uniform, or at the hot-key lower bound
			// (exclusive: 9% of load on one key of 20 tasks, about 1.81),
			// which no balancer beats.
			bound := sim.LowerBound(workload, 0, tasksN(20), tc.maxRep)
			if wFinal > uFinal*0.6 && wFinal > bound*1.02 {
				t.Errorf("weighted-move %.3f is not clearly better than uniform %.3f (bound %.3f)", wFinal, uFinal, bound)
			}
		})
	}
}

func TestShiftingHotspotRecovers(t *testing.T) {
	testkit.Slow(t, "32 rounds of 20 tasks x 150 ranges x 2 balancers")
	// The hot range moves every 8 rounds; weighted-move must pull the
	// imbalance back down within a few rounds each time; uniform never does.
	const period = 8
	workload := sim.ShiftingHotspot(3, period, 0.0004, 0.5, 1000)
	cfg := sim.Config{Workload: workload, Tasks: tasksN(20), Rounds: 4 * period, MaxReplicas: 3}
	cfg.Balancer = wm(t, nil)
	w := run(t, cfg)
	checkTrace(t, w, weightedmove.DefaultConfig())
	cfg.Balancer = uni(t)
	u := run(t, cfg)

	for epoch := 0; epoch < 4; epoch++ {
		// Rounds [epoch*period+3, epoch*period+period) are after convergence.
		from, to := epoch*period+3, (epoch+1)*period
		wi, ui := w.MeanImbalance(from, to), u.MeanImbalance(from, to)
		t.Logf("epoch %d: weighted-move %.3f uniform %.3f", epoch, wi, ui)
		if wi > 1.5 {
			t.Errorf("epoch %d: weighted-move still at %.3f after convergence", epoch, wi)
		}
		if wi*2 > ui {
			t.Errorf("epoch %d: weighted-move %.3f not clearly better than uniform %.3f", epoch, wi, ui)
		}
	}
	// A hot-spot shift is an immediate spike for the stale assignment.
	if w.Rounds[period].Imbalance <= w.Rounds[period-1].Imbalance {
		t.Logf("note: shift did not spike imbalance (%v -> %v)", w.Rounds[period-1].Imbalance, w.Rounds[period].Imbalance)
	}
}

func TestChurnWithinBudget(t *testing.T) {
	testkit.Slow(t, "three 20-round simulations with hundreds of ranges per task")
	cfg := weightedmove.DefaultConfig()
	budget := cfg.MergeChurn + cfg.MoveChurn
	for _, tc := range []struct {
		name string
		w    sim.Workload
		maxR int
	}{
		{"zipf exclusive", sim.Zipf(5000, 1.1, 0.02, 1000), 1},
		{"hotspot exclusive", sim.ShiftingHotspot(5, 3, 0.002, 0.7, 1000), 1},
		{"hotspot replicated", sim.ShiftingHotspot(6, 3, 0.002, 0.7, 1000), 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := run(t, sim.Config{Balancer: wm(t, nil), Workload: tc.w, Tasks: tasksN(12), Rounds: 20, MaxReplicas: tc.maxR})
			checkTrace(t, tr, cfg)
			// A pure replica removal is budgeted at width x lost/|replicas| but
			// shows up in key churn as a whole range, so with replication the
			// observed churn can be up to MaxReplicas times the budget.
			limit := budget*float64(tc.maxR) + 1e-9
			for _, r := range tr.Rounds {
				if r.ChosenChurn() > limit {
					t.Errorf("round %d: chosen churn %.4f exceeds %.4f", r.Round, r.ChosenChurn(), limit)
				}
			}
			if tc.maxR == 1 && tr.MaxChosenChurn() > budget+1e-9 {
				t.Errorf("max churn %.4f exceeds merge+move budget %.4f", tr.MaxChosenChurn(), budget)
			}
		})
	}
}

func TestMembershipChurnAndOrphanRepair(t *testing.T) {
	// Tasks leave and join mid-run. Orphan repair is free of budget; every
	// other bit of churn must stay inside it.
	tasks := tasksN(10)
	events := map[int]sim.Event{
		5:  {Leave: []keyspace.TaskID{"t003", "t004"}},
		9:  {Join: []keyspace.Task{{ID: "t010", Incarnation: "i1"}, {ID: "t011", Incarnation: "i1"}, {ID: "t012", Incarnation: "i1"}}},
		14: {Leave: []keyspace.TaskID{"t000"}, Join: []keyspace.Task{{ID: "t013", Incarnation: "i1"}}},
	}
	for _, maxR := range []int{1, 2} {
		t.Run(fmt.Sprintf("replicas<=%d", maxR), func(t *testing.T) {
			cfg := sim.Config{Balancer: wm(t, nil), Workload: sim.Zipf(3000, 1.0, 0.1, 500), Tasks: tasks, Rounds: 24, Events: events, MaxReplicas: maxR, MinReplicas: 1}
			tr := run(t, cfg)
			checkTrace(t, tr, weightedmove.DefaultConfig())
			limit := (0.01 + 0.09) * float64(maxR)
			for _, r := range tr.Rounds {
				if r.ChosenChurn() > limit+1e-9 {
					t.Errorf("round %d: non-repair churn %.4f exceeds budget %.4f", r.Round, r.ChosenChurn(), limit)
				}
			}
			if tr.Rounds[5].RepairChurn == 0 {
				t.Error("round 5 lost two tasks but repaired nothing")
			}
			// After the joins the new tasks must end up carrying load.
			final := tr.Final
			for _, id := range []keyspace.TaskID{"t010", "t011", "t012", "t013"} {
				if len(final.TaskRanges(id)) == 0 {
					t.Errorf("joined task %s never got a range", id)
				}
			}
			if _, ok := final.Tasks["t003"]; ok {
				t.Error("departed task still in the assignment")
			}
		})
	}
}

func TestMembershipOnlyMovesOnlyOrphans(t *testing.T) {
	// Run a few full rounds to get a non-trivial assignment, then have tasks
	// leave with MembershipOnly: only ranges that lost a replica may change.
	for _, maxR := range []int{1, 3} {
		cfg := sim.Config{
			Balancer: wm(t, nil), Workload: sim.Zipf(3000, 1.0, 0.05, 500), Tasks: tasksN(12), Rounds: 12, MaxReplicas: maxR,
			Events:                 map[int]sim.Event{6: {Leave: []keyspace.TaskID{"t001", "t002"}}, 9: {Join: []keyspace.Task{{ID: "t012", Incarnation: "i1"}}}},
			MembershipOnlyOnEvents: true,
		}
		tr := run(t, cfg)
		checkTrace(t, tr, weightedmove.DefaultConfig())
		if !tr.Rounds[6].MembershipOnly || !tr.Rounds[9].MembershipOnly || tr.Rounds[7].MembershipOnly {
			t.Fatal("MembershipOnly flags wrong")
		}
		// All churn of a membership-only round is forced.
		if r := tr.Rounds[6]; r.Churn == 0 || math.Abs(r.Churn-r.RepairChurn) > 1e-12 {
			t.Errorf("maxR=%d round 6: churn %.4f, repair %.4f; want all churn to be repair", maxR, r.Churn, r.RepairChurn)
		}
		if r := tr.Rounds[9]; r.Changed || r.Churn != 0 {
			t.Errorf("maxR=%d round 9: a join with MembershipOnly changed %.4f of the key space", maxR, r.Churn)
		}
	}
}

func TestMembershipOnlyDirect(t *testing.T) {
	// Direct, range-by-range check of the MembershipOnly contract.
	b := wm(t, nil)
	tasks := tasksN(8)
	in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 2}
	first, err := b.Balance(in)
	if err != nil {
		t.Fatal(err)
	}
	prev := first.Assignment
	prev.Generation = 1
	r := rand.New(rand.NewSource(77))
	for c := 0; c < 50; c++ {
		in.Previous = prev
		in.Load = nil
		for i := range prev.Ranges {
			in.Load = append(in.Load, keyspace.RangeLoad{Range: prev.Range(i), Load: r.Float64() * 100})
		}
		in.MembershipOnly = true
		live := tasksN(8)
		gone := map[keyspace.TaskID]bool{}
		for _, i := range r.Perm(8)[:r.Intn(4)] {
			gone[live[i].ID] = true
		}
		in.Tasks = nil
		for _, tk := range live {
			if !gone[tk.ID] {
				in.Tasks = append(in.Tasks, tk)
			}
		}
		res, err := b.Balance(in)
		if err != nil {
			t.Fatal(err)
		}
		if err := balancer.CheckResult(in, res); err != nil {
			t.Fatal(err)
		}
		a := res.Assignment
		if len(a.Ranges) != len(prev.Ranges) {
			t.Fatalf("case %d: range count changed", c)
		}
		for i, s := range prev.Ranges {
			if a.Ranges[i].Start != s.Start {
				t.Fatalf("case %d: boundary moved", c)
			}
			lost := false
			for _, rep := range s.Replicas {
				lost = lost || gone[rep.Task]
			}
			if !lost {
				for _, rep := range s.Replicas {
					if !a.Ranges[i].HasTask(rep.Task) {
						t.Fatalf("case %d: range %d changed though no replica left", c, i)
					}
				}
				if len(a.Ranges[i].Replicas) != len(s.Replicas) {
					t.Fatalf("case %d: range %d replica count changed", c, i)
				}
			}
		}
		if len(gone) == 0 && res.Changed {
			t.Fatalf("case %d: MembershipOnly with unchanged membership changed the assignment", c)
		}
		a.Generation = prev.Generation + 1
		keyspace.StampSince(prev, a)
		prev = a
	}
}

func TestRangesPerTaskStayInBounds(t *testing.T) {
	testkit.Slow(t, "30 rounds of 10 tasks with hundreds of ranges per task")
	cfg := weightedmove.DefaultConfig()
	for _, tc := range []struct {
		name string
		w    sim.Workload
	}{
		{"zipf", sim.Zipf(20000, 1.2, 0.01, 1000)},
		{"hotspot", sim.ShiftingHotspot(9, 4, 0.0005, 0.8, 1000)},
		{"uniform", sim.Uniform(1000)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := 10
			tr := run(t, sim.Config{Balancer: wm(t, nil), Workload: tc.w, Tasks: tasksN(n), Rounds: 30, MaxReplicas: 2})
			checkTrace(t, tr, cfg)
			for _, r := range tr.Rounds {
				per := float64(r.Ranges) / float64(r.Tasks)
				// Bootstrap starts at 50/task; splitting stops at the cap and
				// merging at the floor.
				if per > float64(cfg.SplitRangesPerTask)+1e-9 {
					t.Fatalf("round %d: %.1f ranges/task exceeds the split cap %d", r.Round, per, cfg.SplitRangesPerTask)
				}
				if per < float64(cfg.MergeRangesPerTask)-1e-9 {
					t.Fatalf("round %d: %.1f ranges/task below the merge floor %d", r.Round, per, cfg.MergeRangesPerTask)
				}
			}
		})
	}
}

func TestMaxTotalRangesHoldsAcrossRuns(t *testing.T) {
	testkit.Slow(t, "skewed 40-round runs under tight range caps")
	// However the workload pushes toward splitting, and however many tasks
	// join, an assignment never exceeds max_total_ranges (nor does the
	// balancer ever fail CheckResult, which sim.Run applies every round).
	for _, tc := range []struct {
		name string
		w    sim.Workload
	}{
		{"zipf", sim.Zipf(20000, 1.4, 0.01, 1000)},
		{"hotspot", sim.ShiftingHotspot(5, 3, 0.0005, 0.9, 1000)},
	} {
		for _, maxTotal := range []float64{120, 400, 1500} {
			t.Run(fmt.Sprintf("%s/%v", tc.name, maxTotal), func(t *testing.T) {
				events := map[int]sim.Event{10: {Join: []keyspace.Task{{ID: "x1", Incarnation: "i1"}, {ID: "x2", Incarnation: "i1"}}}, 25: {Leave: []keyspace.TaskID{"t001"}}}
				tr := run(t, sim.Config{
					Balancer: wm(t, balancer.Params{"max_total_ranges": maxTotal, "bootstrap_ranges_per_task": 10.0, "merge_ranges_per_task": 10.0}),
					Workload: tc.w, Tasks: tasksN(8), Rounds: 40, MaxReplicas: 2, Events: events,
				})
				checkTrace(t, tr, weightedmove.DefaultConfig())
				if got := len(tr.Bootstrap.Ranges); got > int(maxTotal) {
					t.Errorf("bootstrap: %d ranges over the cap %v", got, maxTotal)
				}
				for _, r := range tr.Rounds {
					if r.Ranges > int(maxTotal) {
						t.Fatalf("round %d: %d ranges over the cap %v", r.Round, r.Ranges, maxTotal)
					}
				}
			})
		}
	}
}

func TestUniformWorkloadStaysPut(t *testing.T) {
	// Perfectly even load: nothing to do after bootstrap.
	tr := run(t, sim.Config{Balancer: wm(t, nil), Workload: sim.Uniform(1000), Tasks: tasksN(10), Rounds: 10})
	for _, r := range tr.Rounds {
		if r.Changed || r.Churn != 0 {
			t.Fatalf("round %d changed an already balanced assignment (churn %v)", r.Round, r.Churn)
		}
	}
	if tr.Rounds[0].Imbalance > 1.01 {
		t.Errorf("imbalance %v", tr.Rounds[0].Imbalance)
	}
}

func TestHeterogeneousCapacity(t *testing.T) {
	tasks := tasksN(10)
	for i := 0; i < 5; i++ {
		tasks[i].Capacity = 2
	}
	zw := sim.Zipf(10000, 0.8, 0.2, 1000)
	tr := run(t, sim.Config{Balancer: wm(t, nil), Workload: zw, Tasks: tasks, Rounds: 10})
	if got := tr.Rounds[len(tr.Rounds)-1].Imbalance; got > 1.3 {
		t.Errorf("capacity-normalized imbalance %.3f", got)
	}
	// Big tasks carry about twice the load of small ones.
	per := make([]float64, len(tr.Final.Ranges))
	w := sim.Zipf(10000, 0.8, 0.2, 1000)
	for i := range per {
		per[i] = w.Load(0, tr.Final.Range(i))
	}
	loads := balancer.TaskLoads(tr.Final.Ranges, per)
	var big, small float64
	for i, tk := range tasks {
		if i < 5 {
			big += loads[tk.ID]
		} else {
			small += loads[tk.ID]
		}
	}
	if ratio := big / small; ratio < 1.6 || ratio > 2.4 {
		t.Errorf("big/small load ratio %.2f, want ~2", ratio)
	}
}

func TestSinceContinuityAcrossRounds(t *testing.T) {
	// sim.Run applies StampSince as the control plane does; unchanged
	// replicas keep their original generation.
	cfg := sim.Config{Balancer: wm(t, nil), Workload: sim.Zipf(3000, 1.0, 0.1, 500), Tasks: tasksN(6), Rounds: 8}
	tr := run(t, cfg)
	final := tr.Final
	old := 0
	for _, s := range final.Ranges {
		for _, r := range s.Replicas {
			if r.Since < 1 || r.Since > final.Generation {
				t.Fatalf("Since %d outside [1,%d]", r.Since, final.Generation)
			}
			if r.Since < final.Generation {
				old++
			}
		}
	}
	if old == 0 {
		t.Error("no replica kept its Since across rounds")
	}
}

func TestDeterminism(t *testing.T) {
	testkit.Slow(t, "two 20-round hotspot simulations")
	mk := func() *sim.Trace {
		return run(t, sim.Config{
			Balancer: wm(t, nil), Workload: sim.ShiftingHotspot(2, 5, 0.001, 0.6, 500), Tasks: tasksN(9), Rounds: 20, MaxReplicas: 2,
			Events: map[int]sim.Event{7: {Leave: []keyspace.TaskID{"t002"}}, 12: {Join: []keyspace.Task{{ID: "t009", Incarnation: "i1"}}}},
		})
	}
	a, b := mk(), mk()
	if len(a.Rounds) != len(b.Rounds) {
		t.Fatal("different round counts")
	}
	for i := range a.Rounds {
		if a.Rounds[i] != b.Rounds[i] {
			t.Fatalf("round %d differs:\n%+v\n%+v", i, a.Rounds[i], b.Rounds[i])
		}
	}
	if !balancer.SameAssignment(a.Final, b.Final) {
		t.Fatal("final assignments differ")
	}
}

func TestRunValidatesConfig(t *testing.T) {
	if _, err := sim.Run(sim.Config{}); err == nil {
		t.Error("empty config accepted")
	}
	if _, err := sim.Run(sim.Config{Balancer: uni(t), Workload: sim.Uniform(1), Tasks: tasksN(1), Rounds: 2,
		Events: map[int]sim.Event{0: {Leave: []keyspace.TaskID{"t000"}}}}); err == nil {
		t.Error("run that empties the task set accepted")
	}
}

func TestWorkloadsAreAdditive(t *testing.T) {
	workloads := []sim.Workload{
		sim.Uniform(100), sim.Zipf(1000, 1.0, 0.1, 100), sim.ShiftingHotspot(1, 3, 0.01, 0.5, 100),
		sim.Mix(sim.Uniform(10), sim.Zipf(100, 1.2, 0, 10)),
	}
	r := rand.New(rand.NewSource(8))
	for _, w := range workloads {
		for round := 0; round < 5; round++ {
			if total := w.Load(round, keyspace.Range{Start: 0, End: keyspace.Size}); total <= 0 || math.IsNaN(total) {
				t.Fatalf("%s: total %v", w.Name(), total)
			}
			for c := 0; c < 50; c++ {
				a, b := r.Uint64()%keyspace.Size, r.Uint64()%keyspace.Size
				lo, hi := min(a, b), max(a, b)
				mid := lo + (hi-lo)/2
				whole := w.Load(round, keyspace.Range{Start: lo, End: hi})
				parts := w.Load(round, keyspace.Range{Start: lo, End: mid}) + w.Load(round, keyspace.Range{Start: mid, End: hi})
				if math.Abs(whole-parts) > 1e-6*math.Max(1, whole) {
					t.Fatalf("%s: not additive: %v vs %v", w.Name(), whole, parts)
				}
			}
		}
	}
	// Whole-space loads are conserved.
	for _, w := range workloads[:3] {
		if got := w.Load(0, keyspace.Range{Start: 0, End: keyspace.Size}); math.Abs(got-100) > 1e-6 {
			t.Errorf("%s: total %v, want 100", w.Name(), got)
		}
	}
}

// TestRandomizedRuns throws random workloads, membership churn and replica
// bounds at both balancers; sim.Run enforces balancer.CheckResult each round.
func TestRandomizedRuns(t *testing.T) {
	testkit.Slow(t, "50 randomized 20-round simulations")
	for seed := int64(0); seed < 25; seed++ {
		r := rand.New(rand.NewSource(seed))
		n := 2 + r.Intn(14)
		minR := 1 + r.Intn(2)
		maxR := minR + r.Intn(3)
		var w sim.Workload
		switch r.Intn(3) {
		case 0:
			w = sim.Uniform(100)
		case 1:
			w = sim.Zipf(200+r.Intn(5000), 0.6+r.Float64()*0.8, r.Float64()*0.3, 100)
		default:
			w = sim.ShiftingHotspot(seed, 1+r.Intn(5), 0.0001+r.Float64()*0.01, 0.2+r.Float64()*0.7, 100)
		}
		events := map[int]sim.Event{}
		live := n
		next := n
		for round := 1; round < 20; round++ {
			if r.Intn(4) != 0 {
				continue
			}
			var ev sim.Event
			if r.Intn(2) == 0 && live > 1 {
				k := 1 + r.Intn(min(3, live-1))
				// Leave the k lowest-numbered still-live tasks.
				// (Tasks are named by creation order; we only track counts.)
				ev.Leave = leavers(events, n, k, round)
				live -= len(ev.Leave)
			} else {
				for k := 0; k <= r.Intn(3); k++ {
					ev.Join = append(ev.Join, keyspace.Task{ID: keyspace.TaskID(fmt.Sprintf("t%03d", next)), Incarnation: "i1", Capacity: float64(1 + r.Intn(3))})
					next++
					live++
				}
			}
			events[round] = ev
		}
		for _, name := range []string{"weighted-move", "uniform"} {
			b, err := balancer.New(name, nil)
			if err != nil {
				t.Fatal(err)
			}
			tr, err := sim.Run(sim.Config{
				Balancer: b, Workload: w, Tasks: tasksN(n), MinReplicas: minR, MaxReplicas: maxR, Rounds: 20, Events: events,
				MembershipOnlyOnEvents: seed%2 == 0,
			})
			if err != nil {
				t.Fatalf("seed %d %s: %v", seed, name, err)
			}
			checkTrace(t, tr, weightedmove.DefaultConfig())
		}
	}
}

// leavers picks k tasks to remove: the lowest-numbered tasks not yet removed
// by an earlier event. Tasks that joined later are never picked, so the
// choice is valid whatever happened in between.
func leavers(events map[int]sim.Event, n, k, round int) []keyspace.TaskID {
	gone := map[keyspace.TaskID]bool{}
	for rd, ev := range events {
		if rd < round {
			for _, id := range ev.Leave {
				gone[id] = true
			}
		}
	}
	var out []keyspace.TaskID
	for i := 0; i < n && len(out) < k; i++ {
		if id := keyspace.TaskID(fmt.Sprintf("t%03d", i)); !gone[id] {
			out = append(out, id)
		}
	}
	return out
}

// A load window longer than a round still holds measurements made before the
// last split. A task joining then must get about its share of equal keys, not
// nearly all of them, and nothing should move back afterwards.
func TestJoinSoonAfterASplit(t *testing.T) {
	b, err := balancer.New("weighted-move", nil)
	if err != nil {
		t.Fatal(err)
	}
	const keys = 16
	load := sim.Zipf(keys, 0, 0, keys)
	tr, err := sim.Run(sim.Config{
		Balancer: b, Workload: load, Tasks: tasksN(2), Rounds: 8, WindowRounds: 4,
		Events: map[int]sim.Event{1: {Join: tasksN(3)[2:]}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Three tasks and 16 equal keys: 6 on the busiest is 1.125, 8 is 1.5.
	if imbalance := tr.Rounds[1].Imbalance; imbalance > 1.35 {
		t.Errorf("imbalance after the join = %.3f, want at most 1.35", imbalance)
	}
	for _, r := range tr.Rounds[2:] {
		if r.Churn > 0.001 {
			t.Errorf("round %d moved %.4f of the key space after the join", r.Round, r.Churn)
		}
	}
}
