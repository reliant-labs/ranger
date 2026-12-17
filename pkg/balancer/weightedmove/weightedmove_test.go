package weightedmove

import (
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"

	"github.com/reliant-labs/forge/pkg/testkit"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func tasksN(n int) []keyspace.Task {
	out := make([]keyspace.Task, n)
	for i := range out {
		out[i] = keyspace.Task{ID: keyspace.TaskID(fmt.Sprintf("t%03d", i)), Incarnation: "i", Address: "a"}
	}
	return out
}

func mustNew(t testing.TB, p balancer.Params) *Balancer {
	t.Helper()
	b, err := New(p)
	if err != nil {
		t.Fatal(err)
	}
	return b.(*Balancer)
}

func balance(t testing.TB, b balancer.Balancer, in balancer.Input) balancer.Result {
	t.Helper()
	res, err := b.Balance(in)
	if err != nil {
		t.Fatal(err)
	}
	if err := balancer.CheckResult(in, res); err != nil {
		t.Fatal(err)
	}
	return res
}

func near(a, b float64) bool { return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b)) }

// loadOf reports each range's load as measured against that range.
func loadOf(a *keyspace.Assignment, f func(i int, r keyspace.Range) float64) []keyspace.RangeLoad {
	out := make([]keyspace.RangeLoad, len(a.Ranges))
	for i := range a.Ranges {
		r := a.Range(i)
		out[i] = keyspace.RangeLoad{Range: r, Load: f(i, r)}
	}
	return out
}

func TestRegisteredAsDefault(t *testing.T) {
	b, err := balancer.New("", nil)
	if err != nil || b.Name() != "weighted-move" {
		t.Fatalf("Default balancer = %v, %v", b, err)
	}
}

func TestParams(t *testing.T) {
	c, err := ConfigFromParams(nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := DefaultConfig(); c != want {
		t.Errorf("defaults = %+v", c)
	}
	if c.MergeRangesPerTask != 50 || c.SplitRangesPerTask != 150 || c.MergeChurn != 0.01 || c.MoveChurn != 0.09 || c.SplitHotFactor != 2 {
		t.Errorf("paper constants wrong: %+v", c)
	}
	c, err = ConfigFromParams(balancer.Params{
		"merge_ranges_per_task": 10.0, "split_ranges_per_task": 20.0, "merge_churn": 0.5, "move_churn": 0.25,
		"split_hot_factor": 3.0, "bootstrap_ranges_per_task": 7.0, "min_imbalance": 1.5,
		"noise_aware": false, "noise_margin": 2.5, "min_improvement": 0.2,
		"replicate_above": 2.0, "unreplicate_below": 0.75,
	})
	if err != nil {
		t.Fatal(err)
	}
	if c != (Config{10, 20, 0.5, 0.25, 3, 7, 1.5, false, 2.5, 0.2, DefaultMaxTotalRanges, 2, 0.75}) {
		t.Errorf("overrides = %+v", c)
	}
	for name, p := range map[string]balancer.Params{
		"unknown":               {"nope": 1.0},
		"typo":                  {"move_chrun": 0.1},
		"wrong type":            {"move_churn": "0.1"},
		"fractional int":        {"merge_ranges_per_task": 1.5},
		"churn above 1":         {"move_churn": 1.5},
		"negative churn":        {"merge_churn": -0.1},
		"split below merge":     {"merge_ranges_per_task": 60.0, "split_ranges_per_task": 50.0},
		"hot factor below 1":    {"split_hot_factor": 0.5},
		"bootstrap above split": {"bootstrap_ranges_per_task": 151.0},
		"bootstrap zero":        {"bootstrap_ranges_per_task": 0.0},
		"min_imbalance < 1":     {"min_imbalance": 0.9},
		"noise_aware not bool":  {"noise_aware": 1.0},
		"negative noise margin": {"noise_margin": -1.0},
		"huge noise margin":     {"noise_margin": 1000.0},
		"improvement above 1":   {"min_improvement": 1.5},
		"negative replicate":    {"replicate_above": -1.0},
		"huge replicate":        {"replicate_above": 2e6},
		"unreplicate above":     {"replicate_above": 1.0, "unreplicate_below": 1.0},
		"unreplicate, no band":  {"replicate_above": 0.0, "unreplicate_below": 0.1},
		"negative unreplicate":  {"unreplicate_below": -0.5},
	} {
		if _, err := New(p); err == nil {
			t.Errorf("%s: accepted %v", name, p)
		}
	}
}

func TestBootstrap(t *testing.T) {
	in := balancer.Input{Tasks: tasksN(4), MinReplicas: 2, MaxReplicas: 3}
	res := balance(t, mustNew(t, nil), in)
	a := res.Assignment
	if !res.Changed || len(a.Ranges) != 4*50 {
		t.Fatalf("changed=%v ranges=%d", res.Changed, len(a.Ranges))
	}
	for i, s := range a.Ranges {
		if len(s.Replicas) != 2 {
			t.Fatalf("range %d: %d replicas", i, len(s.Replicas))
		}
	}
	if a.Stats.Balancer != "weighted-move" || !near(a.Stats.Imbalance, 1) {
		t.Errorf("stats = %+v", a.Stats)
	}
	// Custom bootstrap size.
	b := mustNew(t, balancer.Params{"bootstrap_ranges_per_task": 3.0})
	if got := len(balance(t, b, in).Assignment.Ranges); got != 12 {
		t.Errorf("bootstrap_ranges_per_task=3 gave %d ranges", got)
	}
}

func TestUnchangedWhenBalanced(t *testing.T) {
	b := mustNew(t, nil)
	in := balancer.Input{Tasks: tasksN(5), MinReplicas: 1, MaxReplicas: 1}
	first := balance(t, b, in)
	in.Previous = first.Assignment
	res := balance(t, b, in)
	if res.Changed {
		t.Errorf("no load, no membership change, yet Changed (%s)", res.Assignment.Stats.Reason)
	}
	// Even-but-measured load stays put too.
	in.Load = loadOf(first.Assignment, func(int, keyspace.Range) float64 { return 10 })
	if res := balance(t, b, in); res.Changed {
		t.Errorf("uniform measured load changed the assignment (%s)", res.Assignment.Stats.Reason)
	}
}

// With 2 tasks and the first 10 ranges hot, a single reassign evens things out.
func TestPhase4MovesHotRangesWithinBudget(t *testing.T) {
	b := mustNew(t, balancer.Params{"bootstrap_ranges_per_task": 10.0, "merge_ranges_per_task": 10.0, "split_ranges_per_task": 10.0, "move_churn": 0.25})
	in := balancer.Input{Tasks: tasksN(2), MinReplicas: 1, MaxReplicas: 1}
	first := balance(t, b, in).Assignment // 20 ranges alternating t000/t001
	// Make all load sit on t000's ranges.
	in.Previous = first
	in.Load = loadOf(first, func(i int, r keyspace.Range) float64 {
		if first.Ranges[i].Replicas[0].Task == "t000" {
			return 10
		}
		return 0
	})
	res := balance(t, b, in)
	a := res.Assignment
	if !res.Changed {
		t.Fatal("not changed")
	}
	// Total load 100 over 10 hot ranges; perfect balance = 50/50 = 5 ranges.
	if a.Stats.Imbalance > 1.0001 {
		t.Errorf("imbalance %v, want ~1 (reason: %s)", a.Stats.Imbalance, a.Stats.Reason)
	}
	if churn := keyspace.KeyChurn(first, a); !near(churn, 0.25) {
		t.Errorf("churn = %v, want 5 ranges of 0.05", churn)
	}
}

func TestPhase4RespectsBudget(t *testing.T) {
	b := mustNew(t, balancer.Params{"bootstrap_ranges_per_task": 10.0, "merge_ranges_per_task": 10.0, "split_ranges_per_task": 10.0, "move_churn": 0.06})
	in := balancer.Input{Tasks: tasksN(2), MinReplicas: 1, MaxReplicas: 1}
	first := balance(t, b, in).Assignment
	in.Previous = first
	in.Load = loadOf(first, func(i int, _ keyspace.Range) float64 {
		if first.Ranges[i].Replicas[0].Task == "t000" {
			return 10
		}
		return 0
	})
	a := balance(t, b, in).Assignment
	// Each range is 1/20 = 0.05 of the key space; 0.06 allows exactly one.
	if churn := keyspace.KeyChurn(first, a); !near(churn, 0.05) {
		t.Errorf("churn = %v, want 0.05", churn)
	}
	// Zero budget moves nothing.
	b0 := mustNew(t, balancer.Params{"bootstrap_ranges_per_task": 10.0, "merge_ranges_per_task": 10.0, "split_ranges_per_task": 10.0, "move_churn": 0.0})
	if res := balance(t, b0, in); res.Changed {
		t.Error("zero move budget still changed the assignment")
	}
}

func TestPhase4PrefersHighWeightMoves(t *testing.T) {
	// Two hot ranges on t000: one narrow, one 4x wider, same load. The
	// narrow one gives the same benefit for a quarter of the churn.
	tasks := tasksN(2)
	ranges := []keyspace.RangeAssignment{
		{Start: 0, Replicas: []keyspace.Replica{{Task: "t000"}}},                      // wide: [0, 0.8)
		{Start: keyspace.Size / 10 * 8, Replicas: []keyspace.Replica{{Task: "t000"}}}, // narrow [0.8, 0.9)
		{Start: keyspace.Size / 10 * 9, Replicas: []keyspace.Replica{{Task: "t001"}}}, // [0.9, 1)
	}
	prev, err := balancer.NewAssignment(nil, tasks, ranges)
	if err != nil {
		t.Fatal(err)
	}
	narrow := prev.Range(1)
	wide := prev.Range(0)
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 1, Load: []keyspace.RangeLoad{
		{Range: wide, Load: 10}, {Range: narrow, Load: 10}, {Range: prev.Range(2), Load: 0},
	}}
	b := mustNew(t, balancer.Params{"merge_ranges_per_task": 1.0, "split_ranges_per_task": 1.0, "bootstrap_ranges_per_task": 1.0, "move_churn": 0.5, "min_imbalance": 1.0})
	a := balance(t, b, in).Assignment
	if a.Ranges[1].Replicas[0].Task != "t001" {
		t.Errorf("narrow hot range not moved: %+v", a.Ranges)
	}
	if a.Ranges[0].Replicas[0].Task != "t000" {
		t.Errorf("wide range moved though the narrow move already balances: %+v", a.Ranges)
	}
}

func TestPhase4AddAndRemoveReplica(t *testing.T) {
	// One enormous hot range on t000 alone, 3 tasks, up to 3 replicas.
	tasks := tasksN(3)
	prev, _ := balancer.NewAssignment(nil, tasks, []keyspace.RangeAssignment{
		{Start: 0, Replicas: []keyspace.Replica{{Task: "t000"}}},
		{Start: keyspace.Size / 2, Replicas: []keyspace.Replica{{Task: "t001"}}},
	})
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 3, Load: []keyspace.RangeLoad{
		{Range: prev.Range(0), Load: 90}, {Range: prev.Range(1), Load: 0},
	}}
	b := mustNew(t, balancer.Params{"merge_ranges_per_task": 1.0, "split_ranges_per_task": 1.0, "bootstrap_ranges_per_task": 1.0, "move_churn": 1.0, "min_imbalance": 1.0})
	res := balance(t, b, in)
	a := res.Assignment
	// 90 load spread over 3 replicas = 30 each: imbalance 1.
	if len(a.Ranges[0].Replicas) != 3 || !near(a.Stats.Imbalance, 1) {
		t.Errorf("replicas=%d imbalance=%v reason=%s", len(a.Ranges[0].Replicas), a.Stats.Imbalance, a.Stats.Reason)
	}
	// With MaxReplicas=1 the hot range can only be reassigned, which cannot help.
	in.MaxReplicas = 1
	res = balance(t, b, in)
	if len(res.Assignment.Ranges[0].Replicas) != 1 {
		t.Error("exceeded MaxReplicas")
	}
}

func TestPhase4RemoveReplicaOfOverReplicatedRange(t *testing.T) {
	// A cold range replicated onto the hottest task: dropping that replica
	// moves its share off the hot task onto the others. Neither range is
	// hot (no load per replica above a task's fair 15), so this is the
	// paper's ungated phase 4: replicate_above 0.
	tasks := tasksN(2)
	prev, _ := balancer.NewAssignment(nil, tasks, []keyspace.RangeAssignment{
		{Start: 0, Replicas: []keyspace.Replica{{Task: "t000"}, {Task: "t001"}}},
		{Start: keyspace.Size / 2, Replicas: []keyspace.Replica{{Task: "t000"}}},
	})
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 2, Load: []keyspace.RangeLoad{
		{Range: prev.Range(0), Load: 20}, {Range: prev.Range(1), Load: 0},
	}}
	// Loads: t000=10, t001=10: already balanced; make range 1 carry 10 on t000.
	in.Load[1].Load = 10 // t000=20 t001=10
	b := mustNew(t, balancer.Params{"merge_ranges_per_task": 1.0, "split_ranges_per_task": 1.0, "bootstrap_ranges_per_task": 1.0, "move_churn": 1.0, "min_imbalance": 1.0, "replicate_above": 0.0, "unreplicate_below": 0.0})
	a := balance(t, b, in).Assignment
	// Best: add t001 to range 1 -> 15/15, or drop t000 from range 0 -> 10/20 (worse). Expect 15/15.
	if !near(a.Stats.Imbalance, 1) {
		t.Errorf("imbalance = %v, reason %s", a.Stats.Imbalance, a.Stats.Reason)
	}
}

func TestPhase3MergesColdAdjacentRanges(t *testing.T) {
	// 4 tasks, bootstrap 8 ranges each, merge target 2: there are 32 ranges
	// and everything is equally cold, so merging proceeds until 8 are left
	// (2 per task) or the 1% churn budget (here: free, owners are equal) ...
	tasks := tasksN(2)
	ranges := make([]keyspace.RangeAssignment, 8)
	for i, s := range balancer.EvenStarts(8) {
		ranges[i] = keyspace.RangeAssignment{Start: s, Replicas: []keyspace.Replica{{Task: tasks[(i/2)%2].ID}}} // pairs share an owner
	}
	prev, _ := balancer.NewAssignment(nil, tasks, ranges)
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 1,
		Load: loadOf(prev, func(int, keyspace.Range) float64 { return 1 })}
	// Hysteresis off so phase 3 runs even though load is perfectly balanced.
	b := mustNew(t, balancer.Params{"merge_ranges_per_task": 2.0, "split_ranges_per_task": 4.0, "bootstrap_ranges_per_task": 2.0, "min_imbalance": 1.0, "merge_churn": 0.0})
	res := balance(t, b, in)
	// Mean range load is 1; merging a pair gives 2 which is not below the mean.
	if res.Changed {
		t.Errorf("merged ranges whose combined load equals the mean (reason %s)", res.Assignment.Stats.Reason)
	}
	// Make half the ranges hot so the cold pairs qualify.
	in.Load = loadOf(prev, func(i int, _ keyspace.Range) float64 {
		if i < 4 {
			return 0.1
		}
		return 10
	})
	res = balance(t, b, in)
	if !res.Changed {
		t.Fatal("cold same-owner pairs were not merged")
	}
	a := res.Assignment
	if got := len(a.Ranges); got >= 8 || got < 4 {
		t.Errorf("ranges = %d", got)
	}
	if churn := keyspace.KeyChurn(prev, a); churn > 1e-12 {
		t.Errorf("merging same-owner ranges moved keys: churn %v", churn)
	}
}

func TestPhase3BudgetAndBounds(t *testing.T) {
	// Adjacent ranges with different owners: merging costs the narrower
	// range's width. Budget 0.01 over 100 ranges of 0.01 each: at most 1 merge.
	tasks := tasksN(2)
	ranges := make([]keyspace.RangeAssignment, 100)
	for i, s := range balancer.EvenStarts(100) {
		ranges[i] = keyspace.RangeAssignment{Start: s, Replicas: []keyspace.Replica{{Task: tasks[i%2].ID}}}
	}
	prev, _ := balancer.NewAssignment(nil, tasks, ranges)
	// Every range has the same tiny load except the last few: pairs are cold
	// relative to the mean.
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 1,
		Load: loadOf(prev, func(i int, _ keyspace.Range) float64 {
			if i >= 96 && i%2 == 1 { // all hot load on t001, so t000 can receive merges
				return 500
			}
			return 1
		})}
	// min_improvement 0: phase 3 alone improves nothing, and this test is
	// about its budget (TestImmaterialRoundIsHeld covers the hold).
	b := mustNew(t, balancer.Params{"merge_ranges_per_task": 10.0, "split_ranges_per_task": 10.0, "bootstrap_ranges_per_task": 10.0, "min_imbalance": 1.0, "move_churn": 0.0, "min_improvement": 0.0})
	a := balance(t, b, in).Assignment
	// One paid merge (0.01 of the key space), plus one free merge of the
	// result with the next same-owner range; a third would cost another 0.01.
	if got := len(a.Ranges); got != 98 {
		t.Errorf("ranges = %d, want 98", got)
	}
	if churn := keyspace.KeyChurn(prev, a); churn > 0.01+1e-9 {
		t.Errorf("churn %v exceeds the merge budget", churn)
	}
	// The merge target is a floor: never merge below it.
	b = mustNew(t, balancer.Params{"merge_ranges_per_task": 49.0, "split_ranges_per_task": 49.0, "bootstrap_ranges_per_task": 10.0, "min_imbalance": 1.0, "move_churn": 0.0, "merge_churn": 1.0, "min_improvement": 0.0})
	a = balance(t, b, in).Assignment
	if got := len(a.Ranges); got < 49*2 {
		t.Errorf("merged below the floor: %d ranges", got)
	}
}

// TestImmaterialRoundIsHeld: a round whose merges and moves cost churn but
// do not improve the projected imbalance by min_improvement (and do not
// reach the trigger) is undone; only free merges and splits remain.
func TestImmaterialRoundIsHeld(t *testing.T) {
	// The same layout as TestPhase3BudgetAndBounds: paid merges are
	// available, nothing a move or merge can do lowers t001's load.
	tasks := tasksN(2)
	ranges := make([]keyspace.RangeAssignment, 100)
	for i, s := range balancer.EvenStarts(100) {
		ranges[i] = keyspace.RangeAssignment{Start: s, Replicas: []keyspace.Replica{{Task: tasks[i%2].ID}}}
	}
	prev, _ := balancer.NewAssignment(nil, tasks, ranges)
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 1,
		Load: loadOf(prev, func(i int, _ keyspace.Range) float64 {
			if i >= 96 && i%2 == 1 {
				return 500
			}
			return 1
		})}
	params := balancer.Params{"merge_ranges_per_task": 10.0, "split_ranges_per_task": 10.0, "bootstrap_ranges_per_task": 10.0, "min_imbalance": 1.0, "move_churn": 0.0}
	res := balance(t, mustNew(t, params), in)
	if churn := keyspace.KeyChurn(prev, res.Assignment); churn != 0 {
		t.Errorf("an immaterial round moved %v of the key space (%s)", churn, res.Assignment.Stats.Reason)
	}
	if !strings.Contains(res.Assignment.Stats.Reason, "held") {
		t.Errorf("reason %q does not say the round was held", res.Assignment.Stats.Reason)
	}
	// With moves allowed the round improves materially and is kept.
	params["move_churn"] = 0.5
	res = balance(t, mustNew(t, params), in)
	if keyspace.KeyChurn(prev, res.Assignment) == 0 || strings.Contains(res.Assignment.Stats.Reason, "held") {
		t.Errorf("a material round was held (%s)", res.Assignment.Stats.Reason)
	}
}

func TestPhase5SplitsHotRanges(t *testing.T) {
	tasks := tasksN(2)
	prev, _ := balancer.NewAssignment(nil, tasks, []keyspace.RangeAssignment{
		{Start: 0, Replicas: []keyspace.Replica{{Task: "t000"}}},
		{Start: keyspace.Size / 4, Replicas: []keyspace.Replica{{Task: "t001"}}},
		{Start: keyspace.Size / 2, Replicas: []keyspace.Replica{{Task: "t000"}}},
		{Start: keyspace.Size / 4 * 3, Replicas: []keyspace.Replica{{Task: "t001"}}},
	})
	// RangeAssignment 0 carries all the load: far above 2x the mean.
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 1, Load: []keyspace.RangeLoad{
		{Range: prev.Range(0), Load: 100}, {Range: prev.Range(1), Load: 1},
		{Range: prev.Range(2), Load: 1}, {Range: prev.Range(3), Load: 1},
	}}
	b := mustNew(t, balancer.Params{"merge_ranges_per_task": 1.0, "split_ranges_per_task": 6.0, "bootstrap_ranges_per_task": 1.0, "move_churn": 0.0, "min_imbalance": 1.0})
	res := balance(t, b, in)
	a := res.Assignment
	// Cap is 6 per task = 12 ranges; hot range splits repeatedly until its
	// halves are below 2x the mean range load or the cap is hit.
	if len(a.Ranges) <= 4 || len(a.Ranges) > 12 {
		t.Fatalf("ranges = %d", len(a.Ranges))
	}
	if churn := keyspace.KeyChurn(prev, a); churn != 0 {
		t.Errorf("splitting changed owners: churn %v", churn)
	}
	// Splits are at midpoints: the hot range [0, Size/4) is cut at Size/8,
	// and its halves (still hot) at Size/16 and 3*Size/16.
	starts := map[uint64]bool{}
	for _, s := range a.Ranges {
		starts[s.Start] = true
	}
	for _, want := range []uint64{keyspace.Size / 8, keyspace.Size / 16} {
		if !starts[want] {
			t.Errorf("no range starts at midpoint %#x", want)
		}
	}
	if len(a.Ranges) < 12 {
		// stopped early: the hottest remaining range must be below the threshold
		per := balancer.ProjectLoad(a.Ranges, in.Load)
		var total, hottest float64
		for _, l := range per {
			total += l
			hottest = max(hottest, l)
		}
		if hottest >= 2*total/float64(len(a.Ranges)) {
			t.Errorf("stopped splitting with hot range %v vs mean %v", hottest, total/float64(len(a.Ranges)))
		}
	}
}

func TestSplitStopsAtSingleKey(t *testing.T) {
	s := newState(tasksN(1), balancer.NewLoadProfile([]keyspace.RangeLoad{{Range: keyspace.Range{Start: 0, End: 1}, Load: 100}}), 1, 1)
	s.ranges = []workRange{{lo: 0, hi: 1, load: 100, reps: []int{0}}, {lo: 1, hi: keyspace.Size, load: 0, reps: []int{0}}}
	if n := s.split(2, 1000*len(s.tasks)); n != 0 {
		t.Errorf("split a 1-key range %d times", n)
	}
}

func TestPhase1OrphansGoToColdestTasks(t *testing.T) {
	b := mustNew(t, balancer.Params{"min_imbalance": 100.0}) // no load-driven phases
	tasks := tasksN(4)
	in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 1}
	first := balance(t, b, in).Assignment
	in.Previous = first
	in.Tasks = tasks[:3]
	res := balance(t, b, in)
	a := res.Assignment
	// Same ranges; only t003's ranges moved; every survivor ends up with the same load share (+-1 range).
	if len(a.Ranges) != len(first.Ranges) {
		t.Fatal("phase 1 changed boundaries")
	}
	counts := map[keyspace.TaskID]int{}
	for i, s := range a.Ranges {
		counts[s.Replicas[0].Task]++
		old := first.Ranges[i].Replicas[0].Task
		if old != "t003" && old != s.Replicas[0].Task {
			t.Errorf("range %d moved though its task stayed", i)
		}
	}
	if len(counts) != 3 || counts["t000"] < 66 || counts["t000"] > 68 {
		t.Errorf("survivor range counts %v", counts)
	}
	if !near(a.Stats.Imbalance, float64(counts["t000"])/(200.0/3)) && a.Stats.Imbalance > 1.03 {
		t.Errorf("imbalance after repair %v", a.Stats.Imbalance)
	}
}

func TestPhase2ReplicaBounds(t *testing.T) {
	b := mustNew(t, balancer.Params{"min_imbalance": 100.0})
	tasks := tasksN(4)
	in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 1}
	first := balance(t, b, in).Assignment
	in.Previous, in.MinReplicas, in.MaxReplicas = first, 3, 4
	up := balance(t, b, in)
	for i, s := range up.Assignment.Ranges {
		if len(s.Replicas) != 3 {
			t.Fatalf("range %d: %d replicas, want 3", i, len(s.Replicas))
		}
		if !s.HasTask(first.Ranges[i].Replicas[0].Task) {
			t.Fatalf("range %d lost its existing replica", i)
		}
	}
	in.Previous, in.MinReplicas, in.MaxReplicas = up.Assignment, 1, 2
	down := balance(t, b, in)
	for i, s := range down.Assignment.Ranges {
		if len(s.Replicas) != 2 {
			t.Fatalf("range %d: %d replicas, want 2", i, len(s.Replicas))
		}
	}
	// Bounds clamp to the task count.
	in.Previous, in.MinReplicas, in.MaxReplicas = nil, 5, 5
	for _, s := range balance(t, b, in).Assignment.Ranges {
		if len(s.Replicas) != 4 {
			t.Fatalf("replicas = %d, want 4 (task count)", len(s.Replicas))
		}
	}
}

func TestMembershipOnly(t *testing.T) {
	b := mustNew(t, nil)
	tasks := tasksN(5)
	in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 1}
	first := balance(t, b, in).Assignment
	// Wildly skewed load: a normal rebalance would move things.
	in.Previous = first
	in.Load = loadOf(first, func(i int, _ keyspace.Range) float64 {
		if first.Ranges[i].Replicas[0].Task == "t000" {
			return 100
		}
		return 0.01
	})
	if full := balance(t, b, in); !full.Changed {
		t.Fatal("test premise: a full rebalance should change something")
	}
	in.MembershipOnly = true
	if res := balance(t, b, in); res.Changed {
		t.Error("MembershipOnly changed an assignment with no membership change")
	}
	// A task leaves: exactly its ranges move, boundaries stay.
	in.Tasks = tasks[:4]
	res := balance(t, b, in)
	a := res.Assignment
	if len(a.Ranges) != len(first.Ranges) {
		t.Fatal("MembershipOnly changed range boundaries")
	}
	for i, s := range first.Ranges {
		if s.Replicas[0].Task != "t004" && !a.Ranges[i].HasTask(s.Replicas[0].Task) {
			t.Fatalf("range %d moved though its replica stayed", i)
		}
		if a.Ranges[i].HasTask("t004") {
			t.Fatalf("range %d still on the departed task", i)
		}
	}
	// A task joins: nothing moves.
	in.Previous, in.Tasks = a, tasksN(7)
	if res := balance(t, b, in); res.Changed {
		t.Error("MembershipOnly moved ranges to a joining task")
	}
}

func TestHeterogeneousCapacity(t *testing.T) {
	// A task with 3x capacity should end up with ~3x the load.
	tasks := tasksN(2)
	tasks[0].Capacity = 3
	b := mustNew(t, nil)
	in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 1}
	var prev *keyspace.Assignment
	for round := 0; round < 6; round++ {
		in.Previous = prev
		if prev != nil {
			in.Load = loadOf(prev, func(_ int, r keyspace.Range) float64 { return r.Fraction() * 100 })
		}
		res := balance(t, b, in)
		prev = res.Assignment
		prev.Generation++
	}
	per := balancer.ProjectLoad(prev.Ranges, loadOf(prev, func(_ int, r keyspace.Range) float64 { return r.Fraction() * 100 }))
	loads := balancer.TaskLoads(prev.Ranges, per)
	if ratio := loads["t000"] / loads["t001"]; math.Abs(ratio-3) > 0.5 {
		t.Errorf("load ratio %v, want ~3 (loads %v)", ratio, loads)
	}
	if prev.Stats.Imbalance > 1.15 {
		t.Errorf("capacity-normalized imbalance = %v", prev.Stats.Imbalance)
	}
}

func TestDeterministicAndOrderIndependent(t *testing.T) {
	r := rand.New(rand.NewSource(21))
	b := mustNew(t, nil)
	tasks := tasksN(12)
	in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 2}
	first := balance(t, b, in).Assignment
	in.Previous = first
	in.Load = loadOf(first, func(i int, rg keyspace.Range) float64 { return rg.Fraction() * (1 + float64(i%7)*float64(i%7)) * 100 })
	want := balance(t, b, in)
	for k := 0; k < 20; k++ {
		in2 := in
		in2.Tasks = append([]keyspace.Task(nil), in.Tasks...)
		r.Shuffle(len(in2.Tasks), func(i, j int) { in2.Tasks[i], in2.Tasks[j] = in2.Tasks[j], in2.Tasks[i] })
		in2.Load = append([]keyspace.RangeLoad(nil), in.Load...)
		r.Shuffle(len(in2.Load), func(i, j int) { in2.Load[i], in2.Load[j] = in2.Load[j], in2.Load[i] })
		got := balance(t, b, in2)
		if !balancer.SameAssignment(want.Assignment, got.Assignment) || got.Changed != want.Changed {
			t.Fatalf("run %d differs from the first", k)
		}
		if got.Assignment.Stats != want.Assignment.Stats {
			t.Fatalf("stats differ: %+v vs %+v", got.Assignment.Stats, want.Assignment.Stats)
		}
		for i := range got.Assignment.Ranges {
			for j, rep := range got.Assignment.Ranges[i].Replicas {
				if rep != want.Assignment.Ranges[i].Replicas[j] {
					t.Fatalf("replica order differs at range %d", i)
				}
			}
		}
	}
}

func TestStatsImbalanceMatchesModel(t *testing.T) {
	b := mustNew(t, nil)
	in := balancer.Input{Tasks: tasksN(6), MinReplicas: 1, MaxReplicas: 2}
	first := balance(t, b, in).Assignment
	in.Previous = first
	in.Load = loadOf(first, func(i int, r keyspace.Range) float64 { return float64(i%5+1) * r.Fraction() * 1000 })
	res := balance(t, b, in)
	want := balancer.AssignmentImbalance(in.Tasks, res.Assignment, balancer.NewLoadProfile(in.Load))
	if !near(res.Assignment.Stats.Imbalance, want) {
		t.Errorf("Stats.Imbalance = %v, recomputed %v", res.Assignment.Stats.Imbalance, want)
	}
	if !near(res.Assignment.Stats.TotalLoad, balancer.NewLoadProfile(in.Load).Reported()) {
		t.Errorf("TotalLoad = %v", res.Assignment.Stats.TotalLoad)
	}
	if res.Assignment.Stats.Reason == "" {
		t.Error("no reason")
	}
}

func TestHysteresisSkipsLoadDrivenPhases(t *testing.T) {
	b := mustNew(t, balancer.Params{"min_imbalance": 1.5})
	in := balancer.Input{Tasks: tasksN(4), MinReplicas: 1, MaxReplicas: 1}
	first := balance(t, b, in).Assignment
	in.Previous = first
	// Mild skew: imbalance ~1.2, under 1.5.
	in.Load = loadOf(first, func(i int, r keyspace.Range) float64 {
		if first.Ranges[i].Replicas[0].Task == "t000" {
			return 1.8
		}
		return 1
	})
	if res := balance(t, b, in); res.Changed {
		t.Errorf("rebalanced below the hysteresis threshold: %s", res.Assignment.Stats.Reason)
	}
	b2 := mustNew(t, balancer.Params{"min_imbalance": 1.0})
	if res := balance(t, b2, in); !res.Changed {
		t.Error("with hysteresis off the skew should be corrected")
	}
}

func TestRejectsBadInput(t *testing.T) {
	b := mustNew(t, nil)
	for name, in := range map[string]balancer.Input{
		"no tasks":   {MinReplicas: 1, MaxReplicas: 1},
		"bad bounds": {Tasks: tasksN(1), MinReplicas: 2, MaxReplicas: 1},
	} {
		if _, err := b.Balance(in); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

func TestSingleTask(t *testing.T) {
	b := mustNew(t, nil)
	in := balancer.Input{Tasks: tasksN(1), MinReplicas: 2, MaxReplicas: 3}
	first := balance(t, b, in).Assignment
	in.Previous = first
	in.Load = loadOf(first, func(i int, r keyspace.Range) float64 { return float64(i) })
	if res := balance(t, b, in); res.Changed && len(res.Assignment.Ranges) < 1 {
		t.Error("broken")
	}
}

// TestRandomizedInvariants drives the balancer through random membership,
// replica-bound and load changes, checking the contract every round.
func TestRandomizedInvariants(t *testing.T) {
	for seed := int64(0); seed < 40; seed++ {
		r := rand.New(rand.NewSource(seed))
		cfg := DefaultConfig()
		cfg.MergeRangesPerTask = 1 + r.Intn(6)
		cfg.SplitRangesPerTask = cfg.MergeRangesPerTask + r.Intn(10)
		cfg.BootstrapRangesPerTask = 1 + r.Intn(cfg.SplitRangesPerTask)
		cfg.MoveChurn = r.Float64() * 0.3
		cfg.MergeChurn = r.Float64() * 0.05
		cfg.MinImbalance = 1 + r.Float64()*0.1
		b, err := NewWithConfig(cfg)
		if err != nil {
			t.Fatal(err)
		}
		n := 2 + r.Intn(10)
		minR := 1 + r.Intn(2)
		maxR := minR + r.Intn(3)
		var prev *keyspace.Assignment
		for round := 0; round < 25; round++ {
			n = max(1, min(25, n+r.Intn(5)-2))
			tasks := tasksN(n)
			for i := range tasks {
				tasks[i].Capacity = float64(1 + r.Intn(3))
			}
			in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: minR, MaxReplicas: maxR, MembershipOnly: r.Intn(4) == 0}
			if prev != nil && r.Intn(5) > 0 {
				in.Load = loadOf(prev, func(int, keyspace.Range) float64 {
					if r.Intn(10) == 0 {
						return r.Float64() * 1000
					}
					return r.Float64()
				})
				if r.Intn(4) == 0 { // some ranges unreported
					in.Load = in.Load[:len(in.Load)/2]
				}
			}
			res, err := b.Balance(in)
			if err != nil {
				t.Fatalf("seed %d round %d: %v", seed, round, err)
			}
			if err := balancer.CheckResult(in, res); err != nil {
				t.Fatalf("seed %d round %d: %v", seed, round, err)
			}
			a := res.Assignment
			if prev != nil && res.Changed == balancer.SameAssignment(prev, a) {
				t.Fatalf("seed %d round %d: Changed=%v but SameAssignment=%v", seed, round, res.Changed, !res.Changed)
			}
			if im := a.Stats.Imbalance; im < 1-1e-9 || math.IsNaN(im) {
				t.Fatalf("seed %d round %d: imbalance %v", seed, round, im)
			}
			// RangeAssignment counts honour the caps for load-driven changes: splitting
			// never pushes the count past the cap, merging never below the floor.
			if prev != nil && !in.MembershipOnly && len(a.Ranges) > len(prev.Ranges) {
				if lim := cfg.SplitRangesPerTask * n; len(a.Ranges) > max(lim, len(prev.Ranges)) {
					t.Fatalf("seed %d round %d: %d ranges exceeds split cap %d", seed, round, len(a.Ranges), lim)
				}
			}
			if prev != nil && len(a.Ranges) < len(prev.Ranges) {
				if floor := cfg.MergeRangesPerTask * n; len(a.Ranges) < floor {
					t.Fatalf("seed %d round %d: merged to %d ranges, below floor %d", seed, round, len(a.Ranges), floor)
				}
			}
			if prev != nil && in.MembershipOnly && len(a.Ranges) != len(prev.Ranges) {
				t.Fatalf("seed %d round %d: MembershipOnly changed range count", seed, round)
			}
			a.Generation++
			keyspace.StampSince(prev, a)
			prev = a
		}
	}
}

// TestChurnBounds checks that choices (everything past phases 1-2) stay
// within merge_churn + move_churn of the key space. The budget charges a
// pure replica removal width/|replicas| while keyspace.KeyChurn counts the
// whole range, so KeyChurn is bounded exactly only without replication and
// by MaxReplicas times the budget with it.
func TestChurnBounds(t *testing.T) {
	testkit.Slow(t, "30 seeds x 10 rounds of 8 tasks x 50 ranges")
	for seed := int64(0); seed < 30; seed++ {
		r := rand.New(rand.NewSource(1000 + seed))
		b := mustNew(t, nil)
		tasks := tasksN(8)
		maxR := 1 + int(seed%2)*2
		in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: maxR}
		prev := balance(t, b, in).Assignment
		for round := 0; round < 10; round++ {
			in.Previous = prev
			hot := r.Intn(len(prev.Ranges))
			in.Load = loadOf(prev, func(i int, rg keyspace.Range) float64 {
				if i%len(prev.Ranges) == hot {
					return 1000
				}
				return r.Float64() * 10
			})
			res := balance(t, b, in)
			if c := keyspace.KeyChurn(prev, res.Assignment); c > float64(maxR)*(0.01+0.09)+1e-9 {
				t.Fatalf("seed %d round %d (max replicas %d): churn %v exceeds merge+move budget", seed, round, maxR, c)
			}
			prev = res.Assignment
		}
	}
}

func BenchmarkBalance1000Tasks(b *testing.B) {
	const nTasks, perTask = 1000, 100
	tasks := tasksN(nTasks)
	bal := mustNew(b, balancer.Params{"bootstrap_ranges_per_task": float64(perTask)})
	first := balance(b, bal, balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 3})
	prev := first.Assignment
	r := rand.New(rand.NewSource(1))
	weights := make([]float64, len(prev.Ranges))
	for i := range weights {
		weights[i] = 1 / math.Pow(float64(1+r.Intn(len(weights))), 0.8)
	}
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 3,
		Load: loadOf(prev, func(i int, _ keyspace.Range) float64 { return weights[i] * 1e4 })}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := bal.Balance(in); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBalanceBalanced1000Tasks(b *testing.B) {
	tasks := tasksN(1000)
	bal := mustNew(b, balancer.Params{"bootstrap_ranges_per_task": 100.0})
	prev := balance(b, bal, balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 1}).Assignment
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 1,
		Load: loadOf(prev, func(int, keyspace.Range) float64 { return 1 })}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := bal.Balance(in); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkBalanceSteadyState is a mildly skewed job already at ~100 ranges
// per task: the case a running control plane sees every rebalance interval.
func BenchmarkBalanceSteadyState1000Tasks(b *testing.B) {
	tasks := tasksN(1000)
	bal := mustNew(b, balancer.Params{"bootstrap_ranges_per_task": 100.0})
	prev := balance(b, bal, balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 3}).Assignment
	r := rand.New(rand.NewSource(2))
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 3,
		Load: loadOf(prev, func(_ int, rg keyspace.Range) float64 { return rg.Fraction() * 1e5 * (0.5 + r.Float64()) })}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := bal.Balance(in); err != nil {
			b.Fatal(err)
		}
	}
}
