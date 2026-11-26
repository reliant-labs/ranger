package weightedmove

import (
	"fmt"
	"math"
	"math/rand"
	"runtime"
	"strings"
	"testing"

	"github.com/reliant-labs/forge/pkg/testkit"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func TestConfigBounds(t *testing.T) {
	inf, nan := math.Inf(1), math.NaN()
	tests := []struct {
		name string
		p    balancer.Params
		want string // substring of the error; "" means accepted
	}{
		{"defaults", nil, ""},
		{"max per-task limits", balancer.Params{"merge_ranges_per_task": 10000.0, "split_ranges_per_task": 10000.0, "bootstrap_ranges_per_task": 10000.0}, ""},
		{"split above bound", balancer.Params{"split_ranges_per_task": 10001.0}, "split_ranges_per_task"},
		{"split 1e15", balancer.Params{"split_ranges_per_task": 1e15}, "split_ranges_per_task"},
		{"split 2^53", balancer.Params{"split_ranges_per_task": float64(1 << 53)}, "split_ranges_per_task"},
		{"split beyond int", balancer.Params{"split_ranges_per_task": 1e300}, "split_ranges_per_task"},
		{"merge above bound", balancer.Params{"merge_ranges_per_task": 10001.0, "split_ranges_per_task": 10001.0}, "merge_ranges_per_task"},
		{"merge 1e18", balancer.Params{"merge_ranges_per_task": 1e18, "split_ranges_per_task": 1e18}, "merge_ranges_per_task"},
		{"merge negative", balancer.Params{"merge_ranges_per_task": -5.0}, "merge_ranges_per_task"},
		{"bootstrap above bound", balancer.Params{"merge_ranges_per_task": 1.0, "split_ranges_per_task": 10000.0, "bootstrap_ranges_per_task": 10001.0}, "bootstrap_ranges_per_task"},
		{"bootstrap 1e15", balancer.Params{"bootstrap_ranges_per_task": 1e15}, "bootstrap_ranges_per_task"},
		{"merge churn NaN", balancer.Params{"merge_churn": nan}, "merge_churn"},
		{"merge churn +Inf", balancer.Params{"merge_churn": inf}, "merge_churn"},
		{"merge churn -Inf", balancer.Params{"merge_churn": -inf}, "merge_churn"},
		{"merge churn 1.0001", balancer.Params{"merge_churn": 1.0001}, "merge_churn"},
		{"merge churn 1", balancer.Params{"merge_churn": 1.0}, ""},
		{"merge churn 0", balancer.Params{"merge_churn": 0.0}, ""},
		{"move churn NaN", balancer.Params{"move_churn": nan}, "move_churn"},
		{"move churn 1e300", balancer.Params{"move_churn": 1e300}, "move_churn"},
		{"move churn negative", balancer.Params{"move_churn": -1e-9}, "move_churn"},
		{"hot factor NaN", balancer.Params{"split_hot_factor": nan}, "split_hot_factor"},
		{"hot factor +Inf", balancer.Params{"split_hot_factor": inf}, "split_hot_factor"},
		{"hot factor 1e7", balancer.Params{"split_hot_factor": 1e7}, "split_hot_factor"},
		{"hot factor 0", balancer.Params{"split_hot_factor": 0.0}, "split_hot_factor"},
		{"hot factor 1", balancer.Params{"split_hot_factor": 1.0}, ""},
		{"hot factor at bound", balancer.Params{"split_hot_factor": MaxSplitHotFactor}, ""},
		{"min imbalance NaN", balancer.Params{"min_imbalance": nan}, "min_imbalance"},
		{"min imbalance +Inf", balancer.Params{"min_imbalance": inf}, "min_imbalance"},
		{"min imbalance 1e9", balancer.Params{"min_imbalance": 1e9}, "min_imbalance"},
		{"min imbalance 0.99", balancer.Params{"min_imbalance": 0.99}, "min_imbalance"},
		{"max total ranges 0", balancer.Params{"max_total_ranges": 0.0}, "max_total_ranges"},
		{"max total ranges negative", balancer.Params{"max_total_ranges": -1.0}, "max_total_ranges"},
		{"max total ranges above wire limit", balancer.Params{"max_total_ranges": float64(keyspace.MaxWireRanges) + 1}, "max_total_ranges"},
		{"max total ranges 1e18", balancer.Params{"max_total_ranges": 1e18}, "max_total_ranges"},
		{"max total ranges at wire limit", balancer.Params{"max_total_ranges": float64(keyspace.MaxWireRanges)}, ""},
		{"max total ranges 1", balancer.Params{"max_total_ranges": 1.0}, ""},
		{"string value", balancer.Params{"move_churn": "0.1"}, "move_churn"},
		{"bool value", balancer.Params{"min_imbalance": true}, "min_imbalance"},
		{"nil value", balancer.Params{"min_imbalance": nil}, "min_imbalance"},
	}
	for _, tt := range tests {
		_, err := New(tt.p)
		switch {
		case tt.want == "" && err != nil:
			t.Errorf("%s: rejected: %v", tt.name, err)
		case tt.want != "" && err == nil:
			t.Errorf("%s: accepted %v", tt.name, tt.p)
		case tt.want != "" && !strings.Contains(err.Error(), tt.want):
			t.Errorf("%s: error %q does not name %q", tt.name, err, tt.want)
		}
	}
	// NewWithConfig re-validates an explicit Config, e.g. a zero one.
	if _, err := NewWithConfig(Config{}); err == nil {
		t.Error("zero Config accepted")
	}
	if _, err := NewWithConfig(DefaultConfig()); err != nil {
		t.Error(err)
	}
}

// heapMB is the live heap after a GC, for checking a step stays small.
func heapMB() float64 {
	var m runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m)
	return float64(m.HeapAlloc) / (1 << 20)
}

func TestExtremeValidParamsStayBounded(t *testing.T) {
	testkit.Slow(t, "balances a job at the upper bound of every parameter, up to 60k ranges")
	// Every parameter set below passes Validate at its bound; balancing a
	// sizeable job under it must finish promptly, inside max_total_ranges,
	// and without a huge allocation (the C1 failure was make(cap=limit*tasks)).
	extremes := []balancer.Params{
		{"merge_ranges_per_task": 10000.0, "split_ranges_per_task": 10000.0, "bootstrap_ranges_per_task": 10000.0},
		{"merge_ranges_per_task": 1.0, "split_ranges_per_task": 10000.0, "bootstrap_ranges_per_task": 10000.0, "max_total_ranges": 5000.0},
		{"merge_ranges_per_task": 1.0, "split_ranges_per_task": 10000.0, "bootstrap_ranges_per_task": 1.0, "split_hot_factor": 1.0, "min_imbalance": 1.0},
		{"merge_ranges_per_task": 10000.0, "split_ranges_per_task": 10000.0, "bootstrap_ranges_per_task": 1.0, "merge_churn": 1.0, "move_churn": 1.0},
		{"max_total_ranges": 1.0},
		{"max_total_ranges": float64(keyspace.MaxWireRanges), "split_ranges_per_task": 10000.0},
		{"split_hot_factor": MaxSplitHotFactor, "min_imbalance": MaxMinImbalance},
	}
	r := rand.New(rand.NewSource(7))
	for i, p := range extremes {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			b := mustNew(t, p)
			cfg := b.cfg
			tasks := tasksN(6)
			before := heapMB()
			in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 2}
			res := balance(t, b, in) // bootstrap
			// Bootstrap may split too (min_imbalance 1 runs the load-driven
			// phases on it), so the bound is the split limit.
			limit := cfg.rangeLimit(cfg.SplitRangesPerTask, len(tasks))
			if got := len(res.Assignment.Ranges); got > max(limit, 1) {
				t.Fatalf("bootstrap made %d ranges, limit %d", got, limit)
			}
			prev := res.Assignment
			for round := 0; round < 4; round++ {
				in.Previous = prev
				hot := r.Intn(len(prev.Ranges))
				in.Load = loadOf(prev, func(i int, rg keyspace.Range) float64 {
					if i == hot {
						return 1e6
					}
					return r.Float64() * 10
				})
				res = balance(t, b, in)
				if got, cap := len(res.Assignment.Ranges), cfg.MaxTotalRanges; got > max(cap, len(prev.Ranges)) {
					t.Fatalf("round %d: %d ranges over max_total_ranges %d", round, got, cap)
				}
				prev = res.Assignment
			}
			if grew := heapMB() - before; grew > 600 {
				t.Errorf("live heap grew by %.0f MB", grew)
			}
		})
	}
}

func TestMaxTotalRangesCapsBootstrapAndSplit(t *testing.T) {
	// 20 tasks x 50 ranges would be 1000 ranges; the cap says 100.
	b := mustNew(t, balancer.Params{"max_total_ranges": 100.0})
	in := balancer.Input{Tasks: tasksN(20), MinReplicas: 1, MaxReplicas: 1}
	res := balance(t, b, in)
	if got := len(res.Assignment.Ranges); got != 100 {
		t.Fatalf("bootstrap: %d ranges, want 100", got)
	}
	// Skewed load that would split a lot: stays at the cap.
	prev := res.Assignment
	in.Previous = prev
	in.Load = loadOf(prev, func(i int, _ keyspace.Range) float64 {
		if i < 5 {
			return 1e5
		}
		return 1
	})
	res = balance(t, b, in)
	if got := len(res.Assignment.Ranges); got > 100 {
		t.Errorf("split went to %d ranges, over max_total_ranges 100", got)
	}
	// The cap below the task count still bootstraps a valid assignment: one
	// range per task is not required, only a valid cover.
	b = mustNew(t, balancer.Params{"max_total_ranges": 3.0})
	res = balance(t, b, balancer.Input{Tasks: tasksN(10), MinReplicas: 2, MaxReplicas: 2})
	if got := len(res.Assignment.Ranges); got != 3 {
		t.Errorf("tiny cap: %d ranges, want 3", got)
	}
}

func TestMaxTotalRangesMergesDownAnOversizedAssignment(t *testing.T) {
	// A previous assignment already above max_total_ranges (the operator
	// lowered the cap) is merged toward it by load-driven rounds, as far as
	// the merge churn budget allows.
	big := mustNew(t, balancer.Params{"bootstrap_ranges_per_task": 100.0, "merge_ranges_per_task": 100.0, "split_ranges_per_task": 100.0})
	in := balancer.Input{Tasks: tasksN(10), MinReplicas: 1, MaxReplicas: 1}
	prev := balance(t, big, in).Assignment
	if len(prev.Ranges) != 1000 {
		t.Fatalf("setup: %d ranges", len(prev.Ranges))
	}
	small := mustNew(t, balancer.Params{"merge_ranges_per_task": 1.0, "merge_churn": 1.0, "max_total_ranges": 200.0, "bootstrap_ranges_per_task": 1.0})
	in.Previous = prev
	in.Load = loadOf(prev, func(i int, rg keyspace.Range) float64 { return rg.Fraction() * 1000 * (0.5 + float64(i%7)/7) })
	res := balance(t, small, in)
	if got := len(res.Assignment.Ranges); got >= len(prev.Ranges) {
		t.Errorf("no merging toward the cap: %d ranges", got)
	}
}

func TestHostileCapacities(t *testing.T) {
	for _, c := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -5, 0, 1e-300, 1e300, math.MaxFloat64, math.SmallestNonzeroFloat64} {
		tasks := tasksN(4)
		tasks[0].Capacity = c
		b := mustNew(t, nil)
		in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 1}
		prev := balance(t, b, in).Assignment
		// All the load on ranges of one task, so unless balancing runs the
		// imbalance stays high.
		in.Previous = prev
		in.Load = loadOf(prev, func(i int, _ keyspace.Range) float64 {
			if i%4 == 1 {
				return 1000
			}
			return 1
		})
		res := balance(t, b, in)
		im := res.Assignment.Stats.Imbalance
		if math.IsNaN(im) || math.IsInf(im, 0) || im < 1 {
			t.Errorf("capacity %v: imbalance %v", c, im)
		}
		if !res.Changed {
			t.Errorf("capacity %v: a skewed job was not rebalanced (%s)", c, res.Assignment.Stats.Reason)
		}
	}
	// A NaN or infinite capacity behaves exactly as capacity 1.
	base := balancer.Input{Tasks: tasksN(4), MinReplicas: 1, MaxReplicas: 1}
	b := mustNew(t, nil)
	prev := balance(t, b, base).Assignment
	load := loadOf(prev, func(i int, _ keyspace.Range) float64 { return float64(1 + i%9*i%5) })
	run := func(c float64) balancer.Result {
		in := base
		in.Tasks = tasksN(4)
		in.Tasks[2].Capacity = c
		in.Previous, in.Load = prev, load
		return balance(t, b, in)
	}
	want := run(1)
	for _, c := range []float64{math.NaN(), math.Inf(1), -2, 0} {
		got := run(c)
		if !balancer.SameAssignment(want.Assignment, got.Assignment) || want.Assignment.Stats.Imbalance != got.Assignment.Stats.Imbalance {
			t.Errorf("capacity %v differs from capacity 1", c)
		}
	}
}

func TestHostileLoadsDoNotDisableBalancing(t *testing.T) {
	b := mustNew(t, nil)
	in := balancer.Input{Tasks: tasksN(5), MinReplicas: 1, MaxReplicas: 1}
	prev := balance(t, b, in).Assignment
	in.Previous = prev
	skew := func(i int, _ keyspace.Range) float64 {
		if i < 10 {
			return 1000
		}
		return 1
	}
	good := loadOf(prev, skew)
	for name, extra := range map[string][]keyspace.RangeLoad{
		"+Inf range":          {{Range: keyspace.Range{Start: 0, End: 10}, Load: math.Inf(1)}},
		"NaN range":           {{Range: keyspace.Range{Start: 0, End: 10}, Load: math.NaN()}},
		"max float overlap":   {{Range: keyspace.Range{Start: 0, End: keyspace.Size}, Load: math.MaxFloat64}, {Range: keyspace.Range{Start: 0, End: keyspace.Size}, Load: math.MaxFloat64}},
		"1.5e308 overlapping": {{Range: keyspace.Range{Start: 0, End: keyspace.Size / 2}, Load: 1.5e308}, {Range: keyspace.Range{Start: 0, End: keyspace.Size / 2}, Load: 1.5e308}},
	} {
		in.Load = append(append([]keyspace.RangeLoad(nil), good...), extra...)
		res, err := b.Balance(in)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if err := balancer.CheckResult(in, res); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		st := res.Assignment.Stats
		for _, v := range []float64{st.Imbalance, st.TotalLoad} {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				t.Errorf("%s: published non-finite stat %+v", name, st)
			}
		}
		if st.Imbalance < 1 {
			t.Errorf("%s: imbalance %v below 1", name, st.Imbalance)
		}
	}
	// Only hostile loads: treated as unmeasured, so balancing is by width and
	// the stat reports no imbalance.
	in.Load = []keyspace.RangeLoad{{Range: keyspace.Range{Start: 0, End: 10}, Load: math.Inf(1)}, {Range: keyspace.Range{Start: 10, End: 20}, Load: math.NaN()}}
	res := balance(t, b, in)
	if st := res.Assignment.Stats; st.TotalLoad != 0 || st.Imbalance != 1 {
		t.Errorf("unmeasured stats = %+v", st)
	}
}

func TestStatsImbalanceMeaning(t *testing.T) {
	// Three tasks hold 70%, 20% and 10% of the key space, because earlier
	// rounds tuned them to a load that is concentrated in the narrow ranges:
	// each range carries the same measured load.
	tasks := tasksN(3)
	prev := &keyspace.Assignment{Generation: 5, Tasks: map[keyspace.TaskID]keyspace.Task{}}
	for i, st := range []uint64{0, uint64(0.7 * float64(keyspace.Size)), uint64(0.9 * float64(keyspace.Size))} {
		prev.Ranges = append(prev.Ranges, keyspace.RangeAssignment{Start: st, Replicas: []keyspace.Replica{{Task: tasks[i].ID, Since: 5}}})
		prev.Tasks[tasks[i].ID] = tasks[i]
	}
	equal := func(i int, _ keyspace.Range) float64 { return 1000 }
	b := mustNew(t, nil)
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 1}

	// By width the assignment looks lopsided (the 2.28 / 2.46 the walkthrough
	// published after membership-only changes with no load)...
	if wide := balancer.AssignmentImbalance(tasks, prev, balancer.NewLoadProfile(nil)); wide < 2 {
		t.Fatalf("setup: width imbalance %v", wide)
	}
	// ... but with no load measured there is nothing to be imbalanced about:
	// the published imbalance is 1, the reason says why, and the tuned
	// assignment is left alone.
	for _, membershipOnly := range []bool{true, false} {
		in.MembershipOnly = membershipOnly
		res := balance(t, b, in)
		st := res.Assignment.Stats
		if st.Imbalance != 1 || st.TotalLoad != 0 || !strings.Contains(st.Reason, balancer.NoLoadNote) {
			t.Errorf("membershipOnly=%v: no-load stats = %+v", membershipOnly, st)
		}
	}

	// With load measured the stat is the model's: here the load is even.
	in.MembershipOnly = false
	in.Load = loadOf(prev, equal)
	res := balance(t, b, in)
	st := res.Assignment.Stats
	want := balancer.AssignmentImbalance(tasks, res.Assignment, balancer.NewLoadProfile(in.Load))
	if !near(st.Imbalance, want) || st.TotalLoad != 3000 || strings.Contains(st.Reason, balancer.NoLoadNote) {
		t.Errorf("measured: stats %+v, model imbalance %v", st, want)
	}
	if st.Imbalance > 1.0001 {
		t.Errorf("even measured load published as imbalance %v", st.Imbalance)
	}
}

func TestSimLikeRunsRespectMaxTotalRanges(t *testing.T) {
	// A long skewed run with churn in membership never exceeds the cap.
	const capRanges = 400
	b := mustNew(t, balancer.Params{"max_total_ranges": float64(capRanges), "bootstrap_ranges_per_task": 30.0})
	r := rand.New(rand.NewSource(3))
	n := 8
	in := balancer.Input{Tasks: tasksN(n), MinReplicas: 1, MaxReplicas: 2}
	prev := balance(t, b, in).Assignment
	for round := 0; round < 30; round++ {
		if round%7 == 3 {
			n += 4
		}
		in.Tasks = tasksN(n)
		in.Previous = prev
		hot := r.Intn(len(prev.Ranges))
		in.Load = loadOf(prev, func(i int, _ keyspace.Range) float64 {
			if i == hot {
				return 1e5
			}
			return r.Float64() * 50
		})
		prev = balance(t, b, in).Assignment
		if len(prev.Ranges) > capRanges {
			t.Fatalf("round %d: %d ranges over max_total_ranges %d", round, len(prev.Ranges), capRanges)
		}
	}
}
