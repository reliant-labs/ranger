package uniform

import (
	"fmt"
	"math"
	"math/rand"
	"testing"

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

func mustNew(t *testing.T, p balancer.Params) balancer.Balancer {
	t.Helper()
	b, err := New(p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func balance(t *testing.T, b balancer.Balancer, in balancer.Input) balancer.Result {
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

func TestRegistered(t *testing.T) {
	b, err := balancer.New("uniform", nil)
	if err != nil || b.Name() != "uniform" {
		t.Fatalf("New: %v %v", b, err)
	}
}

func TestParams(t *testing.T) {
	for _, bad := range []balancer.Params{
		{"nope": 1.0}, {"slices_per_task": "x"}, {"slices_per_task": 0.0}, {"slices_per_task": 1.5}, {"slices_per_task": -2.0},
		{"slices_per_task": 10001.0}, {"slices_per_task": 1e15}, {"slices_per_task": 1e300}, {"slices_per_task": math.NaN()}, {"slices_per_task": math.Inf(1)},
		{"max_total_slices": 0.0}, {"max_total_slices": -1.0}, {"max_total_slices": 1e18}, {"max_total_slices": float64(keyspace.MaxWireSlices) + 1}, {"max_total_slices": "x"},
	} {
		if _, err := New(bad); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
	for _, ok := range []balancer.Params{{"slices_per_task": 3.0}, {"slices_per_task": 10000.0}, {"max_total_slices": 1.0}, {"max_total_slices": float64(keyspace.MaxWireSlices)}} {
		if _, err := New(ok); err != nil {
			t.Errorf("%v: %v", ok, err)
		}
	}
}

func TestMaxTotalSlicesCapsBootstrap(t *testing.T) {
	b := mustNew(t, balancer.Params{"slices_per_task": 10000.0, "max_total_slices": 50.0})
	res, err := b.Balance(balancer.Input{Tasks: tasksN(100), MinReplicas: 1, MaxReplicas: 1})
	if err != nil {
		t.Fatal(err)
	}
	if got := len(res.Assignment.Slices); got != 50 {
		t.Errorf("%d slices, want the cap of 50", got)
	}
	if err := res.Assignment.Validate(); err != nil {
		t.Error(err)
	}
}

func TestNonFiniteCapacityAndLoad(t *testing.T) {
	tasks := tasksN(3)
	tasks[0].Capacity = math.NaN()
	tasks[1].Capacity = math.Inf(1)
	load := []keyspace.RangeLoad{{Range: keyspace.Range{Start: 0, End: 10}, Load: math.Inf(1)}, {Range: keyspace.Range{Start: 10, End: 20}, Load: math.NaN()}}
	in := balancer.Input{Tasks: tasks, Load: load, MinReplicas: 1, MaxReplicas: 1}
	res, err := mustNew(t, nil).Balance(in)
	if err != nil {
		t.Fatal(err)
	}
	if err := balancer.CheckResult(in, res); err != nil {
		t.Fatal(err)
	}
	if im := res.Assignment.Stats.Imbalance; math.IsNaN(im) || im < 1 {
		t.Errorf("imbalance %v", im)
	}
}

func TestBootstrap(t *testing.T) {
	// Input order must not matter: tasks are dealt out sorted by ID.
	tasks := tasksN(4)
	shuffled := []keyspace.Task{tasks[2], tasks[0], tasks[3], tasks[1]}
	in := balancer.Input{Tasks: shuffled, MinReplicas: 1, MaxReplicas: 1}
	res := balance(t, mustNew(t, balancer.Params{"slices_per_task": 4.0}), in)
	a := res.Assignment
	if !res.Changed || len(a.Slices) != 16 {
		t.Fatalf("changed=%v slices=%d", res.Changed, len(a.Slices))
	}
	for i, s := range a.Slices {
		if want := tasks[i%4].ID; s.Replicas[0].Task != want {
			t.Errorf("slice %d on %s, want %s", i, s.Replicas[0].Task, want)
		}
		if i > 0 && a.SliceRange(i).Width()-a.SliceRange(0).Width() > 1 && a.SliceRange(0).Width()-a.SliceRange(i).Width() > 1 {
			t.Errorf("slice %d is not equal width", i)
		}
	}
	if a.Stats.Balancer != "uniform" || a.Stats.Imbalance < 1 {
		t.Errorf("stats = %+v", a.Stats)
	}
	if got := a.Stats.Imbalance; got > 1.000001 {
		t.Errorf("equal widths, equal tasks: imbalance %v", got)
	}
}

func TestBootstrapDefaultSlicesAndReplicas(t *testing.T) {
	in := balancer.Input{Tasks: tasksN(5), MinReplicas: 3, MaxReplicas: 4}
	res := balance(t, mustNew(t, nil), in)
	if got := len(res.Assignment.Slices); got != 5*DefaultSlicesPerTask {
		t.Errorf("slices = %d", got)
	}
	for i, s := range res.Assignment.Slices {
		if len(s.Replicas) != 3 {
			t.Fatalf("slice %d has %d replicas, want MinReplicas", i, len(s.Replicas))
		}
	}
	// More replicas wanted than tasks: clamp.
	in = balancer.Input{Tasks: tasksN(2), MinReplicas: 3, MaxReplicas: 3}
	for _, s := range balance(t, mustNew(t, nil), in).Assignment.Slices {
		if len(s.Replicas) != 2 {
			t.Fatalf("replicas = %d, want 2", len(s.Replicas))
		}
	}
}

func TestIgnoresLoad(t *testing.T) {
	in := balancer.Input{Tasks: tasksN(3), MinReplicas: 1, MaxReplicas: 1}
	a := balance(t, mustNew(t, nil), in)
	in.Load = []keyspace.RangeLoad{{Range: keyspace.Range{Start: 0, End: 1000}, Load: 1e9}}
	b := balance(t, mustNew(t, nil), in)
	if !balancer.SameAssignment(a.Assignment, b.Assignment) {
		t.Error("load changed a load-blind balancer's result")
	}
	in.Previous = a.Assignment
	if res := balance(t, mustNew(t, nil), in); res.Changed {
		t.Error("load triggered a change")
	}
}

func TestUnchangedWhenNothingChanged(t *testing.T) {
	in := balancer.Input{Tasks: tasksN(5), MinReplicas: 2, MaxReplicas: 3}
	first := balance(t, mustNew(t, nil), in)
	in.Previous = first.Assignment
	res := balance(t, mustNew(t, nil), in)
	if res.Changed {
		t.Fatal("Changed on identical input")
	}
	if !balancer.SameAssignment(first.Assignment, res.Assignment) {
		t.Fatal("assignment differs")
	}
}

func TestRepairTaskLeaves(t *testing.T) {
	tasks := tasksN(4)
	in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 1}
	first := balance(t, mustNew(t, nil), in)

	in.Previous = first.Assignment
	in.Tasks = tasks[:3] // t003 leaves
	res := balance(t, mustNew(t, nil), in)
	if !res.Changed {
		t.Fatal("not changed")
	}
	a := res.Assignment
	if len(a.Slices) != len(first.Assignment.Slices) {
		t.Fatal("repair must not change boundaries")
	}
	var orphanKeys uint64
	for i, s := range first.Assignment.Slices {
		old := s.Replicas[0].Task
		now := a.Slices[i].Replicas[0].Task
		if s.Start != a.Slices[i].Start {
			t.Fatalf("slice %d boundary moved", i)
		}
		if old != "t003" && old != now {
			t.Errorf("slice %d moved from %s to %s though its task stayed", i, old, now)
		}
		if old == "t003" {
			orphanKeys += a.SliceRange(i).Width()
			if now == "t003" {
				t.Errorf("slice %d still on the departed task", i)
			}
		}
	}
	// The orphaned keys spread over the survivors by width held, so the
	// survivors end up within one slice width of each other.
	held := map[keyspace.TaskID]uint64{}
	for i, s := range a.Slices {
		held[s.Replicas[0].Task] += a.SliceRange(i).Width()
	}
	var lo, hi uint64 = ^uint64(0), 0
	for _, w := range held {
		lo, hi = min(lo, w), max(hi, w)
	}
	if hi-lo > a.SliceRange(0).Width()+1 {
		t.Errorf("survivors uneven: %v", held)
	}
	_ = orphanKeys
}

func TestRepairReplicaBounds(t *testing.T) {
	tasks := tasksN(4)
	in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 1}
	first := balance(t, mustNew(t, nil), in)

	// Raise MinReplicas: every slice gains a replica, none loses one.
	in.Previous, in.MinReplicas, in.MaxReplicas = first.Assignment, 2, 2
	up := balance(t, mustNew(t, nil), in)
	if !up.Changed {
		t.Fatal("raising MinReplicas did not change anything")
	}
	for i, s := range up.Assignment.Slices {
		if !s.HasTask(first.Assignment.Slices[i].Replicas[0].Task) {
			t.Errorf("slice %d lost its original replica", i)
		}
	}

	// Lower MaxReplicas back to 1: surplus replicas go.
	in.Previous, in.MinReplicas, in.MaxReplicas = up.Assignment, 1, 1
	down := balance(t, mustNew(t, nil), in)
	for i, s := range down.Assignment.Slices {
		if len(s.Replicas) != 1 {
			t.Fatalf("slice %d has %d replicas", i, len(s.Replicas))
		}
	}
}

func TestRepairTaskJoinsKeepsAssignment(t *testing.T) {
	tasks := tasksN(3)
	in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 1}
	first := balance(t, mustNew(t, nil), in)
	in.Previous, in.Tasks = first.Assignment, tasksN(4)
	if res := balance(t, mustNew(t, nil), in); res.Changed {
		t.Error("a joining task changed the assignment; uniform only repairs")
	}
}

func TestRepairReplicaChange(t *testing.T) {
	// Restarted task (same ID, new incarnation) is a change clients must see.
	tasks := tasksN(2)
	in := balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 1}
	first := balance(t, mustNew(t, nil), in)
	in.Previous = first.Assignment
	in.Tasks = tasksN(2)
	in.Tasks[0].Incarnation = "restarted"
	res := balance(t, mustNew(t, nil), in)
	if !res.Changed || res.Assignment.Tasks["t000"].Incarnation != "restarted" {
		t.Errorf("changed=%v tasks=%v", res.Changed, res.Assignment.Tasks)
	}
}

func TestRejectsBadInput(t *testing.T) {
	b := mustNew(t, nil)
	for name, in := range map[string]balancer.Input{
		"no tasks":      {MinReplicas: 1, MaxReplicas: 1},
		"bad bounds":    {Tasks: tasksN(1), MinReplicas: 2, MaxReplicas: 1},
		"zero min":      {Tasks: tasksN(1)},
		"duplicate IDs": {Tasks: []keyspace.Task{{ID: "a"}, {ID: "a"}}, MinReplicas: 1, MaxReplicas: 1},
	} {
		if _, err := b.Balance(in); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

func TestRandomizedRepair(t *testing.T) {
	r := rand.New(rand.NewSource(99))
	b := mustNew(t, nil)
	var prev *keyspace.Assignment
	n := 6
	for round := 0; round < 300; round++ {
		n = max(1, min(30, n+r.Intn(5)-2))
		minR := 1 + r.Intn(3)
		maxR := minR + r.Intn(3)
		in := balancer.Input{Previous: prev, Tasks: tasksN(n), MinReplicas: minR, MaxReplicas: maxR}
		// Shuffle the tasks.
		r.Shuffle(len(in.Tasks), func(i, j int) { in.Tasks[i], in.Tasks[j] = in.Tasks[j], in.Tasks[i] })
		res := balance(t, b, in)
		if prev != nil && res.Changed == balancer.SameAssignment(prev, res.Assignment) {
			t.Fatalf("round %d: Changed=%v inconsistent with SameAssignment", round, res.Changed)
		}
		// Determinism.
		if again := balance(t, b, in); !balancer.SameAssignment(res.Assignment, again.Assignment) {
			t.Fatalf("round %d: not deterministic", round)
		}
		// Only invalid slices change.
		if prev != nil {
			lo, hi := balancer.ReplicaBounds(in)
			live := map[keyspace.TaskID]bool{}
			for _, tk := range in.Tasks {
				live[tk.ID] = true
			}
			for i, s := range prev.Slices {
				valid := len(s.Replicas) >= lo && len(s.Replicas) <= hi
				for _, rep := range s.Replicas {
					valid = valid && live[rep.Task]
				}
				if valid && !res.Assignment.Slices[i].HasTask(s.Replicas[0].Task) {
					t.Fatalf("round %d: valid slice %d changed", round, i)
				}
				if valid {
					for _, rep := range s.Replicas {
						if !res.Assignment.Slices[i].HasTask(rep.Task) {
							t.Fatalf("round %d: valid slice %d changed", round, i)
						}
					}
				}
			}
		}
		res.Assignment.Generation = uint64(round + 1)
		keyspace.StampSince(prev, res.Assignment)
		prev = res.Assignment
	}
}
