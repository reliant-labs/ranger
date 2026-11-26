package balancer

import (
	"strings"
	"testing"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func TestEvenStarts(t *testing.T) {
	for _, n := range []int{1, 2, 3, 7, 50, 1000, 100000} {
		s := EvenStarts(n)
		if len(s) != n || s[0] != 0 {
			t.Fatalf("n=%d: len %d first %d", n, len(s), s[0])
		}
		minW, maxW := ^uint64(0), uint64(0)
		for i := range s {
			end := keyspace.Size
			if i+1 < n {
				end = s[i+1]
			}
			if end <= s[i] {
				t.Fatalf("n=%d: range %d empty or reversed", n, i)
			}
			minW, maxW = min(minW, end-s[i]), max(maxW, end-s[i])
		}
		if maxW-minW > 1 {
			t.Errorf("n=%d: widths differ by %d", n, maxW-minW)
		}
	}
	if s := EvenStarts(2); s[1] != keyspace.Size/2 {
		t.Errorf("EvenStarts(2) = %v", s)
	}
}

func TestCheckInput(t *testing.T) {
	ok := Input{Tasks: tasksN(2), MinReplicas: 1, MaxReplicas: 2}
	if err := CheckInput(ok); err != nil {
		t.Fatal(err)
	}
	tests := map[string]func(in *Input){
		"no tasks":      func(in *Input) { in.Tasks = nil },
		"empty id":      func(in *Input) { in.Tasks[0].ID = "" },
		"duplicate id":  func(in *Input) { in.Tasks[1].ID = in.Tasks[0].ID },
		"min zero":      func(in *Input) { in.MinReplicas = 0 },
		"max below min": func(in *Input) { in.MinReplicas, in.MaxReplicas = 3, 2 },
		"bad previous": func(in *Input) {
			in.Previous = &keyspace.Assignment{Ranges: []keyspace.RangeAssignment{{Start: 5}}}
		},
	}
	for name, mut := range tests {
		in := ok
		in.Tasks = tasksN(2)
		mut(&in)
		if err := CheckInput(in); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

func TestReplicaBounds(t *testing.T) {
	lo, hi := ReplicaBounds(Input{Tasks: tasksN(2), MinReplicas: 3, MaxReplicas: 5})
	if lo != 2 || hi != 2 {
		t.Errorf("got %d,%d", lo, hi)
	}
	lo, hi = ReplicaBounds(Input{Tasks: tasksN(10), MinReplicas: 2, MaxReplicas: 4})
	if lo != 2 || hi != 4 {
		t.Errorf("got %d,%d", lo, hi)
	}
}

func asgn(tasks []keyspace.Task, owners ...[]keyspace.TaskID) *keyspace.Assignment {
	starts := EvenStarts(len(owners))
	ranges := make([]keyspace.RangeAssignment, len(owners))
	for i, o := range owners {
		ranges[i].Start = starts[i]
		for _, id := range o {
			ranges[i].Replicas = append(ranges[i].Replicas, keyspace.Replica{Task: id})
		}
	}
	a, err := NewAssignment(nil, tasks, ranges)
	if err != nil {
		panic(err)
	}
	return a
}

func ids(xs ...keyspace.TaskID) []keyspace.TaskID { return xs }

func TestNewAssignmentAndTasksOf(t *testing.T) {
	tasks := tasksN(3)
	prev := &keyspace.Assignment{JobID: "j", Namespace: "ns", JobName: "n", Generation: 7}
	a, err := NewAssignment(prev, tasks, []keyspace.RangeAssignment{
		{Start: 0, Replicas: []keyspace.Replica{{Task: "t000"}}},
		{Start: 10, Replicas: []keyspace.Replica{{Task: "t002"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if a.JobID != "j" || a.Namespace != "ns" || a.JobName != "n" || a.Generation != 7 {
		t.Errorf("identity not carried over: %+v", a)
	}
	if len(a.Tasks) != 2 || a.Tasks["t000"] != tasks[0] || a.Tasks["t002"] != tasks[2] {
		t.Errorf("Tasks = %v", a.Tasks)
	}
	_, err = NewAssignment(nil, tasks, []keyspace.RangeAssignment{{Start: 0, Replicas: []keyspace.Replica{{Task: "ghost"}}}})
	if err == nil || !strings.Contains(err.Error(), "ghost") {
		t.Errorf("unknown task: err = %v", err)
	}
}

func TestSameAssignment(t *testing.T) {
	tasks := tasksN(3)
	a := asgn(tasks, ids("t000", "t001"), ids("t002"))
	if !SameAssignment(a, a.Clone()) {
		t.Error("clone differs")
	}
	if !SameAssignment(nil, nil) || SameAssignment(a, nil) || SameAssignment(nil, a) {
		t.Error("nil handling")
	}
	reordered := asgn(tasks, ids("t001", "t000"), ids("t002"))
	if !SameAssignment(a, reordered) {
		t.Error("replica order should not matter")
	}
	for name, other := range map[string]*keyspace.Assignment{
		"different owner": asgn(tasks, ids("t000", "t001"), ids("t000")),
		"fewer replicas":  asgn(tasks, ids("t000"), ids("t002")),
		"more ranges":     asgn(tasks, ids("t000", "t001"), ids("t002"), ids("t002")),
		"moved boundary":  func() *keyspace.Assignment { b := a.Clone(); b.Ranges[1].Start++; return b }(),
		"new incarnation": func() *keyspace.Assignment {
			b := a.Clone()
			t0 := b.Tasks["t000"]
			t0.Incarnation = "other"
			b.Tasks["t000"] = t0
			return b
		}(),
		"different zone": func() *keyspace.Assignment {
			b := a.Clone()
			t0 := b.Tasks["t002"]
			t0.Zone = "z"
			b.Tasks["t002"] = t0
			return b
		}(),
	} {
		if SameAssignment(a, other) {
			t.Errorf("%s: reported same", name)
		}
	}
	// Capacity is not published, so it is not compared.
	b := a.Clone()
	t0 := b.Tasks["t000"]
	t0.Capacity = 9
	b.Tasks["t000"] = t0
	if !SameAssignment(a, b) {
		t.Error("capacity should be ignored")
	}
}

func TestUnchangedRefreshesTasksAndStats(t *testing.T) {
	tasks := tasksN(2)
	prev := asgn(tasks, ids("t000"), ids("t001"))
	restarted := append([]keyspace.Task(nil), tasks...)
	restarted[0].Incarnation = "new"
	res, err := Unchanged(prev, restarted, NewLoadProfile(nil), "x", "why")
	if err != nil {
		t.Fatal(err)
	}
	if res.Changed || res.Assignment.Tasks["t000"].Incarnation != "new" {
		t.Errorf("res = %+v", res)
	}
	if prev.Tasks["t000"].Incarnation != "i" {
		t.Error("Unchanged mutated prev")
	}
	if s := res.Assignment.Stats; s.Balancer != "x" || s.Reason != "why"+NoLoadNote || !near(s.Imbalance, 1) {
		t.Errorf("stats = %+v", s)
	}
}

func TestCheckResult(t *testing.T) {
	tasks := tasksN(3)
	in := Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 2}
	good := asgn(tasks, ids("t000"), ids("t001", "t002"))
	if err := CheckResult(in, Result{Assignment: good, Changed: true}); err != nil {
		t.Fatal(err)
	}
	bad := map[string]*keyspace.Assignment{
		"too many replicas": asgn(tasks, ids("t000", "t001", "t002")),
		"too few replicas":  func() *keyspace.Assignment { a := asgn(tasks, ids("t000")); a.Ranges[0].Replicas = nil; return a }(),
		"ineligible task": asgn(append(append([]keyspace.Task(nil), tasks...), keyspace.Task{ID: "zz"}),
			ids("zz")),
		"extra task in map": func() *keyspace.Assignment {
			a := asgn(tasks, ids("t000"))
			a.Tasks["t001"] = tasks[1]
			return a
		}(),
		"altered task": func() *keyspace.Assignment {
			a := asgn(tasks, ids("t000"))
			t0 := a.Tasks["t000"]
			t0.Address = "other"
			a.Tasks["t000"] = t0
			return a
		}(),
	}
	for name, a := range bad {
		if err := CheckResult(in, Result{Assignment: a, Changed: true}); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	if err := CheckResult(in, Result{}); err == nil {
		t.Error("nil assignment accepted")
	}
	// Replica bounds clamp to the task count.
	in2 := Input{Tasks: tasks[:1], MinReplicas: 3, MaxReplicas: 3}
	if err := CheckResult(in2, Result{Assignment: asgn(tasks[:1], ids("t000")), Changed: true}); err != nil {
		t.Errorf("clamped bounds: %v", err)
	}
	// Changed=false must mean the previous assignment.
	in.Previous = good
	if err := CheckResult(in, Result{Assignment: asgn(tasks, ids("t001"), ids("t002")), Changed: false}); err == nil {
		t.Error("Changed=false with a different assignment accepted")
	}
	if err := CheckResult(in, Result{Assignment: good.Clone(), Changed: false}); err != nil {
		t.Errorf("Changed=false with the same assignment: %v", err)
	}
}
