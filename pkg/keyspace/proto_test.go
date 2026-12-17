package keyspace

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"sort"
	"testing"

	"google.golang.org/protobuf/proto"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

func TestProtoRoundTrip(t *testing.T) {
	a := asg(9, []uint64{0, 1000, half}, [][]TaskID{own("b"), own("a", "c"), own("c")})
	a.JobID, a.Namespace, a.JobName = "job-1", "prod", "kvcache"
	a.Tasks["a"] = Task{ID: "a", Incarnation: "x1", Address: "10.0.0.1:80", Zone: "z1", Capacity: 4}
	a.Ranges[1].Replicas[0].Since = 3
	a.Ranges[1].Replicas[1].Since = 9
	a.Ranges[2].Replicas[0].Since = 0
	a.Stats = Stats{Imbalance: 1.25, KeyChurn: 0.05, TotalLoad: 100, RangeCount: 3, TaskCount: 3, Balancer: "weighted-move", Reason: "test"}

	p, err := a.ToProto()
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Tasks) != 3 || p.Tasks[0].TaskId != "a" || p.Tasks[1].TaskId != "b" || p.Tasks[2].TaskId != "c" {
		t.Fatalf("tasks not sorted by ID: %v", p.Tasks)
	}
	tbl := p.Ranges
	if !reflect.DeepEqual(tbl.StartDeltas, []uint64{0, 1000, half - 1000}) ||
		!reflect.DeepEqual(tbl.ReplicaCounts, []uint32{1, 2, 1}) ||
		!reflect.DeepEqual(tbl.ReplicaTasks, []uint32{1, 0, 2, 2}) ||
		!reflect.DeepEqual(tbl.ReplicaSince, []uint64{0, 6, 0, 9}) ||
		len(tbl.ReplicaStates) != 0 {
		t.Errorf("columns: %v", tbl)
	}

	b, err := FromProto(p)
	if err != nil {
		t.Fatalf("FromProto: %v", err)
	}
	// Capacity is not on the wire.
	a.Tasks["a"] = Task{ID: "a", Incarnation: "x1", Address: "10.0.0.1:80", Zone: "z1"}
	if !reflect.DeepEqual(a, b) {
		t.Errorf("round trip changed the assignment:\n got %+v\nwant %+v", b, a)
	}

	// Encoding is deterministic, and survives the wire.
	p2, err := a.ToProto()
	if err != nil || !proto.Equal(p, p2) {
		t.Errorf("ToProto is not deterministic (err %v)", err)
	}
	raw, err := proto.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var back sharedv1.Assignment
	if err := proto.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if c, err := FromProto(&back); err != nil || !reflect.DeepEqual(c, a) {
		t.Errorf("wire round trip: %v", err)
	}
}

func TestProtoRoundTripEdges(t *testing.T) {
	t.Run("generation 1 since 1", func(t *testing.T) {
		a := asg(1, []uint64{0}, [][]TaskID{own("a")})
		p, err := a.ToProto()
		if err != nil {
			t.Fatal(err)
		}
		if p.Ranges.ReplicaSince[0] != 0 {
			t.Errorf("age = %d", p.Ranges.ReplicaSince[0])
		}
		b, err := FromProto(p)
		if err != nil || !reflect.DeepEqual(a, b) {
			t.Errorf("err %v\n got %+v\nwant %+v", err, b, a)
		}
	})
	t.Run("since zero at a high generation", func(t *testing.T) {
		// Since 0 is legal (an assignment restored from before generations
		// were stamped): the age is the whole generation.
		a := asg(1<<40, []uint64{0, half}, [][]TaskID{own("a"), own("b", "a")})
		a.Ranges[1].Replicas[0].Since = 0
		p, err := a.ToProto()
		if err != nil {
			t.Fatal(err)
		}
		b, err := FromProto(p)
		if err != nil || !reflect.DeepEqual(a, b) {
			t.Errorf("err %v\n got %+v\nwant %+v", err, b, a)
		}
	})
	t.Run("many replicas and unequal since ages", func(t *testing.T) {
		const n = 12
		var ids []TaskID
		for i := 0; i < n; i++ {
			ids = append(ids, TaskID(fmt.Sprintf("t%02d", i)))
		}
		a := asg(100, []uint64{0, 7, half, Size - 1}, [][]TaskID{ids, ids[3:7], ids[:1], ids[n-2:]})
		for i := range a.Ranges {
			for k := range a.Ranges[i].Replicas {
				a.Ranges[i].Replicas[k].Since = uint64(100 - (i*5+k)%100)
			}
		}
		p, err := a.ToProto()
		if err != nil {
			t.Fatal(err)
		}
		b, err := FromProto(p)
		if err != nil || !reflect.DeepEqual(a, b) {
			t.Errorf("err %v\n got %+v\nwant %+v", err, b, a)
		}
	})
	t.Run("last range may start one below Size", func(t *testing.T) {
		a := asg(2, []uint64{0, Size - 1}, [][]TaskID{own("a"), own("b")})
		p, err := a.ToProto()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := FromProto(p); err != nil {
			t.Error(err)
		}
	})
	t.Run("states ACTIVE and UNSPECIFIED are an eventual assignment (v0.1)", func(t *testing.T) {
		p, _ := asg(1, []uint64{0, half}, [][]TaskID{own("a"), own("b")}).ToProto()
		p.Ranges.ReplicaStates = []sharedv1.ReplicaState{sharedv1.ReplicaState_REPLICA_STATE_ACTIVE, sharedv1.ReplicaState_REPLICA_STATE_UNSPECIFIED}
		a, err := FromProto(p)
		if err != nil {
			t.Fatal(err)
		}
		if a.Leased {
			t.Error("only LEASED states (2-4) mark an assignment Leased")
		}
	})
	t.Run("LEASED states mixed with ACTIVE are refused", func(t *testing.T) {
		p, _ := asg(1, []uint64{0, half}, [][]TaskID{own("a"), own("b")}).ToProto()
		p.Ranges.ReplicaStates = []sharedv1.ReplicaState{sharedv1.ReplicaState_REPLICA_STATE_ACTIVE, sharedv1.ReplicaState_REPLICA_STATE_LEASED_ACTIVE}
		if _, err := FromProto(p); err == nil {
			t.Error("a table mixing ACTIVE with LEASED states must be refused")
		}
	})
}

func TestToProtoRejects(t *testing.T) {
	tests := []struct {
		name string
		a    func() *Assignment
	}{
		{"unknown task", func() *Assignment {
			a := asg(1, []uint64{0}, [][]TaskID{own("a")})
			delete(a.Tasks, "a")
			return a
		}},
		{"task keyed under another id", func() *Assignment {
			a := asg(1, []uint64{0}, [][]TaskID{own("a")})
			a.Tasks["a"] = Task{ID: "b"}
			return a
		}},
		{"since after generation", func() *Assignment {
			a := asg(3, []uint64{0}, [][]TaskID{own("a")})
			a.Ranges[0].Replicas[0].Since = 4
			return a
		}},
		{"no ranges", func() *Assignment { return &Assignment{Generation: 1} }},
		{"first start not zero", func() *Assignment { return asg(1, []uint64{5}, [][]TaskID{own("a")}) }},
	}
	for _, tt := range tests {
		p, err := tt.a().ToProto()
		if err == nil || !errors.Is(err, ErrInvalid) || p != nil {
			t.Errorf("%s: got (%v, %v), want ErrInvalid", tt.name, p, err)
		}
	}
	var nilA *Assignment
	if _, err := nilA.ToProto(); !errors.Is(err, ErrInvalid) {
		t.Errorf("nil assignment: %v", err)
	}
}

func TestFromProtoRejects(t *testing.T) {
	// good has 3 ranges over tasks a,b,c; the second range has two replicas.
	good := func() *sharedv1.Assignment {
		a := asg(5, []uint64{0, 100, half}, [][]TaskID{own("a"), own("b", "c"), own("c")})
		p, err := a.ToProto()
		if err != nil {
			panic(err)
		}
		return p
	}
	tests := []struct {
		name string
		p    func() *sharedv1.Assignment
	}{
		{"nil", func() *sharedv1.Assignment { return nil }},
		{"no ranges", func() *sharedv1.Assignment { p := good(); p.Ranges = nil; return p }},
		{"empty range table", func() *sharedv1.Assignment { p := good(); p.Ranges = &sharedv1.RangeTable{}; return p }},
		{"counts shorter than deltas", func() *sharedv1.Assignment {
			p := good()
			p.Ranges.ReplicaCounts = p.Ranges.ReplicaCounts[:2]
			return p
		}},
		{"counts longer than deltas", func() *sharedv1.Assignment {
			p := good()
			p.Ranges.ReplicaCounts = append(p.Ranges.ReplicaCounts, 1)
			return p
		}},
		{"since shorter than tasks", func() *sharedv1.Assignment {
			p := good()
			p.Ranges.ReplicaSince = p.Ranges.ReplicaSince[:3]
			return p
		}},
		{"since longer than tasks", func() *sharedv1.Assignment {
			p := good()
			p.Ranges.ReplicaSince = append(p.Ranges.ReplicaSince, 0)
			return p
		}},
		{"states wrong length", func() *sharedv1.Assignment {
			p := good()
			p.Ranges.ReplicaStates = []sharedv1.ReplicaState{sharedv1.ReplicaState_REPLICA_STATE_ACTIVE}
			return p
		}},
		{"state unknown", func() *sharedv1.Assignment {
			p := good()
			p.Ranges.ReplicaStates = make([]sharedv1.ReplicaState, 4)
			p.Ranges.ReplicaStates[2] = sharedv1.ReplicaState(9)
			return p
		}},
		{"range with only revoking replicas", func() *sharedv1.Assignment {
			p := good()
			p.Ranges.ReplicaStates = make([]sharedv1.ReplicaState, len(p.Ranges.ReplicaTasks))
			for i := range p.Ranges.ReplicaStates {
				p.Ranges.ReplicaStates[i] = sharedv1.ReplicaState_REPLICA_STATE_REVOKING
			}
			return p
		}},
		{"first delta not zero", func() *sharedv1.Assignment { p := good(); p.Ranges.StartDeltas[0] = 1; return p }},
		{"zero delta", func() *sharedv1.Assignment { p := good(); p.Ranges.StartDeltas[1] = 0; return p }},
		{"delta reaches Size", func() *sharedv1.Assignment { p := good(); p.Ranges.StartDeltas[1] = Size; return p }},
		{"delta overflows", func() *sharedv1.Assignment { p := good(); p.Ranges.StartDeltas[2] = math.MaxUint64; return p }},
		{"deltas sum past Size", func() *sharedv1.Assignment {
			p := good()
			p.Ranges.StartDeltas[1], p.Ranges.StartDeltas[2] = Size-5, 10
			return p
		}},
		{"task index out of range", func() *sharedv1.Assignment { p := good(); p.Ranges.ReplicaTasks[1] = 3; return p }},
		{"task index huge", func() *sharedv1.Assignment { p := good(); p.Ranges.ReplicaTasks[1] = math.MaxUint32; return p }},
		{"since age above generation", func() *sharedv1.Assignment { p := good(); p.Ranges.ReplicaSince[0] = 6; return p }},
		{"since age huge", func() *sharedv1.Assignment { p := good(); p.Ranges.ReplicaSince[0] = math.MaxUint64; return p }},
		{"zero replicas on a range", func() *sharedv1.Assignment {
			p := good()
			p.Ranges.ReplicaCounts = []uint32{1, 0, 1}
			p.Ranges.ReplicaTasks, p.Ranges.ReplicaSince = p.Ranges.ReplicaTasks[:2], p.Ranges.ReplicaSince[:2]
			return p
		}},
		{"range claims more replicas than remain", func() *sharedv1.Assignment { p := good(); p.Ranges.ReplicaCounts[0] = 4; return p }},
		{"range claims max uint32 replicas", func() *sharedv1.Assignment {
			p := good()
			p.Ranges.ReplicaCounts[0] = math.MaxUint32
			return p
		}},
		{"leftover replica entries", func() *sharedv1.Assignment {
			p := good()
			p.Ranges.ReplicaCounts[2] = 0
			return p
		}},
		{"same task twice in a range", func() *sharedv1.Assignment {
			p := good()
			p.Ranges.ReplicaTasks[2] = p.Ranges.ReplicaTasks[1]
			return p
		}},
		{"duplicate task ids", func() *sharedv1.Assignment { p := good(); p.Tasks[1].TaskId = p.Tasks[0].TaskId; return p }},
		{"empty task id", func() *sharedv1.Assignment { p := good(); p.Tasks[2].TaskId = ""; return p }},
		{"nil task entry", func() *sharedv1.Assignment { p := good(); p.Tasks[0] = nil; return p }},
		{"too many ranges", func() *sharedv1.Assignment {
			p := good()
			n := MaxWireRanges + 1
			p.Ranges.StartDeltas = make([]uint64, n)
			p.Ranges.ReplicaCounts = make([]uint32, n)
			return p
		}},
	}
	for _, tt := range tests {
		a, err := FromProto(tt.p())
		if err == nil || !errors.Is(err, ErrInvalid) || a != nil {
			t.Errorf("%s: got (%v, %v), want ErrInvalid", tt.name, a, err)
		}
	}
	if a, err := FromProto(good()); err != nil || a.Generation != 5 || len(a.Ranges) != 3 || a.Ranges[2].Start != half {
		t.Errorf("good assignment: %v %v", a, err)
	}
}

// realisticAssignment builds what a balancer produces at scale: nTasks tasks
// with production-shaped ids, addresses, incarnations and zones; nRanges
// ranges with irregular (log-uniform) widths; replicas of each range on
// distinct random tasks; since values clustered near the current generation.
func realisticAssignment(nTasks, perTask, replicas int, seed int64) *Assignment {
	r := rand.New(rand.NewSource(seed))
	const gen = 48213
	a := &Assignment{
		JobID: "01JD8Z3K7Q2M4N5P6R7S8T9V0W", Namespace: "production", JobName: "user-profile-cache",
		Generation: gen, Tasks: make(map[TaskID]Task, nTasks),
		Stats: Stats{Imbalance: 1.07, KeyChurn: 0.0412, TotalLoad: 1.8e6, Balancer: "weighted-move", Reason: "repaired 0, merged 3 (churn 0.0000), moved 12 (churn 0.0879), split 4; imbalance 1.231 -> 1.071"},
	}
	ids := make([]TaskID, nTasks)
	zones := []string{"us-east-1a", "us-east-1b", "us-east-1c"}
	for i := range ids {
		id := TaskID(fmt.Sprintf("user-profile-cache-%d", i))
		ids[i] = id
		a.Tasks[id] = Task{ID: id, Incarnation: fmt.Sprintf("%016x%016x", r.Uint64(), r.Uint64()),
			Address: fmt.Sprintf("10.%d.%d.%d:8443", i/65536%256, i/256%256, i%256), Zone: zones[i%3]}
	}
	n := nTasks * perTask
	starts := make([]uint64, 0, n)
	starts = append(starts, 0)
	seen := map[uint64]bool{0: true}
	for len(starts) < n {
		// Mix of hot (narrow) and cold (wide) ranges.
		s := uint64(r.Int63n(int64(Size - 1)))
		if s == 0 || seen[s] {
			continue
		}
		seen[s] = true
		starts = append(starts, s)
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })
	a.Ranges = make([]RangeAssignment, n)
	for i, st := range starts {
		reps := make([]Replica, 0, replicas)
		for len(reps) < replicas {
			id := ids[r.Intn(nTasks)]
			if (RangeAssignment{Replicas: reps}).HasTask(id) {
				continue
			}
			since := uint64(gen)
			if r.Intn(4) == 0 { // a quarter of replicas have held their range for a while
				since = gen - uint64(r.Intn(500))
			}
			reps = append(reps, Replica{Task: id, Since: since})
		}
		a.Ranges[i] = RangeAssignment{Start: st, Replicas: reps}
	}
	a.Stats.RangeCount, a.Stats.TaskCount = n, nTasks
	return a
}

func TestEncodedSize(t *testing.T) {
	// The H1 review finding: the old per-range encoding of these jobs was
	// 4.58 MiB and 6.36 MiB, over Connect's 4 MiB default message cap.
	const mib = 1 << 20
	tests := []struct {
		tasks, perTask, replicas int
		maxBytes                 int
	}{
		{1000, 150, 2, 4 * mib},
		{2000, 150, 1, 4 * mib},
		{1000, 100, 1, 4 * mib},
		{100, 150, 3, 1 * mib},
	}
	for _, tt := range tests {
		a := realisticAssignment(tt.tasks, tt.perTask, tt.replicas, 1)
		p, err := a.ToProto()
		if err != nil {
			t.Fatal(err)
		}
		raw, err := proto.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%d tasks x %d ranges x %d replicas: %d ranges, %d bytes = %.2f MiB (%.1f B/range)",
			tt.tasks, tt.perTask, tt.replicas, len(a.Ranges), len(raw), float64(len(raw))/mib, float64(len(raw))/float64(len(a.Ranges)))
		if len(raw) >= tt.maxBytes {
			t.Errorf("%d tasks x %d x %d: %d bytes, want < %d", tt.tasks, tt.perTask, tt.replicas, len(raw), tt.maxBytes)
		}
		var back sharedv1.Assignment
		if err := proto.Unmarshal(raw, &back); err != nil {
			t.Fatal(err)
		}
		b, err := FromProto(&back)
		if err != nil {
			t.Fatal(err)
		}
		for id, task := range a.Tasks {
			if b.Tasks[id] != task {
				t.Fatalf("task %s changed", id)
			}
		}
		if !reflect.DeepEqual(a.Ranges, b.Ranges) {
			t.Fatal("ranges changed in the round trip")
		}
	}
}

func BenchmarkProtoRoundTrip(b *testing.B) {
	a := realisticAssignment(1000, 150, 2, 1)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		p, err := a.ToProto()
		if err != nil {
			b.Fatal(err)
		}
		if _, err := FromProto(p); err != nil {
			b.Fatal(err)
		}
	}
}

func TestLoadFromProto(t *testing.T) {
	p := &sharedv1.LoadReport{Ranges: []*sharedv1.Range{
		{Start: 0, End: 10, Load: 1.5, Samples: 7},
		{Start: 10, End: 10, Load: 1},      // empty
		{Start: 20, End: 10, Load: 1},      // inverted
		{Start: 0, End: Size + 1, Load: 1}, // beyond the space
		{Start: 5, End: 6, Load: -1},       // negative
		{Start: 30, End: Size, Load: 0},    // zero load is kept; no samples = unknown
		{Start: 40, End: 50, Load: math.Inf(1)},
		{Start: 40, End: 50, Load: math.NaN()},
	}}
	got := LoadFromProto(p)
	want := []RangeLoad{{Range: Range{0, 10}, Load: 1.5, Samples: 7}, {Range: Range{30, Size}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
	if got := LoadFromProto(nil); len(got) != 0 {
		t.Errorf("nil report: %v", got)
	}
}

func TestMinReplicasRoundTripsAndSurvivesReconcile(t *testing.T) {
	a := &Assignment{
		JobID: "j", Generation: 4, MinReplicas: 2, Tasks: map[TaskID]Task{"a": {ID: "a"}, "b": {ID: "b"}},
		Ranges: []RangeAssignment{{Start: 0, Replicas: []Replica{{Task: "a", Since: 4}, {Task: "b", Since: 4}}}},
	}
	p, err := a.ToProto()
	if err != nil || p.GetMinReplicas() != 2 {
		t.Fatalf("ToProto: min_replicas %d, %v", p.GetMinReplicas(), err)
	}
	back, err := FromProto(p)
	if err != nil || back.MinReplicas != 2 || back.Clone().MinReplicas != 2 {
		t.Fatalf("FromProto: %+v, %v", back, err)
	}
	// An older control plane's assignment has none: unknown, 0.
	p.MinReplicas = 0
	if old, err := FromProto(p); err != nil || old.MinReplicas != 0 {
		t.Fatalf("absent min_replicas decoded as %d, %v", old.MinReplicas, err)
	}

	if next := Reconcile(nil, a, 5, facts{}).Next; next.MinReplicas != 2 {
		t.Errorf("Reconcile dropped min_replicas: %d", next.MinReplicas)
	}
	// PinInFlight rebuilds its result field by field too.
	prev := Reconcile(nil, a, 5, facts{}).Next
	prev.Ranges[0].Replicas[0].State = StatePending
	if pinned := PinInFlight(prev, a, map[TaskID]Task{"a": {ID: "a"}, "b": {ID: "b"}}); pinned.MinReplicas != 2 {
		t.Errorf("PinInFlight dropped min_replicas: %d", pinned.MinReplicas)
	}

	a.MinReplicas = -1
	if err := a.Validate(); err == nil {
		t.Error("negative min_replicas validated")
	}
}
