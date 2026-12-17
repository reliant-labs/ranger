package keyspace

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"runtime"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// evolve returns the next generation of a: about churn × len(a.Ranges)
// range operations (replica moves, splits, merges, replicas added and
// removed, LEASED state and Since changes) plus, with taskChurn, tasks
// joining, leaving (their replicas moved away) and changing address or
// incarnation. The result is valid and shares nothing with a.
func evolve(rng *rand.Rand, a *Assignment, churn float64, taskChurn bool) *Assignment {
	n := a.Clone()
	n.Generation = a.Generation + 1 + uint64(rng.Intn(2))
	n.Stats.Imbalance = rng.Float64() + 1
	n.Stats.KeyChurn = churn
	n.Stats.Reason = fmt.Sprintf("evolve %d", n.Generation)
	if n.Leased {
		n.PublishID = fmt.Sprintf("pub-%d", rng.Int63())
	}
	ids := sortedTaskIDs(n.Tasks)
	if taskChurn {
		ids = churnTasks(rng, n, ids)
	}
	ops := int(churn*float64(len(n.Ranges)) + 0.5)
	for range ops {
		i := rng.Intn(len(n.Ranges))
		reps := n.Ranges[i].Replicas
		switch op := rng.Intn(8); {
		case op <= 2: // move one replica to another task
			k := rng.Intn(len(reps))
			if t := freeTask(rng, ids, reps); t != "" {
				reps[k] = Replica{Task: t, Since: n.Generation, State: reps[k].State}
			}
		case op == 3: // split
			r := n.Range(i)
			if r.Width() >= 2 {
				at := r.Start + 1 + uint64(rng.Int63n(int64(r.Width()-1)))
				right := RangeAssignment{Start: at, Replicas: slices.Clone(reps)}
				n.Ranges = slices.Insert(n.Ranges, i+1, right)
			}
		case op == 4: // merge with the next range
			if i+1 < len(n.Ranges) {
				n.Ranges = slices.Delete(n.Ranges, i+1, i+2)
			}
		case op == 5: // add a replica, or remove one
			if t := freeTask(rng, ids, reps); t != "" && rng.Intn(2) == 0 {
				n.Ranges[i].Replicas = append(slices.Clip(reps), Replica{Task: t, Since: n.Generation})
			} else if rest := reps[1:]; len(rest) > 0 && routable(rest) {
				n.Ranges[i].Replicas = slices.Clone(rest)
			}
		case op == 6: // a LEASED state changes (keeping one routable replica)
			if n.Leased {
				k := rng.Intn(len(reps))
				reps[k].State = ReplicaState(rng.Intn(3))
				if !routable(reps) {
					reps[k].State = StatePending
				}
			}
		default: // Since restarts (an incarnation change, a reacquired lease)
			reps[rng.Intn(len(reps))].Since = n.Generation
		}
	}
	n.Stats.RangeCount, n.Stats.TaskCount = len(n.Ranges), len(n.Tasks)
	if err := n.Validate(); err != nil {
		panic(fmt.Sprintf("evolve produced an invalid assignment: %v", err))
	}
	return n
}

// churnTasks makes membership changes in n: a task may join, one may change
// address or incarnation, and one may leave (its replicas moved to other
// tasks). It returns the task ids left.
func churnTasks(rng *rand.Rand, n *Assignment, ids []TaskID) []TaskID {
	// A task joins.
	if rng.Intn(2) == 0 {
		id := TaskID(fmt.Sprintf("t-%d", rng.Int63()))
		n.Tasks[id] = Task{ID: id, Incarnation: "inc", Address: string(id) + ":1", Zone: "z"}
		ids = append(ids, id)
	}
	// One changes address or incarnation.
	if rng.Intn(2) == 0 {
		id := ids[rng.Intn(len(ids))]
		t := n.Tasks[id]
		if rng.Intn(2) == 0 {
			t.Address = fmt.Sprintf("10.0.0.%d:%d", rng.Intn(256), rng.Intn(65536))
		} else {
			t.Incarnation = fmt.Sprintf("%x", rng.Int63())
		}
		n.Tasks[id] = t
	}
	// One leaves: its replicas go to other tasks.
	if len(ids) > 2 && rng.Intn(2) == 0 {
		gone := ids[rng.Intn(len(ids))]
		ids = slices.DeleteFunc(ids, func(id TaskID) bool { return id == gone })
		removeTask(rng, n, gone, ids)
	}
	return ids
}

// removeTask drops gone from n, moving each of its replicas to another of
// ids (or dropping it when the range has every task already).
func removeTask(rng *rand.Rand, n *Assignment, gone TaskID, ids []TaskID) {
	delete(n.Tasks, gone)
	for i := range n.Ranges {
		reps := n.Ranges[i].Replicas
		k := slices.IndexFunc(reps, func(r Replica) bool { return r.Task == gone })
		if k < 0 {
			continue
		}
		if t := freeTask(rng, ids, reps); t != "" {
			reps[k] = Replica{Task: t, Since: n.Generation, State: reps[k].State}
		} else {
			reps = slices.Delete(slices.Clone(reps), k, k+1)
		}
		if !routable(reps) {
			reps[0].State = StatePending
		}
		n.Ranges[i].Replicas = reps
	}
}

// freeTask returns a random task of ids that reps does not name, "" if none.
func freeTask(rng *rand.Rand, ids []TaskID, reps []Replica) TaskID {
	off := rng.Intn(len(ids))
	for k := range ids {
		id := ids[(off+k)%len(ids)]
		if !(RangeAssignment{Replicas: reps}).HasTask(id) {
			return id
		}
	}
	return ""
}

// routable reports whether reps has a replica that is not revoking.
func routable(reps []Replica) bool {
	return slices.ContainsFunc(reps, func(r Replica) bool { return r.State != StateRevoking })
}

// smallAssignment is a random valid assignment of up to 6 tasks and 40
// ranges, LEASED or not.
func smallAssignment(rng *rand.Rand, leased bool) *Assignment {
	a := &Assignment{
		JobID: "job-1", Namespace: "ns", JobName: "kv", Generation: 5 + uint64(rng.Intn(100)),
		Leased: leased, MinReplicas: 1 + rng.Intn(2), Tasks: map[TaskID]Task{},
		Stats: Stats{Imbalance: 1.5, Balancer: "weighted-move", Reason: "test"},
	}
	if leased {
		a.PublishID = "pub-0"
	}
	nt := 2 + rng.Intn(5)
	ids := make([]TaskID, nt)
	for i := range ids {
		ids[i] = TaskID(fmt.Sprintf("task-%d", i))
		a.Tasks[ids[i]] = Task{ID: ids[i], Incarnation: fmt.Sprintf("inc-%d", i), Address: fmt.Sprintf("10.0.0.%d:80", i), Zone: "z"}
	}
	starts := []uint64{0}
	for range rng.Intn(40) {
		starts = append(starts, uint64(rng.Int63()))
	}
	sortUnique(&starts)
	for _, s := range starts {
		reps := []Replica{{Task: ids[rng.Intn(nt)], Since: a.Generation - uint64(rng.Intn(5))}}
		if t := freeTask(rng, ids, reps); t != "" && rng.Intn(3) == 0 {
			reps = append(reps, Replica{Task: t, Since: a.Generation})
		}
		a.Ranges = append(a.Ranges, RangeAssignment{Start: s, Replicas: reps})
	}
	return a
}

// wireOnly is a as a reader decodes it: Capacity is not on the wire.
func wireOnly(a *Assignment) *Assignment {
	c := a.Clone()
	for id, t := range c.Tasks {
		t.Capacity = 0
		c.Tasks[id] = t
	}
	return c
}

// roundTrip sends d through proto encoding, as the wire would.
func roundTrip(t testing.TB, d *sharedv1.AssignmentDelta) *sharedv1.AssignmentDelta {
	t.Helper()
	raw, err := proto.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	var out sharedv1.AssignmentDelta
	if err := proto.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return &out
}

func mustDelta(t testing.TB, base, target *Assignment) *sharedv1.AssignmentDelta {
	t.Helper()
	d, err := NewDelta(base, target, base.Digest(), target.Digest())
	if err != nil {
		t.Fatalf("NewDelta(%d -> %d): %v", base.Generation, target.Generation, err)
	}
	return roundTrip(t, d)
}

// TestDeltaProperty is the core property: applying delta(prev, next) to prev
// yields next exactly, with next's digest, for random assignments under
// every kind of change, including chains of deltas and whole rewrites.
func TestDeltaProperty(t *testing.T) {
	for seed := range int64(3000) {
		rng := rand.New(rand.NewSource(seed))
		base := smallAssignment(rng, seed%3 == 0)
		cur, curDigest := base, base.Digest()
		for step := range 4 {
			churn := []float64{0, 0.05, 0.3, 1, 3}[rng.Intn(5)]
			next := evolve(rng, cur, churn, rng.Intn(2) == 0)
			if step == 3 && seed%7 == 0 {
				// A rewrite of everything: another assignment of the job.
				other := smallAssignment(rng, cur.Leased)
				other.Generation += next.Generation // above cur, and above every Since of other
				next = other
			}
			d := mustDelta(t, cur, next)
			got, dg, err := ApplyDelta(cur, curDigest, d)
			if err != nil {
				t.Fatalf("seed %d step %d: ApplyDelta: %v", seed, step, err)
			}
			if want := wireOnly(next); !reflect.DeepEqual(got, want) {
				t.Fatalf("seed %d step %d: applied delta differs:\n got %+v\nwant %+v", seed, step, got, want)
			}
			if dg != next.Digest() {
				t.Fatalf("seed %d step %d: digest %x, want %x", seed, step, dg, next.Digest())
			}
			cur, curDigest = got, dg
		}
	}
}

// TestDeltaIsSmall checks that a delta carries only what changed: an
// unchanged assignment (new generation, same ranges) has no edits, and one
// changed range is one edit of one range.
func TestDeltaIsSmall(t *testing.T) {
	a := asg(10, []uint64{0, 100, 200, 300}, [][]TaskID{own("a"), own("b"), own("a", "c"), own("c")})
	a.JobID = "j"
	same := a.Clone()
	same.Generation = 11
	d := mustDelta(t, a, same)
	if len(d.GetRangeEdits().GetKeep()) != 0 || len(d.GetUpsertedTasks()) != 0 || len(d.GetRemovedTaskIds()) != 0 {
		t.Errorf("unchanged ranges and tasks produced edits: %v", d)
	}

	moved := same.Clone()
	moved.Generation = 12
	moved.Ranges[2].Replicas = []Replica{{Task: "b", Since: 12}}
	d = mustDelta(t, same, moved)
	e := d.GetRangeEdits()
	if !slices.Equal(e.GetKeep(), []uint32{2}) || !slices.Equal(e.GetRemove(), []uint32{1}) || !slices.Equal(e.GetAdd(), []uint32{1}) {
		t.Errorf("one moved range: edits keep %v remove %v add %v, want [2] [1] [1]", e.GetKeep(), e.GetRemove(), e.GetAdd())
	}
	if tbl := e.GetRanges(); !slices.Equal(tbl.GetStartDeltas(), []uint64{0}) || !slices.Equal(tbl.GetReplicaTasks(), []uint32{1}) || !slices.Equal(tbl.GetReplicaSince(), []uint64{0}) {
		t.Errorf("added range table %v", tbl)
	}

	// A split and the neighbouring range's move form one edit.
	split := moved.Clone()
	split.Generation = 13
	split.Ranges = slices.Insert(split.Ranges, 1, RangeAssignment{Start: 50, Replicas: []Replica{{Task: "a", Since: 10}}})
	split.Ranges[2].Replicas = []Replica{{Task: "c", Since: 13}}
	e = mustDelta(t, moved, split).GetRangeEdits()
	if !slices.Equal(e.GetKeep(), []uint32{0}) || !slices.Equal(e.GetRemove(), []uint32{2}) || !slices.Equal(e.GetAdd(), []uint32{3}) {
		t.Errorf("split + neighbour: keep %v remove %v add %v, want [0] [2] [3]", e.GetKeep(), e.GetRemove(), e.GetAdd())
	}
	if !slices.Equal(e.GetRanges().GetStartDeltas(), []uint64{0, 50, 50}) {
		t.Errorf("split start deltas %v, want [0 50 50]", e.GetRanges().GetStartDeltas())
	}
}

// TestApplyDeltaRefusesOtherBases: a delta applies only to the assignment
// it was computed against — never to another job, another generation, or
// the same generation with other content (a restored history, a LEASED
// publish with another publish id).
func TestApplyDeltaRefusesOtherBases(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	base := smallAssignment(rng, true)
	next := evolve(rng, base, 0.3, true)
	d := mustDelta(t, base, next)

	// Same job and generation, another publish id: another assignment.
	republished := base.Clone()
	republished.PublishID = "pub-restored"
	if _, _, err := ApplyDelta(republished, republished.Digest(), d); !errors.Is(err, ErrDeltaBase) {
		t.Errorf("other publish id: err %v, want ErrDeltaBase", err)
	}
	// Even a caller that holds other content under the base's digest (a bug
	// on either side) cannot get a result: the result's digest is checked.
	// The delta does not restate a task it leaves alone, so change one.
	changed := base.Clone()
	for id := range changed.Tasks {
		if _, ok := next.Tasks[id]; ok && !slices.ContainsFunc(d.GetUpsertedTasks(), func(u *sharedv1.AssignedTask) bool { return u.GetTaskId() == string(id) }) {
			setTask(changed, id, func(t *Task) { t.Zone = "elsewhere" })
			break
		}
	}
	if _, _, err := ApplyDelta(changed, base.Digest(), d); !errors.Is(err, ErrDeltaDigest) {
		t.Errorf("other content under the base's digest: err %v, want ErrDeltaDigest", err)
	}
	other := base.Clone()
	other.JobID = "job-2"
	if _, _, err := ApplyDelta(other, other.Digest(), d); !errors.Is(err, ErrDeltaBase) {
		t.Errorf("other job: err %v, want ErrDeltaBase", err)
	}
	older := base.Clone()
	older.Generation--
	if _, _, err := ApplyDelta(older, older.Digest(), d); !errors.Is(err, ErrDeltaBase) {
		t.Errorf("other generation: err %v, want ErrDeltaBase", err)
	}
	if _, _, err := ApplyDelta(nil, Digest{}, d); !errors.Is(err, ErrDeltaBase) {
		t.Errorf("no base: err %v, want ErrDeltaBase", err)
	}
	// A corrupted target digest is caught.
	bad := proto.Clone(d).(*sharedv1.AssignmentDelta)
	bad.Digest[0] ^= 1
	if _, _, err := ApplyDelta(base, base.Digest(), bad); !errors.Is(err, ErrDeltaDigest) {
		t.Errorf("corrupted digest: err %v, want ErrDeltaDigest", err)
	}
	// And so is a corrupted body, whatever field it hits.
	for name, corrupt := range map[string]func(*sharedv1.AssignmentDelta){
		"stats":     func(d *sharedv1.AssignmentDelta) { d.Stats.Imbalance++ },
		"publish":   func(d *sharedv1.AssignmentDelta) { d.PublishId = "x" },
		"since":     func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Ranges.ReplicaSince[0]++ },
		"name":      func(d *sharedv1.AssignmentDelta) { d.Job.Name = "other" },
		"min":       func(d *sharedv1.AssignmentDelta) { d.MinReplicas++ },
		"generated": func(d *sharedv1.AssignmentDelta) { d.Generation++ },
	} {
		bad := proto.Clone(d).(*sharedv1.AssignmentDelta)
		if len(bad.GetRangeEdits().GetRanges().GetReplicaSince()) == 0 && name == "since" {
			continue
		}
		corrupt(bad)
		if _, _, err := ApplyDelta(base, base.Digest(), bad); err == nil {
			t.Errorf("corrupted %s: applied", name)
		}
	}
}

// TestApplyDeltaRejectsMalformed covers the structural checks: every count
// and index is bounded before use.
func TestApplyDeltaRejectsMalformed(t *testing.T) {
	base := asg(10, []uint64{0, 100, 200}, [][]TaskID{own("a"), own("b"), own("a")})
	base.JobID = "j"
	next := base.Clone()
	next.Generation = 11
	next.Ranges[1].Replicas = []Replica{{Task: "a", Since: 11}}
	good := mustDelta(t, base, next)
	if _, _, err := ApplyDelta(base, base.Digest(), good); err != nil {
		t.Fatalf("good delta: %v", err)
	}
	for name, mutate := range map[string]func(d *sharedv1.AssignmentDelta){
		"no advance":     func(d *sharedv1.AssignmentDelta) { d.Generation = 10 },
		"short digest":   func(d *sharedv1.AssignmentDelta) { d.Digest = d.Digest[:5] },
		"count mismatch": func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Add = nil },
		"keep past base": func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Keep[0] = 3 },
		"keep overflow":  func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Keep[0] = 1 << 31 },
		// Negative as a 32-bit int (review m1: a panic under GOARCH=386).
		"keep max":          func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Keep[0] = math.MaxUint32 },
		"remove max":        func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Remove[0] = math.MaxUint32 },
		"add max":           func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Add[0] = math.MaxUint32 },
		"count max":         func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Ranges.ReplicaCounts[0] = math.MaxUint32 },
		"task max":          func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Ranges.ReplicaTasks[0] = math.MaxUint32 },
		"remove none":       func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Remove[0] = 0 },
		"remove past base":  func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Remove[0] = 3 },
		"add none":          func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Add[0] = 0 },
		"add past table":    func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Add[0] = 2 },
		"first start":       func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Ranges.StartDeltas[0] = 1 },
		"columns":           func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Ranges.ReplicaCounts = nil },
		"since columns":     func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Ranges.ReplicaSince = nil },
		"replicas claimed":  func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Ranges.ReplicaCounts[0] = 9 },
		"replicas left":     func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Ranges.ReplicaCounts[0] = 0 },
		"task index":        func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Ranges.ReplicaTasks[0] = 7 },
		"since age":         func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Ranges.ReplicaSince[0] = 12 },
		"states not leased": func(d *sharedv1.AssignmentDelta) { d.RangeEdits.Ranges.ReplicaStates = []sharedv1.ReplicaState{1} },
		"leased no states":  func(d *sharedv1.AssignmentDelta) { d.Leased = true },
		"remove unknown":    func(d *sharedv1.AssignmentDelta) { d.RemovedTaskIds = []string{"zz"} },
		"upsert empty id":   func(d *sharedv1.AssignmentDelta) { d.UpsertedTasks = []*sharedv1.AssignedTask{{}} },
		"upsert twice": func(d *sharedv1.AssignmentDelta) {
			d.UpsertedTasks = []*sharedv1.AssignedTask{{TaskId: "x"}, {TaskId: "x"}}
		},
		"remove and upsert": func(d *sharedv1.AssignmentDelta) {
			d.RemovedTaskIds = []string{"b"}
			d.UpsertedTasks = []*sharedv1.AssignedTask{{TaskId: "b"}}
		},
		"removed in use": func(d *sharedv1.AssignmentDelta) { d.RemovedTaskIds = []string{"a"} },
		"split past end": func(d *sharedv1.AssignmentDelta) {
			e := d.RangeEdits
			e.Add[0] = 2
			e.Ranges.StartDeltas = append(e.Ranges.StartDeltas, 100)
			e.Ranges.ReplicaCounts = append(e.Ranges.ReplicaCounts, 1)
			e.Ranges.ReplicaTasks = append(e.Ranges.ReplicaTasks, 0)
			e.Ranges.ReplicaSince = append(e.Ranges.ReplicaSince, 0)
		},
	} {
		d := proto.Clone(good).(*sharedv1.AssignmentDelta)
		mutate(d)
		_, _, err := ApplyDelta(base, base.Digest(), d)
		if err == nil {
			t.Errorf("%s: applied", name)
			continue
		}
		if !errors.Is(err, ErrInvalid) && !errors.Is(err, ErrDeltaDigest) {
			t.Errorf("%s: err %v, want ErrInvalid or ErrDeltaDigest", name, err)
		}
	}
}

func TestNewDeltaRejects(t *testing.T) {
	a := asg(10, []uint64{0}, [][]TaskID{own("a")})
	a.JobID = "j"
	b := a.Clone()
	b.Generation = 11
	other := b.Clone()
	other.JobID = "k"
	for name, pair := range map[string][2]*Assignment{
		"nil":            {nil, b},
		"other job":      {a, other},
		"same gen":       {a, a},
		"backwards":      {b, a},
		"empty target":   {a, {JobID: "j", Generation: 12}},
		"since too late": {a, asg(11, []uint64{0}, [][]TaskID{own("a")})},
	} {
		base, target := pair[0], pair[1]
		if name == "since too late" {
			target.JobID = "j"
			target.Ranges[0].Replicas[0].Since = 99
		}
		var bd, td Digest
		if _, err := NewDelta(base, target, bd, td); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err %v, want ErrInvalid", name, err)
		}
	}
}

// fullAssignment sets every field the model has to a non-zero value.
func fullAssignment() *Assignment {
	a := asg(10, []uint64{0, 100}, [][]TaskID{own("a", "b"), own("b")})
	a.JobID, a.Namespace, a.JobName = "j", "ns", "name"
	a.Leased, a.PublishID, a.MinReplicas = true, "pub", 1
	a.Ranges[0].Replicas[1].State = StatePending
	a.Ranges[1].Replicas[0].Since = 7
	for id, task := range a.Tasks {
		task.Zone = "z"
		a.Tasks[id] = task
	}
	a.Stats = Stats{Imbalance: 1.5, MeasuredImbalance: 2, KeyChurn: 0.1, TotalLoad: 9, RangeCount: 2, TaskCount: 2, Balancer: "wm", Reason: "r"}
	return a
}

// TestDigestCoversEveryField mutates every field of the model in turn: each
// must change the digest. Reflection checks the list is complete, so a field
// added to Assignment, Stats, Task, RangeAssignment or Replica fails here
// until the digest (and the delta) cover it.
func TestDigestCoversEveryField(t *testing.T) {
	covered := map[string]func(a *Assignment){
		"Assignment.JobID":         func(a *Assignment) { a.JobID = "k" },
		"Assignment.Namespace":     func(a *Assignment) { a.Namespace = "other" },
		"Assignment.JobName":       func(a *Assignment) { a.JobName = "other" },
		"Assignment.Generation":    func(a *Assignment) { a.Generation++ },
		"Assignment.Leased":        func(a *Assignment) { a.Leased = false },
		"Assignment.PublishID":     func(a *Assignment) { a.PublishID = "pub2" },
		"Assignment.MinReplicas":   func(a *Assignment) { a.MinReplicas = 2 },
		"Assignment.Tasks":         func(a *Assignment) { a.Tasks["c"] = Task{ID: "c"} },
		"Assignment.Ranges":        func(a *Assignment) { a.Ranges = a.Ranges[:1] },
		"Assignment.Stats":         func(a *Assignment) { a.Stats = Stats{} },
		"Stats.Imbalance":          func(a *Assignment) { a.Stats.Imbalance++ },
		"Stats.MeasuredImbalance":  func(a *Assignment) { a.Stats.MeasuredImbalance++ },
		"Stats.KeyChurn":           func(a *Assignment) { a.Stats.KeyChurn++ },
		"Stats.TotalLoad":          func(a *Assignment) { a.Stats.TotalLoad++ },
		"Stats.RangeCount":         func(a *Assignment) { a.Stats.RangeCount++ },
		"Stats.TaskCount":          func(a *Assignment) { a.Stats.TaskCount++ },
		"Stats.Balancer":           func(a *Assignment) { a.Stats.Balancer = "x" },
		"Stats.Reason":             func(a *Assignment) { a.Stats.Reason = "x" },
		"Task.ID":                  func(a *Assignment) { renameTask(a, "b", "bb") },
		"Task.Incarnation":         func(a *Assignment) { setTask(a, "a", func(t *Task) { t.Incarnation = "x" }) },
		"Task.Address":             func(a *Assignment) { setTask(a, "a", func(t *Task) { t.Address = "x" }) },
		"Task.Zone":                func(a *Assignment) { setTask(a, "a", func(t *Task) { t.Zone = "x" }) },
		"RangeAssignment.Start":    func(a *Assignment) { a.Ranges[1].Start++ },
		"RangeAssignment.Replicas": func(a *Assignment) { a.Ranges[0].Replicas = a.Ranges[0].Replicas[:1] },
		"Replica.Task":             func(a *Assignment) { a.Ranges[1].Replicas[0].Task = "a" },
		"Replica.Since":            func(a *Assignment) { a.Ranges[1].Replicas[0].Since++ },
		"Replica.State":            func(a *Assignment) { a.Ranges[0].Replicas[1].State = StateActive },
		"RangeAssignment.Replicas[order]": func(a *Assignment) {
			r := a.Ranges[0].Replicas
			r[0], r[1] = r[1], r[0]
		},
	}
	// Not on the wire: two assignments differing only here are the same to
	// every reader.
	notCovered := map[string]bool{"Task.Capacity": true}

	for _, typ := range []any{Assignment{}, Stats{}, Task{}, RangeAssignment{}, Replica{}} {
		rt := reflect.TypeOf(typ)
		for i := range rt.NumField() {
			name := rt.Name() + "." + rt.Field(i).Name
			if _, ok := covered[name]; !ok && !notCovered[name] {
				t.Errorf("%s is not in the digest's field list: cover it in Digest and NewDelta/ApplyDelta, then here", name)
			}
		}
	}
	base := fullAssignment().Digest()
	for name, mutate := range covered {
		a := fullAssignment()
		mutate(a)
		if a.Digest() == base {
			t.Errorf("changing %s does not change the digest", name)
		}
	}
	a := fullAssignment()
	setTask(a, "a", func(t *Task) { t.Capacity = 5 })
	if a.Digest() != base {
		t.Error("Capacity, which is not on the wire, changed the digest")
	}
	if fullAssignment().Digest() != base {
		t.Error("digest is not deterministic")
	}
}

func setTask(a *Assignment, id TaskID, f func(*Task)) {
	t := a.Tasks[id]
	f(&t)
	a.Tasks[id] = t
}

func renameTask(a *Assignment, from, to TaskID) {
	t := a.Tasks[from]
	delete(a.Tasks, from)
	t.ID = to
	a.Tasks[to] = t
	for i := range a.Ranges {
		for k := range a.Ranges[i].Replicas {
			if a.Ranges[i].Replicas[k].Task == from {
				a.Ranges[i].Replicas[k].Task = to
			}
		}
	}
}

// TestDeltaCarriesEveryAssignmentField: every field of the wire Assignment
// reaches a delta reader, so a field added to Assignment fails here until
// AssignmentDelta carries it (and the model and digest cover it).
func TestDeltaCarriesEveryAssignmentField(t *testing.T) {
	delta := (&sharedv1.AssignmentDelta{}).ProtoReflect().Descriptor().Fields()
	// Carried as changes rather than by name.
	asChanges := map[protoreflect.Name]bool{"tasks": true, "ranges": true}
	fields := (&sharedv1.Assignment{}).ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		if asChanges[f.Name()] {
			continue
		}
		if d := delta.ByName(f.Name()); d == nil || d.Kind() != f.Kind() {
			t.Errorf("Assignment.%s has no counterpart in AssignmentDelta", f.Name())
		}
	}
	if n, m := (&sharedv1.AssignmentStats{}).ProtoReflect().Descriptor().Fields().Len(), reflect.TypeFor[Stats]().NumField(); n != m {
		t.Errorf("AssignmentStats has %d fields, keyspace.Stats %d: the model (and so the digest) misses one", n, m)
	}
	if n := (&sharedv1.AssignedTask{}).ProtoReflect().Descriptor().Fields().Len(); n != 4 {
		t.Errorf("AssignedTask has %d fields; Task, the digest and the delta's task upserts carry 4", n)
	}
	if n := (&sharedv1.RangeTable{}).ProtoReflect().Descriptor().Fields().Len(); n != 5 {
		t.Errorf("RangeTable has %d fields; RangeEdits' added ranges carry 5", n)
	}
}

// TestApplyDeltaBoundedAllocation (review m2): a delta's replica counts are
// checked against the columns it carries before anything is allocated for
// them, so claiming few replicas while carrying many is refused cheaply.
func TestApplyDeltaBoundedAllocation(t *testing.T) {
	base := asg(10, []uint64{0, 100, 200}, [][]TaskID{own("a"), own("b"), own("a")})
	base.JobID = "j"
	next := base.Clone()
	next.Generation = 11
	next.Ranges[1].Replicas = []Replica{{Task: "a", Since: 11}}
	d := mustDelta(t, base, next)
	const extra = 1 << 20
	tbl := d.RangeEdits.Ranges
	tbl.ReplicaTasks = append(tbl.ReplicaTasks, make([]uint32, extra)...)
	tbl.ReplicaSince = append(tbl.ReplicaSince, make([]uint64, extra)...)
	digest := base.Digest()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, _, err := ApplyDelta(base, digest, d)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("err %v, want ErrInvalid", err)
	}
	// The replica columns alone would be 32 MiB of Replica values.
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 1<<20 {
		t.Errorf("refusing the delta allocated %d bytes, want under 1 MiB", alloc)
	}
}

// TestApplyDeltaPath (review m4): a path of deltas applies as one, each delta
// continuing the one before; only the end is verified, so the result is
// exactly the assignment the last digest names or nothing.
func TestApplyDeltaPath(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	gens := []*Assignment{smallAssignment(rng, true)}
	for range 3 {
		gens = append(gens, evolve(rng, gens[len(gens)-1], 0.3, true))
	}
	var path []*sharedv1.AssignmentDelta
	for i := 1; i < len(gens); i++ {
		path = append(path, mustDelta(t, gens[i-1], gens[i]))
	}
	base, baseDigest := gens[0], gens[0].Digest()
	got, dg, err := ApplyDeltaPath(base, baseDigest, path)
	if err != nil {
		t.Fatal(err)
	}
	if want := wireOnly(gens[3]); !reflect.DeepEqual(got, want) || dg != gens[3].Digest() {
		t.Fatal("path did not reach the last generation exactly")
	}

	clone := func() []*sharedv1.AssignmentDelta {
		out := make([]*sharedv1.AssignmentDelta, len(path))
		for i, d := range path {
			out[i] = proto.Clone(d).(*sharedv1.AssignmentDelta)
		}
		return out
	}
	// A link that does not continue the one before: the server's path is
	// broken, which is not a base mismatch of the watcher's.
	broken := clone()
	broken[1].BaseDigest[0] ^= 1
	if _, _, err := ApplyDeltaPath(base, baseDigest, broken); !errors.Is(err, ErrInvalid) || errors.Is(err, ErrDeltaBase) {
		t.Errorf("broken link: err %v, want ErrInvalid", err)
	}
	skipped := clone()
	skipped[1].BaseGeneration++
	if _, _, err := ApplyDeltaPath(base, baseDigest, skipped); !errors.Is(err, ErrInvalid) {
		t.Errorf("link from another generation: err %v, want ErrInvalid", err)
	}
	// The first delta must start at what is held.
	if _, _, err := ApplyDeltaPath(gens[1], gens[1].Digest(), path); !errors.Is(err, ErrDeltaBase) {
		t.Errorf("path from another base: err %v, want ErrDeltaBase", err)
	}
	// An intermediate that lies about its digest (and the next link that
	// follows the lie) changes nothing about the end, which is verified.
	lied := clone()
	lied[0].Digest[0] ^= 1
	lied[1].BaseDigest[0] ^= 1
	if got, _, err := ApplyDeltaPath(base, baseDigest, lied); err != nil || got.Digest() != gens[3].Digest() {
		t.Errorf("a relabelled intermediate: err %v; the end must still be exactly the last generation", err)
	}
	// An intermediate whose content is wrong, where no later delta
	// overwrites it, is caught at the end; a wrong field a later delta
	// replaces anyway (stats) changes nothing.
	wrong := clone()
	wrong[0].UpsertedTasks = append(wrong[0].UpsertedTasks, &sharedv1.AssignedTask{TaskId: string(untouched(t, path, gens[3])), Zone: "elsewhere"})
	if _, _, err := ApplyDeltaPath(base, baseDigest, wrong); !errors.Is(err, ErrDeltaDigest) {
		t.Errorf("a wrong intermediate: err %v, want ErrDeltaDigest", err)
	}
	wrong = clone()
	wrong[0].Stats.Imbalance++
	if got, _, err := ApplyDeltaPath(base, baseDigest, wrong); err != nil || got.Digest() != gens[3].Digest() {
		t.Errorf("an intermediate's replaced stats: err %v; the end must still be exactly the last generation", err)
	}
	if _, _, err := ApplyDeltaPath(base, baseDigest, nil); !errors.Is(err, ErrInvalid) {
		t.Errorf("empty path: err %v", err)
	}
	if _, _, err := ApplyDeltaPath(base, baseDigest, make([]*sharedv1.AssignmentDelta, MaxDeltaPath+1)); !errors.Is(err, ErrInvalid) {
		t.Errorf("overlong path: err %v", err)
	}
}

// untouched returns a task of final that no delta of path upserts.
func untouched(t *testing.T, path []*sharedv1.AssignmentDelta, final *Assignment) TaskID {
	t.Helper()
	for _, id := range sortedTaskIDs(final.Tasks) {
		hit := false
		for _, d := range path {
			hit = hit || slices.ContainsFunc(d.GetUpsertedTasks(), func(u *sharedv1.AssignedTask) bool { return u.GetTaskId() == string(id) })
		}
		if !hit {
			return id
		}
	}
	t.Fatal("test setup: every task is upserted on the path")
	return ""
}

// TestBuildFromDeltaValidates: the unverified build never returns an invalid
// assignment, even for deltas only the final digest check would otherwise
// catch: a kept range naming a task the delta removes, a replica naming a
// task twice, a change of Leased with states that do not fit.
func TestBuildFromDeltaValidates(t *testing.T) {
	base := asg(10, []uint64{0, 100, 200}, [][]TaskID{own("a"), own("b"), own("a")})
	base.JobID = "j"
	next := base.Clone()
	next.Generation = 11
	next.Ranges[1].Replicas = []Replica{{Task: "a", Since: 11}}
	good := mustDelta(t, base, next)
	for name, mutate := range map[string]func(d *sharedv1.AssignmentDelta){
		"kept range names a removed task": func(d *sharedv1.AssignmentDelta) { d.RemovedTaskIds = []string{"a"} },
		"task twice in a range": func(d *sharedv1.AssignmentDelta) {
			tbl := d.RangeEdits.Ranges
			tbl.ReplicaCounts[0] = 2
			tbl.ReplicaTasks = append(tbl.ReplicaTasks, tbl.ReplicaTasks[0])
			tbl.ReplicaSince = append(tbl.ReplicaSince, 0)
		},
		"leased without leased states": func(d *sharedv1.AssignmentDelta) {
			d.Leased = true
			d.RangeEdits.Ranges.ReplicaStates = []sharedv1.ReplicaState{sharedv1.ReplicaState_REPLICA_STATE_REVOKING}
		},
	} {
		d := proto.Clone(good).(*sharedv1.AssignmentDelta)
		mutate(d)
		if a, err := buildFromDelta(base, d); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: built %v, err %v; want ErrInvalid", name, a != nil, err)
		}
	}
}

// fuzzSeeds are real deltas from base, with correct digests, so the fuzzers
// start from inputs that apply.
func fuzzSeeds(f *testing.F, base *Assignment) {
	rng := rand.New(rand.NewSource(1))
	for range 4 {
		next := evolve(rng, base, 0.5, true)
		d, err := NewDelta(base, next, base.Digest(), next.Digest())
		if err != nil {
			f.Fatal(err)
		}
		raw, err := proto.Marshal(d)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(raw)
	}
}

// FuzzApplyDelta feeds arbitrary deltas, made to pass the base check, to
// ApplyDelta: it must return an error or a valid assignment with the
// delta's digest, never panic.
func FuzzApplyDelta(f *testing.F) {
	base := smallAssignment(rand.New(rand.NewSource(1)), false)
	baseDigest := base.Digest()
	fuzzSeeds(f, base)
	f.Fuzz(func(t *testing.T, raw []byte) {
		var d sharedv1.AssignmentDelta
		if proto.Unmarshal(raw, &d) != nil {
			return
		}
		d.JobId, d.BaseGeneration, d.BaseDigest = base.JobID, base.Generation, baseDigest[:]
		a, dg, err := ApplyDelta(base, baseDigest, &d)
		if err != nil {
			return
		}
		if err := a.Validate(); err != nil {
			t.Fatalf("applied an invalid assignment: %v", err)
		}
		if a.Digest() != dg || string(dg[:]) != string(d.GetDigest()) {
			t.Fatal("returned digest is not the result's and the delta's")
		}
	})
}

// FuzzBuildFromDelta feeds arbitrary deltas to the unverified build: whatever
// it returns without an error must be a valid assignment, digest or not —
// the guarantee intermediate steps of a path rely on.
func FuzzBuildFromDelta(f *testing.F) {
	base := smallAssignment(rand.New(rand.NewSource(2)), true)
	fuzzSeeds(f, base)
	f.Fuzz(func(t *testing.T, raw []byte) {
		var d sharedv1.AssignmentDelta
		if proto.Unmarshal(raw, &d) != nil {
			return
		}
		a, err := buildFromDelta(base, &d)
		if err != nil {
			return
		}
		if err := a.Validate(); err != nil {
			t.Fatalf("built an invalid assignment: %v", err)
		}
	})
}
