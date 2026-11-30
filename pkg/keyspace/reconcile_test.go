package keyspace

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

// facts is a table-driven Facts.
type facts struct{ dead, released, cleared map[TaskID]bool }

func (f facts) Dead(id TaskID) bool     { return f.dead[id] }
func (f facts) Released(id TaskID) bool { return f.dead[id] || f.released[id] }
func (f facts) Cleared(id TaskID) bool  { return f.cleared == nil || f.cleared[id] }

func set(ids ...TaskID) map[TaskID]bool {
	m := map[TaskID]bool{}
	for _, id := range ids {
		m[id] = true
	}
	return m
}

// leased builds a leased assignment from starts and, per range, "task:STATE"
// replicas (state letters A, P, R).
func leased(gen uint64, starts []uint64, owners [][]string) *Assignment {
	a := &Assignment{Generation: gen, Leased: true, Tasks: map[TaskID]Task{}}
	for i, s := range starts {
		ra := RangeAssignment{Start: s}
		for _, o := range owners[i] {
			id, st := TaskID(o[:len(o)-2]), o[len(o)-1]
			r := Replica{Task: id, Since: gen}
			switch st {
			case 'P':
				r.State = StatePending
			case 'R':
				r.State = StateRevoking
			}
			ra.Replicas = append(ra.Replicas, r)
			a.Tasks[id] = Task{ID: id, Incarnation: "i1"}
		}
		a.Ranges = append(a.Ranges, ra)
	}
	return a
}

// show renders an assignment's ranges as "start:task/STATE,...;..." for
// comparisons.
func show(a *Assignment) string {
	var out string
	for i, r := range a.Ranges {
		if i > 0 {
			out += " | "
		}
		out += fmt.Sprintf("%#x:", r.Start)
		for j, rep := range r.Replicas {
			if j > 0 {
				out += ","
			}
			out += fmt.Sprintf("%s/%s", rep.Task, rep.State.String()[:1])
		}
	}
	return out
}

func TestReconcile(t *testing.T) {
	q := Size / 4
	tests := []struct {
		name        string
		prev        *Assignment
		target      *Assignment
		f           facts
		want        string
		revoked     []TaskID
		droppedDead []TaskID
		inFlight    bool
	}{
		{
			name:   "bootstrap of cleared tasks is active at once",
			target: asg(0, []uint64{0, half}, [][]TaskID{own("a"), own("b")}),
			want:   "0x0:a/A | 0x4000000000000000:b/A",
		},
		{
			name:     "bootstrap while nothing is cleared (quarantine) is pending",
			target:   asg(0, []uint64{0, half}, [][]TaskID{own("a"), own("b")}),
			f:        facts{cleared: set()},
			want:     "0x0:a/P | 0x4000000000000000:b/P",
			inFlight: true,
		},
		{
			name:     "a move revokes the old owner and holds the new one pending",
			prev:     leased(5, []uint64{0}, [][]string{{"a:A"}}),
			target:   asg(0, []uint64{0}, [][]TaskID{own("b")}),
			want:     "0x0:b/P,a/R",
			revoked:  []TaskID{"a"},
			inFlight: true,
		},
		{
			name:   "once released the revoker is dropped and the pending task promoted",
			prev:   leased(6, []uint64{0}, [][]string{{"b:P", "a:R"}}),
			target: asg(0, []uint64{0}, [][]TaskID{own("b")}),
			f:      facts{released: set("a")},
			want:   "0x0:b/A",
		},
		{
			name:     "an unreleased revoker stays and is not fenced again",
			prev:     leased(6, []uint64{0}, [][]string{{"b:P", "a:R"}}),
			target:   asg(0, []uint64{0}, [][]TaskID{own("b")}),
			want:     "0x0:b/P,a/R",
			inFlight: true,
		},
		{
			name:        "a dead active owner is dropped in one step",
			prev:        leased(5, []uint64{0}, [][]string{{"a:A"}}),
			target:      asg(0, []uint64{0}, [][]TaskID{own("b")}),
			f:           facts{dead: set("a")},
			want:        "0x0:b/A",
			droppedDead: []TaskID{"a"},
		},
		{
			name:   "a pure addition within max_replicas is active at once",
			prev:   leased(5, []uint64{0}, [][]string{{"a:A"}}),
			target: asg(0, []uint64{0}, [][]TaskID{own("a", "b")}),
			want:   "0x0:a/A,b/A",
		},
		{
			name:     "an unreleased pending task leaving goes through revoking",
			prev:     leased(7, []uint64{0}, [][]string{{"x:P", "w:R", "y:A"}}),
			target:   asg(0, []uint64{0}, [][]TaskID{own("y")}),
			want:     "0x0:y/A,x/R,w/R",
			revoked:  []TaskID{"x"},
			inFlight: true,
		},
		{
			name:   "a released pending task leaving is dropped",
			prev:   leased(7, []uint64{0}, [][]string{{"x:P", "y:A"}}),
			target: asg(0, []uint64{0}, [][]TaskID{own("y")}),
			f:      facts{released: set("x")},
			want:   "0x0:y/A",
		},
		{
			name:     "a revoker wanted back waits while another revoker remains",
			prev:     leased(7, []uint64{0}, [][]string{{"y:P", "x:R", "w:R"}}),
			target:   asg(0, []uint64{0}, [][]TaskID{own("x")}),
			want:     "0x0:x/P,y/R,w/R",
			revoked:  []TaskID{"y"},
			inFlight: true,
		},
		{
			name:   "a revoker wanted back is active again once nothing else revokes",
			prev:   leased(7, []uint64{0}, [][]string{{"y:P", "x:R"}}),
			target: asg(0, []uint64{0}, [][]TaskID{own("x")}),
			f:      facts{released: set("y")},
			want:   "0x0:x/A",
		},
		{
			name:     "only the moving part of a split range pauses; the rest keeps its replica",
			prev:     leased(5, []uint64{0}, [][]string{{"a:A"}}),
			target:   asg(0, []uint64{0, half}, [][]TaskID{own("a"), own("b")}),
			want:     "0x0:a/A | 0x4000000000000000:b/P,a/R",
			revoked:  []TaskID{"a"},
			inFlight: true,
		},
		{
			name:   "segments of one target range that agree are merged",
			prev:   leased(5, []uint64{0, q, half}, [][]string{{"a:A"}, {"a:A"}, {"b:A"}}),
			target: asg(0, []uint64{0, half}, [][]TaskID{own("a"), own("b")}),
			want:   "0x0:a/A | 0x4000000000000000:b/A",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := Reconcile(tt.prev, tt.target, 10, tt.f)
			if got := show(res.Next); got != tt.want {
				t.Errorf("next = %s\nwant   %s", got, tt.want)
			}
			if err := res.Next.Validate(); err != nil {
				t.Errorf("next is invalid: %v", err)
			}
			if !slices.Equal(res.Revoked, tt.revoked) || !slices.Equal(res.DroppedDead, tt.droppedDead) {
				t.Errorf("revoked %v dropped dead %v, want %v %v", res.Revoked, res.DroppedDead, tt.revoked, tt.droppedDead)
			}
			if res.InFlight != tt.inFlight || res.InFlight != InFlight(res.Next) {
				t.Errorf("in flight = %v (InFlight(next) = %v), want %v", res.InFlight, InFlight(res.Next), tt.inFlight)
			}
			if !res.Next.Leased {
				t.Error("next is not Leased")
			}
		})
	}
}

func TestReconcileSince(t *testing.T) {
	prev := leased(5, []uint64{0, half}, [][]string{{"a:A"}, {"b:P", "c:R"}})
	prev.Ranges[0].Replicas[0].Since = 2
	res := Reconcile(prev, asg(0, []uint64{0, half}, [][]TaskID{own("a"), own("b")}), 9, facts{released: set("c")})
	if got := res.Next.Ranges[0].Replicas[0].Since; got != 2 {
		t.Errorf("an active replica that stays keeps Since 2, got %d", got)
	}
	if got := res.Next.Ranges[1].Replicas[0].Since; got != 9 {
		t.Errorf("a promoted replica's Since must be the new generation 9 (active time only), got %d", got)
	}
	if _, err := res.Next.ToProto(); err != nil {
		t.Error(err)
	}
}

func TestReconcileReplacedIncarnationIsAMove(t *testing.T) {
	prev := leased(5, []uint64{0}, [][]string{{"a:A"}})
	target := asg(0, []uint64{0}, [][]TaskID{own("a")})
	target.Tasks["a"] = Task{ID: "a", Incarnation: "i2"}

	res := Reconcile(prev, target, 6, facts{cleared: set()})
	if got := show(res.Next); got != "0x0:a/P" {
		t.Errorf("a restarted task must wait until its predecessor is cleared: %s", got)
	}
	if res.Next.Tasks["a"].Incarnation != "i2" {
		t.Error("next must name the new incarnation")
	}
	res = Reconcile(res.Next, target, 7, facts{})
	if got := show(res.Next); got != "0x0:a/A" || res.Next.Ranges[0].Replicas[0].Since != 7 {
		t.Errorf("once cleared it is promoted with Since reset: %s since %d", got, res.Next.Ranges[0].Replicas[0].Since)
	}
}

func TestTarget(t *testing.T) {
	got := Target(leased(5, []uint64{0}, [][]string{{"b:P", "a:R", "c:A"}}))
	if s := show(got); s != "0x0:b/A,c/A" || got.Leased {
		t.Errorf("Target = %s leased=%v", s, got.Leased)
	}
}

// TestReconcileKeepsServingBound drives Reconcile through random targets and
// random (but consistent) facts and checks, at every step and for every
// segment, the inductive invariant of the design's bound: a task that may
// still serve a key never disappears unless released or dead, and a
// promotion happens only when every task that may serve the key is in the
// target. "May serve" is tracked from the model, not from Reconcile's output.
func TestReconcileKeepsServingBound(t *testing.T) {
	const maxReplicas = 2
	ids := []TaskID{"a", "b", "c", "d", "e"}
	for seed := int64(0); seed < 300; seed++ {
		rng := rand.New(rand.NewSource(seed))
		randTarget := func() *Assignment {
			n := 1 + rng.Intn(4)
			starts := []uint64{0}
			for len(starts) < n {
				starts = append(starts, uint64(rng.Int63n(int64(Size-1)))+1)
			}
			sortUnique(&starts)
			owners := make([][]TaskID, len(starts))
			for i := range owners {
				perm := rng.Perm(len(ids))
				for _, j := range perm[:1+rng.Intn(maxReplicas)] {
					owners[i] = append(owners[i], ids[j])
				}
			}
			return asg(0, starts, owners)
		}
		// mayServe[key probe] = tasks possibly serving it (model state).
		probes := make([]Key, 16)
		for i := range probes {
			probes[i] = Key(rng.Int63())
		}
		var prev *Assignment
		mayServe := make([]map[TaskID]bool, len(probes))
		for i := range mayServe {
			mayServe[i] = map[TaskID]bool{}
		}
		for gen := uint64(1); gen < 40; gen++ {
			f := facts{dead: map[TaskID]bool{}, released: map[TaskID]bool{}, cleared: map[TaskID]bool{}}
			for _, id := range ids {
				f.dead[id] = rng.Intn(6) == 0
				f.released[id] = rng.Intn(2) == 0
				f.cleared[id] = rng.Intn(4) != 0
			}
			target := randTarget()
			res := Reconcile(prev, target, gen, f)
			if err := res.Next.Validate(); err != nil {
				t.Fatalf("seed %d gen %d: invalid next: %v", seed, gen, err)
			}
			for pi, k := range probes {
				tr := target.Lookup(k)
				nr := res.Next.Lookup(k)
				// No task that may serve vanishes unless released or dead.
				for id := range mayServe[pi] {
					if hasReplica(nr, id) {
						continue
					}
					if !f.Released(id) {
						t.Fatalf("seed %d gen %d key %#x: task %s may still serve but was dropped", seed, gen, k, id)
					}
					delete(mayServe[pi], id)
				}
				promoted := false
				for _, r := range nr {
					if r.State == StateActive {
						if prev == nil || !wasActive(prev, k, r.Task) {
							promoted = true
						}
						mayServe[pi][r.Task] = true
					}
				}
				if promoted {
					for id := range mayServe[pi] {
						if !hasReplica(tr, id) {
							t.Fatalf("seed %d gen %d key %#x: promoted while %s, not in the target, may serve", seed, gen, k, id)
						}
					}
				}
				if len(mayServe[pi]) > maxReplicas {
					t.Fatalf("seed %d gen %d key %#x: %d tasks may serve (max %d): %v", seed, gen, k, len(mayServe[pi]), maxReplicas, mayServe[pi])
				}
				// A task that was already out of the active state before this
				// step and is released no longer serves what it held. (One
				// demoted in this very step is fenced now; facts about its
				// release refer to earlier fences.)
				for id := range mayServe[pi] {
					r, _ := findReplica(nr, id)
					if r.State != StateActive && f.Released(id) && prev != nil && !wasActive(prev, k, id) {
						delete(mayServe[pi], id)
					}
				}
			}
			prev = res.Next
		}
	}
}

func wasActive(a *Assignment, k Key, id TaskID) bool {
	r, ok := findReplica(a.Lookup(k), id)
	return ok && r.State == StateActive
}

func TestPinInFlight(t *testing.T) {
	q := Size / 4
	cur := map[TaskID]Task{"a": {ID: "a", Incarnation: "i1"}, "b": {ID: "b", Incarnation: "i1"}, "c": {ID: "c", Incarnation: "i1"}}
	// Range 0 is in flight (b pending, a revoking); range 1 is c's and
	// settled; range 2 is a's (a revokes elsewhere, so it is pinned too).
	prev := leased(5, []uint64{0, q, half}, [][]string{{"b:P", "a:R"}, {"c:A"}, {"a:A"}})
	// The balancer wants everything on c.
	target := asg(0, []uint64{0}, [][]TaskID{own("c")})
	got := PinInFlight(prev, target, cur)
	if s := show(got); s != "0x0:b/A | 0x2000000000000000:c/A | 0x4000000000000000:a/A" {
		t.Errorf("pinned = %s", s)
	}
	if got.Leased || got.Validate() != nil {
		t.Errorf("a pinned target is a valid non-leased target: %v", got.Validate())
	}
	// A pinned owner that is no longer eligible: membership repair wins.
	delete(cur, "b")
	if s := show(PinInFlight(prev, target, cur)); s != "0x0:c/A | 0x4000000000000000:a/A" {
		t.Errorf("with b ineligible = %s", s)
	}
	// Nothing in flight: the target stands.
	if got := PinInFlight(leased(5, []uint64{0}, [][]string{{"a:A"}}), target, cur); got != target {
		t.Error("PinInFlight changed a target with nothing in flight")
	}
}
