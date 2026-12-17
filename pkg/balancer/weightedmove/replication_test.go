package weightedmove

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Hot-range replication (docs/design/hot-range-replication.md).

// hotWorld is a job's true load: bg spread evenly over the key space, plus
// hot on the single key at key.
type hotWorld struct {
	bg, hot float64
	key     keyspace.Key
}

func (w hotWorld) load(r keyspace.Range) float64 {
	l := w.bg * r.Fraction()
	if r.Contains(w.key) {
		l += w.hot
	}
	return l
}

// measure is what the tasks of a report: each replica its equal share of
// its range's true load, as routers that spread a range uniformly make it.
func (w hotWorld) measure(a *keyspace.Assignment) []keyspace.RangeLoad {
	var out []keyspace.RangeLoad
	for i, s := range a.Ranges {
		r := a.Range(i)
		for range s.Replicas {
			out = append(out, keyspace.RangeLoad{Range: r, Load: w.load(r) / float64(len(s.Replicas))})
		}
	}
	return out
}

// hotKeyReps is the replica count of the range holding w's hot key.
func hotKeyReps(a *keyspace.Assignment, key keyspace.Key) int {
	return len(a.Ranges[a.Find(key)].Replicas)
}

// extraOutside counts ranges other than the hot key's with more than min
// replicas: replication must stay asymmetric.
func extraOutside(a *keyspace.Assignment, key keyspace.Key, minR int) int {
	hot := a.Find(key)
	n := 0
	for i, s := range a.Ranges {
		if i != hot && len(s.Replicas) > minR {
			n++
		}
	}
	return n
}

// replParams keeps the test jobs small: 4 ranges per task, split up to 8.
func replParams(extra balancer.Params) balancer.Params {
	p := balancer.Params{"bootstrap_ranges_per_task": 4.0, "merge_ranges_per_task": 4.0, "split_ranges_per_task": 8.0}
	for k, v := range extra {
		p[k] = v
	}
	return p
}

// replJob runs rounds of balancing against a world, the way the control
// plane does: measure the assignment in force, balance, repeat.
type replJob struct {
	t          *testing.T
	b          balancer.Balancer
	in         balancer.Input
	reps       []int     // the hot key's replica count after each round
	imbalances []float64 // true imbalance after each round
}

func newReplJob(t *testing.T, b balancer.Balancer, tasks, minR, maxR int) *replJob {
	t.Helper()
	j := &replJob{t: t, b: b, in: balancer.Input{Tasks: tasksN(tasks), MinReplicas: minR, MaxReplicas: maxR}}
	j.in.Previous = balance(t, b, j.in).Assignment
	return j
}

func (j *replJob) run(w hotWorld, rounds int) *keyspace.Assignment {
	j.t.Helper()
	for range rounds {
		j.in.Load = w.measure(j.in.Previous)
		res := balance(j.t, j.b, j.in)
		a := res.Assignment
		if lo, hi := balancer.ReplicaBounds(j.in); lo > 0 {
			for i, s := range a.Ranges {
				if len(s.Replicas) < lo || len(s.Replicas) > hi {
					j.t.Fatalf("range %d has %d replicas, outside [%d, %d]", i, len(s.Replicas), lo, hi)
				}
			}
		}
		j.in.Previous = a
		j.reps = append(j.reps, hotKeyReps(a, w.key))
		per := make([]float64, len(a.Ranges))
		for i := range a.Ranges {
			per[i] = w.load(a.Range(i))
		}
		j.imbalances = append(j.imbalances, balancer.Imbalance(j.in.Tasks, balancer.TaskLoads(a.Ranges, per)))
	}
	return j.in.Previous
}

// changes counts the rounds in which the hot key's replica count changed,
// from round from on.
func (j *replJob) changes(from int) int {
	n := 0
	for i := max(from, 1); i < len(j.reps); i++ {
		if j.reps[i] != j.reps[i-1] {
			n++
		}
	}
	return n
}

func (j *replJob) last() float64 { return j.imbalances[len(j.imbalances)-1] }

// The hot key's range gains replicas until its load per replica is no
// longer above a task's fair load, and no further; max_replicas caps it;
// no other range is replicated; and imbalance falls accordingly.
//
// 10 tasks, background 100, a key carrying 60: total 160, fair load 16.
// The key's range carries 60 + 100/40 = 62.5, so it needs 4 replicas
// (15.6 each): 62.5/3 = 20.8 is still hot.
func TestHotKeyGainsReplicasUntilNotHot(t *testing.T) {
	w := hotWorld{bg: 100, hot: 60, key: keyspace.HashString("hot")}
	for _, tc := range []struct {
		maxR, wantReps int
		maxImbalance   float64
	}{
		{1, 1, 4.0},  // exclusive: the key's task carries 62.5 of a mean 16
		{3, 3, 1.4},  // capped: 20.8 per replica
		{8, 4, 1.12}, // free: stops at 4, not 8
	} {
		b := mustNew(t, replParams(nil))
		j := newReplJob(t, b, 10, 1, tc.maxR)
		// Phase 5 isolates the key by halving its range 15 times a round;
		// each round the cold pieces split off lose their inherited extra
		// replicas. 25 rounds take the range down to one key.
		a := j.run(w, 25)
		if got := hotKeyReps(a, w.key); got != tc.wantReps {
			t.Errorf("max_replicas %d: hot key on %d replicas, want %d (per round %v)", tc.maxR, got, tc.wantReps, j.reps)
		}
		if n := extraOutside(a, w.key, 1); n != 0 {
			t.Errorf("max_replicas %d: %d other ranges replicated", tc.maxR, n)
		}
		if j.last() > tc.maxImbalance {
			t.Errorf("max_replicas %d: imbalance %.3f, want <= %.2f (%s)", tc.maxR, j.last(), tc.maxImbalance, a.Stats.Reason)
		}
		if j.changes(5) != 0 {
			t.Errorf("max_replicas %d: replica count still changing after round 5: %v", tc.maxR, j.reps)
		}
	}
}

// A warm range — above the mean, but within one task's fair load — is
// rebalanced by reassignment, never replicated: replicate_above gates the
// paper's add-replica move. replicate_above 0 restores the ungated move.
func TestWarmRangeIsNotReplicated(t *testing.T) {
	// 4 tasks with two ranges each: t000's carry 3.5 each, the others' 1.5
	// (total 16, fair 4). t000 stands at 7, but neither of its ranges is
	// above the fair 4.
	tasks := tasksN(4)
	var ranges []keyspace.RangeAssignment
	starts := balancer.EvenStarts(8)
	for i, s := range starts {
		ranges = append(ranges, keyspace.RangeAssignment{Start: s, Replicas: []keyspace.Replica{{Task: tasks[i/2].ID}}})
	}
	prev, err := balancer.NewAssignment(nil, tasks, ranges)
	if err != nil {
		t.Fatal(err)
	}
	load := loadOf(prev, func(i int, _ keyspace.Range) float64 {
		if i < 2 {
			return 3.5 // t000: 7 of a fair 4, made of two warm ranges
		}
		return 1.5
	})
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 3, Load: load}
	params := balancer.Params{"bootstrap_ranges_per_task": 2.0, "merge_ranges_per_task": 2.0, "split_ranges_per_task": 2.0, "move_churn": 1.0, "min_imbalance": 1.0}
	a := balance(t, mustNew(t, params), in).Assignment
	for i, s := range a.Ranges {
		if len(s.Replicas) != 1 {
			t.Errorf("range %d (warm) got %d replicas: %s", i, len(s.Replicas), a.Stats.Reason)
		}
	}
	if a.Stats.Imbalance >= 7.0/4 {
		t.Errorf("imbalance %.3f not improved by reassignment", a.Stats.Imbalance)
	}
	// The paper's ungated phase 4 is free to replicate them.
	params["replicate_above"], params["unreplicate_below"] = 0.0, 0.0
	ungated := balance(t, mustNew(t, params), in).Assignment
	replicated := 0
	for _, s := range ungated.Ranges {
		if len(s.Replicas) > 1 {
			replicated++
		}
	}
	if replicated == 0 {
		t.Errorf("replicate_above 0 replicated nothing: %s", ungated.Stats.Reason)
	}
}

// Hysteresis: once the key cools into the band (still worth its replicas
// with one fewer, not hot enough for another) nothing changes; once it is
// cold, the extra replicas go in one round, down to min_replicas, and stay
// gone; heating it again brings them back. No round reverses the previous
// one's direction.
func TestReplicaCountHysteresis(t *testing.T) {
	for _, minR := range []int{1, 2} {
		key := keyspace.HashString("hot")
		b := mustNew(t, replParams(nil))
		j := newReplJob(t, b, 10, minR, 8)
		j.run(hotWorld{bg: 100, hot: 60, key: key}, 25)
		peak := j.reps[len(j.reps)-1]
		if peak < 4 {
			t.Fatalf("min %d: hot key on %d replicas, want >= 4: %v", minR, peak, j.reps)
		}
		// In the band: 32.5 on 4 replicas = 8.1, under a fair 13 (no add);
		// 32.5/3 = 10.8 is over half of it (no removal).
		mark := len(j.reps)
		j.run(hotWorld{bg: 100, hot: 30, key: key}, 10)
		for _, r := range j.reps[mark:] {
			if r != peak {
				t.Errorf("min %d: in the band the replica count moved: %v", minR, j.reps)
				break
			}
		}
		// Cold: the key is like any other; extra replicas are removed at
		// once and never re-added.
		mark = len(j.reps)
		a := j.run(hotWorld{bg: 100, hot: 0, key: key}, 10)
		if got := j.reps[mark]; got != minR {
			t.Errorf("min %d: one round after cooling the key has %d replicas, want %d: %v", minR, got, minR, j.reps)
		}
		if j.changes(mark+1) != 0 || extraOutside(a, key, minR) != 0 || hotKeyReps(a, key) != minR {
			t.Errorf("min %d: replicas came back or stayed elsewhere after cooling: %v", minR, j.reps)
		}
		// Hot again: back to the same count.
		mark = len(j.reps)
		j.run(hotWorld{bg: 100, hot: 60, key: key}, 25)
		if got := j.reps[len(j.reps)-1]; got != peak {
			t.Errorf("min %d: reheated key on %d replicas, want %d: %v", minR, got, peak, j.reps)
		}
		for i := mark + 1; i < len(j.reps); i++ {
			if j.reps[i] < j.reps[i-1] {
				t.Errorf("min %d: replicas removed while the key heats up: %v", minR, j.reps)
				break
			}
		}
	}
}

// replicatedEverywhere is prev with every one of n equal ranges on 2
// replicas: a job whose hot spots all cooled.
func replicatedEverywhere(t *testing.T, tasks []keyspace.Task, n int) *keyspace.Assignment {
	t.Helper()
	var ranges []keyspace.RangeAssignment
	for i, s := range balancer.EvenStarts(n) {
		ranges = append(ranges, keyspace.RangeAssignment{Start: s, Replicas: []keyspace.Replica{
			{Task: tasks[i%len(tasks)].ID}, {Task: tasks[(i+1)%len(tasks)].ID},
		}})
	}
	prev, err := balancer.NewAssignment(nil, tasks, ranges)
	if err != nil {
		t.Fatal(err)
	}
	return prev
}

// Cooling spends move_churn: removing one of a range's 2 replicas costs
// half its width. 40 ranges of 1/40 each and a 5% budget remove exactly 4
// per round, and the job sheds them over 10 rounds.
func TestCoolingWithinChurnBudget(t *testing.T) {
	tasks := tasksN(10)
	prev := replicatedEverywhere(t, tasks, 40)
	b := mustNew(t, replParams(balancer.Params{"move_churn": 0.05}))
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 2}
	for round := 1; round <= 12; round++ {
		in.Load = loadOf(in.Previous, func(int, keyspace.Range) float64 { return 1 })
		res := balance(t, b, in)
		left := 0
		for _, s := range res.Assignment.Ranges {
			if len(s.Replicas) > 1 {
				left++
			}
		}
		want := max(40-4*round, 0)
		if left != want {
			t.Fatalf("round %d: %d ranges still replicated, want %d (%s)", round, left, want, res.Assignment.Stats.Reason)
		}
		if round == 1 && !strings.Contains(res.Assignment.Stats.Reason, "unreplicated 4") {
			t.Errorf("reason %q does not count the removals", res.Assignment.Stats.Reason)
		}
		in.Previous = res.Assignment
	}
	// move_churn 0 removes nothing.
	b0 := mustNew(t, replParams(balancer.Params{"move_churn": 0.0}))
	in = balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 2, Load: loadOf(prev, func(int, keyspace.Range) float64 { return 1 })}
	if res := balance(t, b0, in); res.Changed {
		t.Errorf("zero budget changed the assignment: %s", res.Assignment.Stats.Reason)
	}
}

// Cooling fails static: with no measured load (a load source that is down)
// and on membership-only rounds, replicas stay where they are; with
// max_replicas = min_replicas it never applies.
func TestCoolingFailsStatic(t *testing.T) {
	tasks := tasksN(10)
	prev := replicatedEverywhere(t, tasks, 40)
	b := mustNew(t, replParams(nil))
	cold := loadOf(prev, func(int, keyspace.Range) float64 { return 1 })
	for name, in := range map[string]balancer.Input{
		"no load":         {Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 2},
		"membership only": {Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 2, Load: cold, MembershipOnly: true},
		"min = max":       {Previous: prev, Tasks: tasks, MinReplicas: 2, MaxReplicas: 2, Load: cold},
	} {
		if res := balance(t, b, in); res.Changed {
			t.Errorf("%s: changed the assignment: %s", name, res.Assignment.Stats.Reason)
		}
	}
}

// With sample counts, a range is unreplicated only if it is cold at the
// upper end of its measurement's confidence: a range measured from a few
// requests keeps its replicas, the same load measured from many loses them,
// and so does one that saw no request at all (a hot key gone silent).
func TestCoolingNeedsConfidentLoad(t *testing.T) {
	tasks := tasksN(10)
	prev := replicatedEverywhere(t, tasks, 40)
	b := mustNew(t, replParams(nil))
	// Load 1 per range: total 40, fair 4, cooling limit 0.5 x 4 = 2 on the
	// one replica left. At its upper bound, load + 1.5 x sqrt(samples) x
	// the load per sample, a range measured from 1,000 requests (1.047)
	// qualifies; one measured from 2 (2.06) does not. In the first case
	// range 0 reports zeros: 0 + 1.5 x sqrt(1) x 0.001 qualifies, first.
	measure := func(samples float64) []keyspace.RangeLoad {
		var out []keyspace.RangeLoad
		for i := range prev.Ranges {
			for range 2 {
				out = append(out, keyspace.RangeLoad{Range: prev.Range(i), Load: 0.5, Samples: samples / 2})
			}
		}
		return out
	}
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 2}
	in.Load = measure(1e3)
	in.Load[0].Load, in.Load[0].Samples, in.Load[1].Load, in.Load[1].Samples = 0, 0, 0, 0
	if res := balance(t, b, in); !strings.Contains(res.Assignment.Stats.Reason, "unreplicated") || len(res.Assignment.Ranges[0].Replicas) != 1 {
		t.Errorf("confidently cold ranges kept their replicas: %s", res.Assignment.Stats.Reason)
	}
	in.Load = measure(2) // one request per replica
	res := balance(t, b, in)
	for i, s := range res.Assignment.Ranges {
		if len(s.Replicas) != 2 {
			t.Fatalf("range %d unreplicated on a single sample: %s", i, res.Assignment.Stats.Reason)
		}
	}
}

// Replication decisions do not depend on the order tasks and load reports
// are listed in.
func TestReplicationDeterministic(t *testing.T) {
	w := hotWorld{bg: 100, hot: 60, key: keyspace.HashString("hot")}
	b := mustNew(t, replParams(nil))
	j := newReplJob(t, b, 10, 1, 8)
	j.run(w, 3)
	in := j.in
	in.Load = w.measure(in.Previous)
	want := balance(t, b, in).Assignment
	rng := rand.New(rand.NewSource(1))
	for range 5 {
		shuffled := in
		shuffled.Tasks = append([]keyspace.Task(nil), in.Tasks...)
		shuffled.Load = append([]keyspace.RangeLoad(nil), in.Load...)
		rng.Shuffle(len(shuffled.Tasks), func(a, b int) { shuffled.Tasks[a], shuffled.Tasks[b] = shuffled.Tasks[b], shuffled.Tasks[a] })
		rng.Shuffle(len(shuffled.Load), func(a, b int) { shuffled.Load[a], shuffled.Load[b] = shuffled.Load[b], shuffled.Load[a] })
		if got := balance(t, b, shuffled).Assignment; !balancer.SameAssignment(want, got) {
			t.Fatal("a permuted input changed the result")
		}
	}
}

// drained is the review's stall (drv2): 6 tasks, one key carrying 40% of
// the load on a one-key range replicated on t000 and t001 only, the other
// 60% spread over 120 ranges on t002-t005. The key needs 3 replicas (0.4/2
// is above the fair 1/6), but every task that could take one already holds
// a full share of background, so the paper's add-replica move never lowers
// the busiest task it touches. The replicate step adds the replica anyway
// and phase 4 sheds its task's background.
func drained(t *testing.T) (*keyspace.Assignment, []keyspace.Task, keyspace.Key) {
	t.Helper()
	tasks := tasksN(6)
	hot := keyspace.HashString("hot")
	var ranges []keyspace.RangeAssignment
	k := 0
	bg := func(start uint64) {
		ranges = append(ranges, keyspace.RangeAssignment{Start: start, Replicas: []keyspace.Replica{{Task: tasks[2+k%4].ID}}})
		k++
	}
	starts := balancer.EvenStarts(120)
	for i, s := range starts {
		end := keyspace.Size
		if i+1 < len(starts) {
			end = starts[i+1]
		}
		if !(keyspace.Range{Start: s, End: end}).Contains(hot) {
			bg(s)
			continue
		}
		if uint64(hot) > s {
			bg(s)
		}
		ranges = append(ranges, keyspace.RangeAssignment{Start: uint64(hot), Replicas: []keyspace.Replica{{Task: tasks[0].ID}, {Task: tasks[1].ID}}})
		if uint64(hot)+1 < end {
			bg(uint64(hot) + 1)
		}
	}
	prev, err := balancer.NewAssignment(nil, tasks, ranges)
	if err != nil {
		t.Fatal(err)
	}
	return prev, tasks, hot
}

func TestReplicateStepUnsticksDrainedHotRange(t *testing.T) {
	prev, tasks, hot := drained(t)
	w := hotWorld{bg: 60, hot: 40, key: hot}
	b := mustNew(t, nil)
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 3}
	var imb float64
	for round := range 12 {
		// Counted requests, so the noise-aware paths are on.
		in.Load = nil
		for i, s := range in.Previous.Ranges {
			r := in.Previous.Range(i)
			l := w.load(r) / float64(len(s.Replicas))
			for range s.Replicas {
				in.Load = append(in.Load, keyspace.RangeLoad{Range: r, Load: l, Samples: 1e5 * l})
			}
		}
		a := balance(t, b, in).Assignment
		in.Previous = a
		per := make([]float64, len(a.Ranges))
		for i := range a.Ranges {
			per[i] = w.load(a.Range(i))
		}
		imb = balancer.Imbalance(tasks, balancer.TaskLoads(a.Ranges, per))
		t.Logf("round %d: hot key on %d replicas, imbalance %.3f: %s", round, hotKeyReps(a, hot), imb, a.Stats.Reason)
		if round == 0 && hotKeyReps(a, hot) != 3 {
			t.Fatalf("first round: hot key on %d replicas, want 3", hotKeyReps(a, hot))
		}
	}
	if got := hotKeyReps(in.Previous, hot); got != 3 || imb > 1.06 {
		t.Errorf("after 12 rounds: hot key on %d replicas, imbalance %.3f; want 3 and the job balanced", got, imb)
	}
}

// equalRanges builds an assignment of len(owners) equal ranges, range i on
// the tasks owners[i] (indexes into tasks).
func equalRanges(t *testing.T, tasks []keyspace.Task, owners ...[]int) *keyspace.Assignment {
	t.Helper()
	var ranges []keyspace.RangeAssignment
	for i, s := range balancer.EvenStarts(len(owners)) {
		var reps []keyspace.Replica
		for _, o := range owners[i] {
			reps = append(reps, keyspace.Replica{Task: tasks[o].ID})
		}
		ranges = append(ranges, keyspace.RangeAssignment{Start: s, Replicas: reps})
	}
	a, err := balancer.NewAssignment(nil, tasks, ranges)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// Phase 4 removes a replica only where the cooling step would: never
// inside the hysteresis band. Range A (load 8 on t000 and t001) is in the
// band: 8 on one replica is above half the fair 9.33 and not above it. The
// cheapest relief of t000 (A 4 + B1 5 + B2 5 = 14) is dropping its A
// replica (t001 at 4 takes it, 8, for half A's width), which a gate at
// replicate_above allowed; moving B1 to t001 is what is left.
func TestPhase4KeepsReplicasInsideTheBand(t *testing.T) {
	tasks := tasksN(3)
	prev := equalRanges(t, tasks, []int{0, 1}, []int{0}, []int{0}, []int{2}, []int{2})
	loads := []float64{8, 5, 5, 5, 5}
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 2,
		Load: loadOf(prev, func(i int, _ keyspace.Range) float64 { return loads[i] })}
	b := mustNew(t, balancer.Params{"merge_ranges_per_task": 2.0, "split_ranges_per_task": 2.0, "bootstrap_ranges_per_task": 1.0, "move_churn": 1.0, "min_imbalance": 1.0})
	a := balance(t, b, in).Assignment
	if got := len(a.Ranges[0].Replicas); got != 2 {
		t.Errorf("range A (in the band) went to %d replicas: %s", got, a.Stats.Reason)
	}
	if !a.Ranges[1].HasTask("t001") && !a.Ranges[2].HasTask("t001") {
		t.Errorf("no B range moved to t001: %s", a.Stats.Reason)
	}
}

// A replica is added on the lower end of the range's measured load: a range
// measured from a dozen requests is not replicated on them, the same skew
// measured from 12,000 is.
//
// 4 tasks, 8 equal ranges: A carries 12 of 40 (fair 10) on t000, with two
// ranges of 4 (t000 at 20); the other five ranges of 4 are spread over
// t001-t003. Samples equal load (one request per unit). At 12 samples A's
// lower bound is 12 - 1.5 x sqrt(12) = 6.8: not hot. At 1,000x the load its
// lower bound is 0.986 of it: hot, so it gets a second replica.
func TestReplicateNeedsConfidentLoad(t *testing.T) {
	tasks := tasksN(4)
	prev := equalRanges(t, tasks, []int{0}, []int{0}, []int{0}, []int{1}, []int{1}, []int{2}, []int{2}, []int{3})
	b := mustNew(t, balancer.Params{"merge_ranges_per_task": 2.0, "split_ranges_per_task": 2.0, "bootstrap_ranges_per_task": 1.0, "move_churn": 1.0, "min_imbalance": 1.0})
	for _, tc := range []struct {
		scale    float64
		wantReps int
	}{{1, 1}, {1000, 2}} {
		in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 2}
		for i := range prev.Ranges {
			l := 4.0
			if i == 0 {
				l = 12
			}
			l *= tc.scale
			in.Load = append(in.Load, keyspace.RangeLoad{Range: prev.Range(i), Load: l, Samples: l})
		}
		a := balance(t, b, in).Assignment
		if got := len(a.Ranges[0].Replicas); got != tc.wantReps {
			t.Errorf("x%g: range A on %d replicas, want %d: %s", tc.scale, got, tc.wantReps, a.Stats.Reason)
		}
	}
}
