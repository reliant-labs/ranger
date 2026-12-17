package weightedmove

import (
	"math"
	"sort"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// workRange is a range in the working assignment. Its load is always
// prof.Load([lo, hi)): the load model is additive, so a merge sums loads and
// a split re-reads them from the profile.
type workRange struct {
	lo, hi uint64
	load   float64
	reps   []int // indexes into state.tasks
	// samp is how many measurements load sums (state.samples), 0 when
	// unknown; like load it sums over merges and is re-read on a split.
	samp float64
}

func (w *workRange) width() uint64 { return w.hi - w.lo }

func rangeOf(w workRange) keyspace.Range { return keyspace.Range{Start: w.lo, End: w.hi} }

// frac is a key count as a fraction of the key space: the unit churn is
// budgeted in.
func frac(width uint64) float64 { return float64(width) / float64(keyspace.Size) }

// state is the working assignment the five phases mutate. Tasks are indexed
// by their position in the ID-sorted list, so every tie is broken by task ID
// and a range's position, never by map order.
type state struct {
	tasks []keyspace.Task
	capv  []float64
	prof  *balancer.LoadProfile
	// samples is the profile of measurement counts, nil when the reports
	// carry none (or noise awareness is off): see noise.go.
	samples *balancer.LoadProfile
	ranges  []workRange
	load    []float64 // raw load per task, equal split among a range's replicas

	minReps, maxReps int
	// replicateAbove and unreplicateBelow are the hot-range replication
	// thresholds (Config); fair is the fair load of the largest task they
	// are relative to (fairLoad), fixed for the round.
	replicateAbove, unreplicateBelow float64
	fair                             float64
	// noiseMargin and perSample size the confidence interval of a range's
	// load (loadBounds); perSample is 0 without sample counts.
	noiseMargin, perSample float64
}

func newState(tasks []keyspace.Task, prof *balancer.LoadProfile, minReps, maxReps int) *state {
	s := &state{tasks: tasks, prof: prof, minReps: minReps, maxReps: maxReps}
	s.capv = make([]float64, len(tasks))
	for i, t := range tasks {
		s.capv[i] = t.EffectiveCapacity()
	}
	s.load = make([]float64, len(tasks))
	return s
}

// bootstrap starts from total equal ranges dealt round-robin over the tasks,
// minReps consecutive tasks per range.
func (s *state) bootstrap(total int) {
	starts := balancer.EvenStarts(total)
	s.ranges = make([]workRange, len(starts))
	for i, lo := range starts {
		hi := keyspace.Size
		if i+1 < len(starts) {
			hi = starts[i+1]
		}
		reps := make([]int, s.minReps)
		for k := range reps {
			reps[k] = (i + k) % len(s.tasks)
		}
		s.ranges[i] = workRange{lo: lo, hi: hi, load: s.prof.Load(keyspace.Range{Start: lo, End: hi}), reps: reps}
	}
	s.recompute()
}

// fromPrevious adopts prev's ranges, dropping replicas on tasks that are no
// longer eligible (phase 1's first half). It returns how many ranges lost
// a replica.
func (s *state) fromPrevious(prev *keyspace.Assignment) (orphaned int) {
	idx := make(map[keyspace.TaskID]int, len(s.tasks))
	for i, t := range s.tasks {
		idx[t.ID] = i
	}
	ranges := balancer.RangeBounds(prev.Ranges)
	s.ranges = make([]workRange, len(prev.Ranges))
	var nreps int
	for _, ps := range prev.Ranges {
		nreps += len(ps.Replicas)
	}
	backing := make([]int, 0, nreps)
	// A previous task's index is looked up once, not once per replica.
	known := make(map[keyspace.TaskID]int, len(prev.Tasks))
	for i, ps := range prev.Ranges {
		start := len(backing)
		for _, r := range ps.Replicas {
			t, seen := known[r.Task]
			if !seen {
				t = -1
				if j, ok := idx[r.Task]; ok {
					t = j
				}
				known[r.Task] = t
			}
			if t >= 0 {
				backing = append(backing, t)
			}
		}
		reps := backing[start:len(backing):len(backing)]
		if len(reps) < len(ps.Replicas) {
			orphaned++
		}
		s.ranges[i] = workRange{lo: ranges[i].Start, hi: ranges[i].End, load: 0, reps: reps}
	}
	loads := s.prof.Project(ranges)
	for i := range s.ranges {
		s.ranges[i].load = loads[i]
	}
	if s.samples != nil {
		for i, n := range s.samples.Project(ranges) {
			s.ranges[i].samp = n
		}
	}
	s.recompute()
	return orphaned
}

// snapshot is a copy of the working assignment that restore brings back.
// Replica lists are shared, not copied: every phase replaces a range's list
// rather than editing it in place.
type snapshot struct {
	ranges []workRange
	load   []float64
}

func (s *state) snapshot() snapshot {
	return snapshot{ranges: append([]workRange(nil), s.ranges...), load: append([]float64(nil), s.load...)}
}

func (s *state) restore(snap snapshot) {
	s.ranges = snap.ranges
	s.load = snap.load
}

// materialProgress also accepts a smaller (or equally high) peak with a
// materially smaller aggregate squared deviation, when phase 4 made moves.
// A tight churn budget can relieve only some of several tied hot tasks;
// discarding that round would make staged recovery impossible. In a plateau
// dominated by one unsplittable key, shuffling its cold tail does not change
// this normalized spread materially either.
func (s *state) materialProgress(snap snapshot, before, after, minImprovement float64, moves int) bool {
	if minImprovement == 0 || before-after >= minImprovement*before {
		return true
	}
	if moves == 0 || after > before+epsilon {
		return false
	}
	oldSpread, newSpread := s.spread(snap.load), s.spread(s.load)
	return oldSpread > 0 && oldSpread-newSpread >= minImprovement*oldSpread
}

func (s *state) spread(load []float64) float64 {
	var sum float64
	for i, l := range load {
		sum += l / s.capv[i]
	}
	mean := sum / float64(len(load))
	if mean <= 0 {
		return 0
	}
	var spread float64
	for i, l := range load {
		d := l/s.capv[i]/mean - 1
		spread += d * d
	}
	return spread
}

// recompute rebuilds the per-task loads from scratch, shedding the rounding
// error incremental updates accumulate.
func (s *state) recompute() {
	for i := range s.load {
		s.load[i] = 0
	}
	for i := range s.ranges {
		s.addShares(&s.ranges[i], s.ranges[i].load, 1)
	}
}

// addShares adds sign * (load split equally over sl's replicas) to the
// per-task loads; a range with no replicas carries no load.
func (s *state) addShares(sl *workRange, load float64, sign float64) {
	if len(sl.reps) == 0 {
		return
	}
	share := sign * load / float64(len(sl.reps))
	for _, t := range sl.reps {
		s.load[t] += share
	}
}

// setReps replaces range i's replicas, keeping the per-task loads exact.
func (s *state) setReps(i int, reps []int) {
	sl := &s.ranges[i]
	s.addShares(sl, sl.load, -1)
	sl.reps = reps
	s.addShares(sl, sl.load, 1)
}

// delta is a change to one task's raw load.
type delta struct {
	t int
	d float64
}

// deltasFor appends to buf the per-task load changes of replacing a range
// carrying oldLoad on oldReps by one carrying newLoad on newReps, one entry
// per affected task.
func deltasFor(buf []delta, oldLoad float64, oldReps []int, newLoad float64, newReps []int) []delta {
	add := func(t int, d float64) {
		for i := range buf {
			if buf[i].t == t {
				buf[i].d += d
				return
			}
		}
		buf = append(buf, delta{t, d})
	}
	if len(oldReps) > 0 {
		for _, t := range oldReps {
			add(t, -oldLoad/float64(len(oldReps)))
		}
	}
	if len(newReps) > 0 {
		for _, t := range newReps {
			add(t, newLoad/float64(len(newReps)))
		}
	}
	return buf
}

// utilRange returns the largest utilization among the tasks whose load
// actually changes (the "affected tasks"), before and after applying their
// deltas. A replica that keeps its share is not affected: counting it would
// let an unchanged, equally hot replica hide the improvement of a move.
func (s *state) utilRange(ds []delta) (before, after float64) {
	for _, d := range ds {
		if d.d == 0 {
			continue
		}
		before = max(before, s.load[d.t]/s.capv[d.t])
		after = max(after, (s.load[d.t]+d.d)/s.capv[d.t])
	}
	return before, after
}

func (s *state) applyDeltas(ds []delta) {
	for _, d := range ds {
		s.load[d.t] += d.d
	}
}

func (s *state) util(t int) float64 { return s.load[t] / s.capv[t] }

// extremes returns the hottest and coldest tasks (lowest index on ties), the
// mean utilization and the imbalance.
func (s *state) extremes() (hot, cold int, mean, imbalance float64) {
	uh, uc := s.util(0), s.util(0)
	var sum float64
	for t := range s.tasks {
		u := s.util(t)
		sum += u
		if u > uh {
			hot, uh = t, u
		}
		if u < uc {
			cold, uc = t, u
		}
	}
	mean = sum / float64(len(s.tasks))
	imbalance = 1
	if mean > 0 {
		imbalance = uh / mean
	}
	return hot, cold, mean, imbalance
}

func (s *state) imbalance() float64 {
	_, _, _, imb := s.extremes()
	return imb
}

// coldest is the task with the lowest utilization that is not in exclude
// (lowest index on ties).
func (s *state) coldest(exclude []int) int {
	best := -1
	var bu float64
	for t := range s.tasks {
		if contains(exclude, t) {
			continue
		}
		if u := s.util(t); best < 0 || u < bu {
			best, bu = t, u
		}
	}
	return best
}

func contains(xs []int, x int) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

// repair is phases 1 and 2: give ranges that lost replicas enough new ones,
// then enforce the configured replica bounds. New replicas go to the coldest
// eligible task; ranges are handled hottest first so the big ones get the
// emptiest tasks. Returns the number of ranges whose replica set changed
// (excluding the replicas dropped at adoption time).
func (s *state) repair() (changed int) {
	var need []int
	for i := range s.ranges {
		if len(s.ranges[i].reps) < s.minReps {
			need = append(need, i)
		}
	}
	sort.SliceStable(need, func(a, b int) bool { return s.ranges[need[a]].load > s.ranges[need[b]].load })
	for _, i := range need {
		reps := append([]int(nil), s.ranges[i].reps...)
		for len(reps) < s.minReps {
			reps = append(reps, s.coldest(reps))
		}
		s.setReps(i, reps)
		changed++
	}
	for i := range s.ranges {
		if len(s.ranges[i].reps) <= s.maxReps {
			continue
		}
		reps := append([]int(nil), s.ranges[i].reps...)
		for len(reps) > s.maxReps {
			worst := 0
			for k := 1; k < len(reps); k++ {
				if uk, uw := s.util(reps[k]), s.util(reps[worst]); uk > uw || (uk == uw && reps[k] > reps[worst]) {
					worst = k
				}
			}
			reps = append(reps[:worst], reps[worst+1:]...)
		}
		s.setReps(i, reps)
		changed++
	}
	return changed
}

// fairLoad is the load the largest task carries when every task is at the
// mean utilization: total load x its share of the total capacity (total / N
// for N equal tasks). A range whose load per replica exceeds it cannot be
// held by any single task without that task standing above the mean, which
// reassignment cannot fix; only a split or another replica can. The total
// is invariant across the phases (merges sum loads, splits re-read them), so
// it is computed once per round.
func (s *state) fairLoad() float64 {
	var total, capSum, capMax float64
	for i := range s.ranges {
		total += s.ranges[i].load
	}
	for _, c := range s.capv {
		capSum += c
		capMax = max(capMax, c)
	}
	if !(capSum > 0) {
		return 0
	}
	return total * capMax / capSum
}

// loadPerSample is the job's mean load per measurement (sample), 0 when
// sample counts are unknown: the unit loadBounds widens a range's load by.
func (s *state) loadPerSample() float64 {
	if s.samples == nil {
		return 0
	}
	var load, samp float64
	for i := range s.ranges {
		load += s.ranges[i].load
		samp += s.ranges[i].samp
	}
	if !(samp > 0) {
		return 0
	}
	return load / samp
}

// loadBounds is the confidence interval of a range's measured load that the
// replication decisions use: load -/+ margin x sqrt(max(samples, 1)) x u, u
// being the job's mean load per sample (state.perSample) — load x (1 -/+
// margin / sqrt(samples)) for a well-measured range, and margin samples'
// worth either side of a range that saw none. A replica is added on the
// lower bound and removed on the upper one, so neither is decided on a
// lucky draw: a range measured from a handful of requests is neither
// replicated nor unreplicated by them, and a hot key that went silent is
// still unreplicated. Without sample counts both are the load.
func (s *state) loadBounds(sl *workRange) (lo, hi float64) {
	if !(s.perSample > 0) || !(s.noiseMargin > 0) {
		return sl.load, sl.load
	}
	d := s.noiseMargin * math.Sqrt(max(sl.samp, 1)) * s.perSample
	return max(sl.load-d, 0), sl.load + d
}

// paperReplication is replicate_above 0: the paper's phase 4, whose
// add-replica and remove-replica moves compete on weight alone, with no
// replicate or cooling step (Config.Validate forces unreplicate_below 0).
func (s *state) paperReplication() bool { return !(s.replicateAbove > 0) }

// canAdd is phase 4's gate on adding a replica to sl: the range is hot
// (its lower-bound load per replica above replicate_above x the fair load).
func (s *state) canAdd(sl *workRange) bool {
	if s.paperReplication() {
		return sl.load > 0
	}
	lo, _ := s.loadBounds(sl)
	return lo/float64(len(sl.reps)) > s.replicateAbove*s.fair
}

// canRemove is phase 4's gate on removing one of sl's replicas: the
// cooling step's own test (its upper-bound load per replica after the
// removal at most unreplicate_below x the fair load), so phase 4 never
// removes a replica inside the hysteresis band, and with cooling off
// (unreplicate_below 0) never at all.
func (s *state) canRemove(sl *workRange) bool {
	if s.paperReplication() {
		return true
	}
	n := len(sl.reps)
	if !(s.unreplicateBelow > 0) || n < 2 {
		return false
	}
	_, hi := s.loadBounds(sl)
	return hi/float64(n-1) <= s.unreplicateBelow*s.fair
}

// replicate is the replicate step of hot-range replication: every hot range
// (lower-bound load per replica above replicate_above x the fair load) below
// max_replicas is raised to the replica count that makes it not hot,
// ceil(lower bound / (replicate_above x fair load)), capped at max_replicas.
// Ranges are taken hottest per replica first, each new replica placed on
// the coldest task not already serving the range (recomputed after every
// placement). Each new replica costs the range's width; a range whose
// additions do not all fit the remaining budget gets as many as fit, one
// that fits none is skipped and scanning continues.
//
// It decides the count from the range's own load, never from whether an
// added replica lowers the busiest task this round: once the other ranges
// have left a hot range's tasks, the coldest task holds a full share of
// background and the paper's add-replica move no longer pays for itself,
// though the range is still too hot for its replicas. Phase 4 then sheds
// the new replica's task of its other ranges.
func (s *state) replicate(budget float64) (added int, churn float64) {
	if budget <= 0 || s.paperReplication() || len(s.tasks) < 2 {
		return 0, 0
	}
	limit := s.replicateAbove * s.fair
	if !(limit > 0) {
		return 0, 0
	}
	type cand struct {
		i   int
		lo  float64
		per float64
	}
	var cs []cand
	for i := range s.ranges {
		sl := &s.ranges[i]
		if len(sl.reps) >= s.maxReps {
			continue
		}
		lo, _ := s.loadBounds(sl)
		if per := lo / float64(len(sl.reps)); per > limit {
			cs = append(cs, cand{i: i, lo: lo, per: per})
		}
	}
	sort.SliceStable(cs, func(a, b int) bool { return cs[a].per > cs[b].per })
	for _, c := range cs {
		sl := &s.ranges[c.i]
		n := len(sl.reps)
		want := s.maxReps
		if q := c.lo / limit; q < float64(want) {
			want = max(int(math.Ceil(q)), n+1)
		}
		k := want - n
		if fit := (budget - churn) / frac(sl.width()); fit < float64(k) {
			k = int(fit + epsilon) // fit < k <= max_replicas: no overflow
		}
		if k <= 0 {
			continue
		}
		for range k {
			reps := append(append([]int(nil), sl.reps...), s.coldest(sl.reps))
			s.setReps(c.i, reps)
		}
		churn += frac(sl.width()) * float64(k)
		added += k
	}
	return added, churn
}

// cool is the cooling step of hot-range replication: every range above
// min_replicas whose load per replica after a removal would be at most
// unreplicate_below x the fair load loses replicas, as many as keep that
// true, the one on the most utilized task first (highest index on ties,
// like repair). Ranges are taken in ascending order of that post-removal
// load, so the clearly cold ones go first when the budget binds. A range
// whose removals do not all fit the remaining budget loses as many as fit;
// one that fits none is skipped and scanning continues. The load is the
// upper end of loadBounds.
//
// It returns the replicas removed and the churn spent, each removal of k
// of R replicas costing width x k / R (moveCost).
func (s *state) cool(budget float64) (removed int, churn float64) {
	if budget <= 0 || !(s.unreplicateBelow > 0) || s.maxReps <= s.minReps {
		return 0, 0
	}
	limit := s.unreplicateBelow * s.fair
	type cand struct {
		i    int
		load float64 // the load the test uses (upper bound with counts)
		per  float64 // load per replica after one removal
	}
	var cs []cand
	for i := range s.ranges {
		sl := &s.ranges[i]
		n := len(sl.reps)
		if n <= s.minReps {
			continue
		}
		_, l := s.loadBounds(sl)
		if per := l / float64(n-1); per <= limit {
			cs = append(cs, cand{i: i, load: l, per: per})
		}
	}
	sort.SliceStable(cs, func(a, b int) bool { return cs[a].per < cs[b].per })
	for _, c := range cs {
		sl := &s.ranges[c.i]
		n := len(sl.reps)
		k := 0
		for n-k > s.minReps && c.load/float64(n-k-1) <= limit {
			k++
		}
		// Removing k of n costs frac(width) x k / n; keep as many as the
		// remaining budget requires.
		if fit := (budget - churn) * float64(n) / frac(sl.width()); fit < float64(k) {
			k = int(fit + epsilon) // fit < k <= n: no overflow
		}
		if k <= 0 {
			continue
		}
		reps := append([]int(nil), sl.reps...)
		for range k {
			worst := 0
			for j := 1; j < len(reps); j++ {
				if uj, uw := s.util(reps[j]), s.util(reps[worst]); uj > uw || (uj == uw && reps[j] > reps[worst]) {
					worst = j
				}
			}
			reps = append(reps[:worst], reps[worst+1:]...)
		}
		churn += moveCost(sl.width(), sl.reps, reps)
		s.setReps(c.i, reps)
		removed += k
	}
	return removed, churn
}

// toRanges converts the working state to the public representation.
func (s *state) toRanges() []keyspace.RangeAssignment {
	var n int
	for _, sl := range s.ranges {
		n += len(sl.reps)
	}
	backing := make([]keyspace.Replica, 0, n)
	out := make([]keyspace.RangeAssignment, len(s.ranges))
	for i, sl := range s.ranges {
		start := len(backing)
		for _, t := range sl.reps {
			backing = append(backing, keyspace.Replica{Task: s.tasks[t].ID})
		}
		out[i] = keyspace.RangeAssignment{Start: sl.lo, Replicas: backing[start:len(backing):len(backing)]}
	}
	return out
}

// usedTasks is the Tasks map of the working assignment: the tasks some range
// references.
func (s *state) usedTasks() map[keyspace.TaskID]keyspace.Task {
	used := make([]bool, len(s.tasks))
	for i := range s.ranges {
		for _, t := range s.ranges[i].reps {
			used[t] = true
		}
	}
	out := make(map[keyspace.TaskID]keyspace.Task, len(s.tasks))
	for t, ok := range used {
		if ok {
			out[s.tasks[t].ID] = s.tasks[t]
		}
	}
	return out
}
