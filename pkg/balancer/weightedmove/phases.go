package weightedmove

import (
	"cmp"
	"container/heap"
	"math"
	"slices"
)

// epsilon absorbs float rounding in budget and threshold comparisons.
const epsilon = 1e-12

// moveCost is the churn, as a fraction of the key space, of changing a
// slice of the given width from replica set old to new: the keys a task must
// newly load (width x replicas gained); or, for a pure removal, the affected
// share of the slice's routing (width x lost / replicas before).
func moveCost(width uint64, old, next []int) float64 {
	gained, lost := 0, 0
	for _, t := range next {
		if !contains(old, t) {
			gained++
		}
	}
	for _, t := range old {
		if !contains(next, t) {
			lost++
		}
	}
	switch {
	case gained > 0:
		return frac(width) * float64(gained)
	case lost > 0:
		return frac(width) * float64(lost) / float64(len(old))
	}
	return 0
}

func sameSet(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for _, t := range a {
		if !contains(b, t) {
			return false
		}
	}
	return true
}

// ---- phase 3: merge adjacent cold slices ----

type pair struct {
	load        float64
	left, right int
	lver, rver  int
}

type pairHeap []pair

func (p pair) before(o pair) bool {
	if p.load != o.load {
		return p.load < o.load
	}
	return p.left < o.left
}

func (h pairHeap) Len() int           { return len(h) }
func (h pairHeap) Less(i, j int) bool { return h[i].before(h[j]) }
func (h pairHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *pairHeap) Push(x any)        { *h = append(*h, x.(pair)) }
func (h *pairHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// shrink is phase 3's first step when the assignment is already above
// max_total_slices (the operator lowered the cap, or it was published under
// an older, looser one): it merges adjacent pairs, coldest first, down to
// maxSlices regardless of how hot the pair is, within the merge churn budget
// and the same maximum-utilization guard as merge. Pairs with equal owners
// merge for free.
func (s *state) shrink(budget float64, maxSlices int) (merged int, churn float64) {
	return s.mergeTo(budget, maxSlices, true)
}

// merge is phase 3. While there are more than limit slices in all, it
// takes adjacent pairs in ascending order of combined load and merges one
// when (b) the merged load is below the mean slice load and (c) moving the
// narrower slice onto the other's tasks does not push any receiving task
// above the maximum utilization at the start of the phase, until budget (a
// fraction of the key space) of churn is spent. A pair that does not fit the
// budget or violates (c) is skipped and scanning continues. The mean slice
// load is total/current slice count, so it rises as slices merge.
func (s *state) merge(budget float64, limit int) (merged int, churn float64) {
	return s.mergeTo(budget, limit, false)
}

// mergeTo is merge; force drops the "merged load below the mean" conditions
// so any adjacent pair may merge (see shrink).
func (s *state) mergeTo(budget float64, limit int, force bool) (merged int, churn float64) {
	n := len(s.slices)
	if limit < 1 || n <= limit || n < 2 {
		return 0, 0
	}
	var total float64
	for _, sl := range s.slices {
		total += sl.load
	}
	var maxUtil float64
	for t := range s.tasks {
		maxUtil = max(maxUtil, s.util(t))
	}

	next := make([]int, n)
	alive := make([]bool, n)
	ver := make([]int, n)
	for i := range next {
		next[i] = i + 1
		alive[i] = true
	}
	next[n-1] = -1
	// The mean slice load only rises as slices merge, up to total/limit when
	// the floor is reached, so a pair at or above that can never qualify.
	ceiling := total / float64(limit)
	if force {
		ceiling = math.Inf(1)
	}
	// The initial candidates are sorted once; pairs created by merges go
	// through a small heap, and each step takes the smaller of the two heads.
	base := make([]pair, 0, n-1)
	for i := 0; i+1 < n; i++ {
		if l := s.slices[i].load + s.slices[i+1].load; l < ceiling {
			base = append(base, pair{load: l, left: i, right: i + 1})
		}
	}
	slices.SortFunc(base, func(a, b pair) int {
		if c := cmp.Compare(a.load, b.load); c != 0 {
			return c
		}
		return cmp.Compare(a.left, b.left)
	})
	var h pairHeap
	bi := 0
	prev := make([]int, n)
	for i := range prev {
		prev[i] = i - 1
	}

	push := func(l, r int) {
		if l >= 0 && r >= 0 {
			heap.Push(&h, pair{load: s.slices[l].load + s.slices[r].load, left: l, right: r, lver: ver[l], rver: ver[r]})
		}
	}
	count := n
scan:
	for count > limit {
		var p pair
		switch {
		case bi < len(base) && (h.Len() == 0 || !h[0].before(base[bi])):
			p = base[bi]
			bi++
		case h.Len() > 0:
			p = heap.Pop(&h).(pair)
		default:
			break scan
		}
		if !alive[p.left] || !alive[p.right] || next[p.left] != p.right || ver[p.left] != p.lver || ver[p.right] != p.rver {
			continue
		}
		if !force && p.load >= total/float64(count)-epsilon*total/float64(count) {
			break // (b): everything left in the heap is at least as hot
		}
		x, y := &s.slices[p.left], &s.slices[p.right]
		src, dst := x, y
		if y.width() < x.width() || (y.width() == x.width() && y.load < x.load) {
			src, dst = y, x
		}
		cost, ok := s.mergeMove(src, dst, maxUtil, budget-churn)
		if !ok {
			continue
		}
		x.hi = y.hi
		x.load += y.load
		x.samp += y.samp
		x.reps = dst.reps
		alive[p.right] = false
		next[p.left] = next[p.right]
		if nr := next[p.right]; nr >= 0 {
			prev[nr] = p.left
		}
		ver[p.left]++
		count--
		merged++
		churn += cost
		push(prev[p.left], p.left)
		push(p.left, next[p.left])
	}
	if merged == 0 {
		return 0, 0
	}
	out := make([]wslice, 0, count)
	for i := 0; i >= 0; i = next[i] {
		out = append(out, s.slices[i])
	}
	s.slices = out
	return merged, churn
}

// mergeMove makes src's replicas equal dst's so the two can be joined, and
// applies the load change. It reports the churn spent and false, applying
// nothing, when the move exceeds the remaining budget or would push a
// receiving task above maxUtil.
func (s *state) mergeMove(src, dst *wslice, maxUtil, remaining float64) (cost float64, ok bool) {
	if sameSet(src.reps, dst.reps) {
		return 0, true
	}
	cost = moveCost(src.width(), src.reps, dst.reps)
	if cost > remaining+epsilon {
		return 0, false
	}
	ds := deltasFor(nil, src.load, src.reps, src.load, dst.reps)
	for _, d := range ds {
		if d.d > 0 && (s.load[d.t]+d.d)/s.capv[d.t] > maxUtil*(1+1e-9) {
			return 0, false
		}
	}
	s.applyDeltas(ds)
	return cost, true
}

// ---- phase 4: weighted moves ----

// maxMoveWork bounds phase 4's work, in candidate slices examined, whatever
// the job's size or churn budget: about 20M examinations, a fraction of a
// second. Phase 4's cost is iterations x slices on the hottest task, which a
// job of few tasks and very many slices would otherwise make quadratic.
// Real rounds make tens of moves and stay far below it; hitting it just ends
// the round early, and the next one continues from the improved assignment.
const maxMoveWork = 4_000_000

type moveKind int

// The order is the tie-break among equally weighted moves of one slice.
const (
	moveReassign moveKind = iota
	moveAddReplica
	moveRemoveReplica
)

type move struct {
	slice int
	kind  moveKind
	reps  []int
	w     float64
	cost  float64
}

func (m move) better(o move) bool {
	if m.w != o.w {
		return m.w > o.w
	}
	if m.slice != o.slice {
		return m.slice < o.slice
	}
	return m.kind < o.kind
}

// weightedMoves is phase 4. Each iteration it finds the hottest task h and
// the coldest task c and, for every slice on h, considers reassigning it to
// the coldest task not already serving it, adding a replica there, and
// removing h's replica; moves that would break the replica bounds are not
// generated. A move's benefit is the reduction in the largest utilization
// among the tasks it touches, over the mean utilization; its weight is
// benefit / churn. The best-weighted move that fits the remaining budget
// is applied, and everything is recomputed, until the budget is spent, no
// move improves, or imbalance falls below stopAt. With sample counts known
// (s.samples) a move whose benefit does not exceed margin times the noise of
// the load it moves is not a candidate (see noise.go).
func (s *state) weightedMoves(budget, stopAt, margin float64) (moves int, churn float64) {
	if budget <= 0 || len(s.tasks) < 2 {
		return 0, 0
	}
	per := make([][]int, len(s.tasks))
	for i, sl := range s.slices {
		for _, t := range sl.reps {
			per[t] = append(per[t], i)
		}
	}
	// Scratch replica lists for the three candidate moves of one slice; a
	// winning candidate is copied out, so the hot loop allocates only when a
	// move improves on the best so far.
	var (
		buf                      []delta
		reassign, addRep, remRep []int
		bestReps                 []int
		work                     int
	)
	maxIter := 4*len(s.slices) + 4*len(s.tasks)
	for iter := 0; iter < maxIter && work < maxMoveWork; iter++ {
		hot, cold, mean, imb := s.extremes()
		if mean <= 0 || imb < stopAt || hot == cold {
			break
		}
		work += len(per[hot]) + len(s.tasks)
		var best move
		found := false
		for _, i := range per[hot] {
			sl := &s.slices[i]
			if sl.load <= 0 {
				continue
			}
			dest := cold
			if contains(sl.reps, dest) {
				dest = s.coldest(sl.reps)
			}
			try := func(kind moveKind, reps []int) {
				cost := moveCost(sl.width(), sl.reps, reps)
				if cost <= 0 || churn+cost > budget+epsilon {
					return
				}
				buf = deltasFor(buf[:0], sl.load, sl.reps, sl.load, reps)
				before, after := s.utilRange(buf)
				benefit := (before - after) / mean
				if benefit <= epsilon || !s.signal(sl, buf, before-after, margin) {
					return
				}
				m := move{slice: i, kind: kind, w: benefit / cost, cost: cost}
				if !found || m.better(best) {
					bestReps = append(bestReps[:0], reps...)
					m.reps = bestReps
					best, found = m, true
				}
			}
			if dest >= 0 {
				reassign = append(reassign[:0], sl.reps...)
				for k, t := range reassign {
					if t == hot {
						reassign[k] = dest
					}
				}
				try(moveReassign, reassign)
				if len(sl.reps) < s.maxReps {
					addRep = append(append(addRep[:0], sl.reps...), dest)
					try(moveAddReplica, addRep)
				}
			}
			if len(sl.reps) > s.minReps {
				remRep = remRep[:0]
				for _, t := range sl.reps {
					if t != hot {
						remRep = append(remRep, t)
					}
				}
				try(moveRemoveReplica, remRep)
			}
		}
		if !found {
			break
		}
		old := s.slices[best.slice].reps
		for _, t := range old {
			if !contains(best.reps, t) {
				per[t] = removeInt(per[t], best.slice)
			}
		}
		for _, t := range best.reps {
			if !contains(old, t) {
				per[t] = append(per[t], best.slice)
			}
		}
		// best.reps is reused as scratch by the next iteration's winner, so
		// the slice owns its own copy.
		s.setReps(best.slice, append([]int(nil), best.reps...))
		moves++
		churn += best.cost
	}
	return moves, churn
}

func removeInt(xs []int, x int) []int {
	for i, v := range xs {
		if v == x {
			xs[i] = xs[len(xs)-1]
			return xs[:len(xs)-1]
		}
	}
	return xs
}

// ---- phase 5: split hot slices ----

// splitHeap is a max-heap of indexes into pool by slice load, then by key
// order; it holds indexes so swaps do not copy slices.
type splitHeap struct {
	pool []wslice
	idx  []int
}

func (h *splitHeap) Len() int { return len(h.idx) }
func (h *splitHeap) Less(i, j int) bool {
	a, b := &h.pool[h.idx[i]], &h.pool[h.idx[j]]
	if a.load != b.load {
		return a.load > b.load
	}
	return a.lo < b.lo
}
func (h *splitHeap) Swap(i, j int) { h.idx[i], h.idx[j] = h.idx[j], h.idx[i] }
func (h *splitHeap) Push(x any)    { h.idx = append(h.idx, x.(int)) }
func (h *splitHeap) Pop() any {
	x := h.idx[len(h.idx)-1]
	h.idx = h.idx[:len(h.idx)-1]
	return x
}

// split is phase 5. Hottest slice first, it splits at the midpoint any
// slice whose load is at least factor times the mean slice load, while
// there are fewer than maxSlices slices in all (the caller's bound, never
// used to size an allocation). Halves are candidates again,
// and loads are re-read from the load profile so a split that falls on a
// load boundary is not assumed to be even. Owners are unchanged. A
// single-key slice cannot be split.
func (s *state) split(factor float64, maxSlices int) (splits int) {
	if len(s.slices) >= maxSlices {
		return 0
	}
	var total float64
	for _, sl := range s.slices {
		total += sl.load
	}
	if total <= 0 {
		return 0
	}
	// The mean slice load only falls as slices are added, down to
	// total/maxSlices; a slice below factor times that never qualifies.
	floor := factor * total / float64(maxSlices) * (1 - epsilon)
	est := 2 * len(s.slices)
	h := &splitHeap{pool: make([]wslice, len(s.slices), est), idx: make([]int, 0, len(s.slices))}
	copy(h.pool, s.slices)
	// next threads the pool in key order: a split inserts its right half
	// after the left, so no re-sort is needed.
	next := make([]int, len(s.slices), est)
	for i := range next {
		if h.pool[i].load >= floor {
			h.idx = append(h.idx, i)
		}
		next[i] = i + 1
	}
	next[len(next)-1] = -1
	heap.Init(h)
	count := len(s.slices)
	for h.Len() > 0 && count < maxSlices {
		top := h.idx[0]
		sl := h.pool[top]
		if sl.load < factor*total/float64(count)*(1-epsilon) {
			break
		}
		if sl.width() < 2 {
			heap.Pop(h) // unsplittable; it stays in the pool
			continue
		}
		mid := sl.lo + sl.width()/2
		left := wslice{lo: sl.lo, hi: mid, reps: sl.reps}
		left.load = s.prof.Load(rangeOf(left))
		right := wslice{lo: mid, hi: sl.hi, reps: sl.reps, load: max(sl.load-left.load, 0)}
		if s.samples != nil {
			left.samp = s.samples.Load(rangeOf(left))
			right.samp = max(sl.samp-left.samp, 0)
		}
		h.pool[top] = left
		h.pool = append(h.pool, right)
		next = append(next, next[top])
		next[top] = len(h.pool) - 1
		if left.load >= floor {
			heap.Fix(h, 0)
		} else {
			heap.Pop(h)
		}
		if right.load >= floor {
			heap.Push(h, len(h.pool)-1)
		}
		count++
		splits++
	}
	if splits == 0 {
		return 0
	}
	out := make([]wslice, 0, len(h.pool))
	for i := 0; i >= 0; i = next[i] {
		out = append(out, h.pool[i])
	}
	s.slices = out
	return splits
}
