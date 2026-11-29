package rangelet

import (
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"

	"github.com/reliant-labs/ranger/pkg/internal/rangerconn"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// cell is one shard of a range's load counter: a float64 accumulated with
// compare-and-swap, plus the number of additions, padded to its own cache
// line so that cores recording load for the same hot range do not fight over
// one line.
type cell struct {
	bits  atomic.Uint64
	count atomic.Uint64
	_     [48]byte
}

func (c *cell) add(x float64) {
	for {
		o := c.bits.Load()
		if c.bits.CompareAndSwap(o, math.Float64bits(math.Float64frombits(o)+x)) {
			break
		}
	}
	c.count.Add(1)
}

// take returns the accumulated value and the number of additions behind it,
// and resets both. An add racing with take lands either in the returned
// values or in the next window, never nowhere; its cost and its count may
// straddle the boundary, which is off by one sample in one window.
func (c *cell) take() (load float64, samples uint64) {
	return math.Float64frombits(c.bits.Swap(0)), c.count.Swap(0)
}

// RecordLoad adds cost to the load of the range containing the application
// key key, for this task's next load report. Pass 1 per request for request
// rate, or any application-defined unit (bytes, CPU-seconds). Non-positive,
// NaN and infinite costs are ignored.
//
// Load recorded by a goroutine that read the assignment just before it was
// replaced is still counted for the next two reports; later than that it is
// dropped.
//
// Each accepted call is also one sample of the report's Samples count, which
// lets the balancer tell load imbalance from sampling noise.
//
// Only keys this task serves are counted. A key it does not serve is a
// misrouted request — its load belongs to the task that does serve it, and
// charging it here would make a range look hot on the wrong task — so it is
// counted in Misrouted instead. Before the first assignment arrives nothing
// is counted.
//
// RecordLoad is the per-request hot path: lock-free, allocation-free, and
// sharded per range so concurrent callers do not contend. On a Prehashed job
// use RecordLoadKey.
func (s *Rangelet) RecordLoad(key []byte, cost float64) {
	s.RecordLoadKey(rangerconn.Hash(s.conn.Prehashed, key), cost)
}

// RecordLoadString is RecordLoad for a string key, without copying it.
func (s *Rangelet) RecordLoadString(key string, cost float64) {
	s.RecordLoadKey(rangerconn.HashString(s.conn.Prehashed, key), cost)
}

// RecordLoadKey is RecordLoad for a ready-made range key.
func (s *Rangelet) RecordLoadKey(key keyspace.Key, cost float64) {
	if !(cost > 0) || math.IsInf(cost, 1) {
		return
	}
	v := s.view.Load()
	if v == nil {
		return
	}
	m := v.mine[v.find(uint64(key))]
	if m.slot < 0 {
		s.misrouted.Add(1)
		return
	}
	v.cells[int(m.slot)*v.shards+int(rand.Uint32()&uint32(v.shards-1))].add(cost)
}

// Misrouted returns how many RecordLoad calls so far named a key this task
// does not serve: requests that reached the wrong task, e.g. through a stale
// routing. A steady rate after assignment changes settle points at a routing
// problem.
func (s *Rangelet) Misrouted() uint64 { return s.misrouted.Load() }

// maxGrace bounds how many replaced views are kept to catch straggling
// RecordLoad calls that read the view just before it was replaced.
const maxGrace = 32

// graceHarvests is how many load reports a replaced view is drained into
// before it is forgotten. A recorder that read the view just before the swap
// lands its cost within a few microseconds, so two is generous; load recorded
// against a view later than that (a goroutine descheduled for more than a
// heartbeat interval, mid-RecordLoad) is dropped, which costs one
// observation, not correctness.
const graceHarvests = 2

// graceView is a replaced view still being drained.
type graceView struct {
	v        *view
	harvests int
}

// install makes a the current view. It runs on the watcher goroutine, before
// the assignment becomes visible anywhere else. Load already recorded
// against the replaced view is folded into the pending report by range, so
// range boundary changes lose nothing.
func (s *Rangelet) install(_, a *keyspace.Assignment) {
	nv := newView(a, s.id, s.incarnation)
	s.loadMu.Lock()
	defer s.loadMu.Unlock()
	prevView := s.view.Load()
	if nv.leased && ownStateChanged(prevView, nv) {
		defer s.kickHeartbeat()
	}
	if prev := prevView; prev != nil {
		if es := prev.take(); len(es) > 0 {
			s.pending = disjoint(append(s.pending, es...))
		}
		// A recorder may have read prev just before the swap and write to it
		// a moment later; look again at the next harvests.
		if len(s.grace) >= maxGrace {
			if es := s.grace[0].v.take(); len(es) > 0 {
				s.pending = disjoint(append(s.pending, es...))
			}
			s.grace = s.grace[1:]
		}
		s.grace = append(s.grace, graceView{v: prev})
	}
	s.view.Store(nv)
	s.publishOwnership()
}

// emptyView is the view of a superseded task: it owns nothing.
func (s *Rangelet) emptyView() (*view, *keyspace.Assignment) {
	cur := s.view.Load()
	if cur == nil {
		return nil, nil
	}
	a := cur.assign.Clone()
	for i := range a.Ranges {
		reps := a.Ranges[i].Replicas[:0]
		for _, r := range a.Ranges[i].Replicas {
			if r.Task != s.id {
				reps = append(reps, r)
			}
		}
		a.Ranges[i].Replicas = reps
	}
	return newView(a, s.id, s.incarnation), a
}

// dropOwnership replaces the view with one that owns nothing, folding the
// load recorded so far into the pending report, and tells OnChange
// subscribers everything was released. It is a no-op before the first
// assignment.
func (s *Rangelet) dropOwnership() {
	nv, _ := s.emptyView()
	if nv == nil {
		return
	}
	s.loadMu.Lock()
	defer s.loadMu.Unlock()
	if prev := s.view.Load(); prev != nil {
		if es := prev.take(); len(es) > 0 {
			s.pending = disjoint(append(s.pending, es...))
		}
	}
	s.view.Store(nv)
	s.publishOwnership()
}

// take drains every counter of v, returning the nonzero per-range loads.
func (v *view) take() []keyspace.RangeLoad {
	var es []keyspace.RangeLoad
	for slot, si := range v.ownedRangeIndexes {
		var sum float64
		var n uint64
		for k := range v.shards {
			l, c := v.cells[slot*v.shards+k].take()
			sum, n = sum+l, n+c
		}
		if sum > 0 {
			es = append(es, keyspace.RangeLoad{Range: v.assign.Range(int(si)), Load: sum, Samples: float64(n)})
		}
	}
	return es
}

// harvest ends the current load window: it drains every counter and returns
// the load per key range, the generation of the current assignment, and the
// window's start. Ranges, not range indexes, so load gathered under a
// replaced assignment remains meaningful. ok is false if there is no
// assignment yet.
func (s *Rangelet) harvest(now time.Time) (gen uint64, loads []keyspace.RangeLoad, start time.Time, ok bool) {
	s.loadMu.Lock()
	defer s.loadMu.Unlock()
	start, s.windowStart = s.windowStart, now
	cur := s.view.Load()
	if cur == nil {
		return 0, nil, start, false
	}
	// The current view reports every range it serves, idle ones as zero, so
	// the server can tell "idle" from "no data".
	es := make([]keyspace.RangeLoad, 0, len(cur.ownedRangeIndexes)+len(s.pending))
	for slot, si := range cur.ownedRangeIndexes {
		var sum float64
		var n uint64
		for k := range cur.shards {
			l, c := cur.cells[slot*cur.shards+k].take()
			sum, n = sum+l, n+c
		}
		es = append(es, keyspace.RangeLoad{Range: cur.assign.Range(int(si)), Load: sum, Samples: float64(n)})
	}
	es = append(es, s.pending...)
	s.pending = nil
	kept := s.grace[:0]
	for _, g := range s.grace {
		es = append(es, g.v.take()...)
		if g.harvests++; g.harvests < graceHarvests {
			kept = append(kept, g)
		}
	}
	clear(s.grace[len(kept):])
	s.grace = kept
	return cur.gen, disjoint(es), start, true
}

// disjoint turns possibly overlapping range loads (from assignments of
// different generations) into sorted, non-overlapping ones with the same
// totals. Where ranges overlap, each one's load and sample count are spread over the pieces it
// is cut into in proportion to their width — the same assumption of
// uniform load within a range the server makes.
func disjoint(es []keyspace.RangeLoad) []keyspace.RangeLoad {
	if len(es) == 0 {
		return nil
	}
	bounds := make([]uint64, 0, 2*len(es))
	for _, e := range es {
		bounds = append(bounds, e.Range.Start, e.Range.End)
	}
	slices.Sort(bounds)
	bounds = slices.Compact(bounds)
	loads := make([]float64, len(bounds)-1)
	samples := make([]float64, len(bounds)-1)
	covered := make([]bool, len(bounds)-1)
	for _, e := range es {
		width := float64(e.Range.Width())
		i := sort.Search(len(bounds), func(i int) bool { return bounds[i] >= e.Range.Start })
		for ; bounds[i] < e.Range.End; i++ {
			frac := float64(bounds[i+1]-bounds[i]) / width
			loads[i] += e.Load * frac
			samples[i] += e.Samples * frac
			covered[i] = true
		}
	}
	out := make([]keyspace.RangeLoad, 0, len(loads))
	for i, l := range loads {
		if covered[i] {
			out = append(out, keyspace.RangeLoad{Range: keyspace.Range{Start: bounds[i], End: bounds[i+1]}, Load: l, Samples: samples[i]})
		}
	}
	return out
}

// loadReport builds the wire report for a window.
func loadReport(gen uint64, loads []keyspace.RangeLoad, start, end time.Time) *sharedv1.LoadReport {
	r := &sharedv1.LoadReport{
		Generation:  gen,
		WindowStart: timestamppb.New(start),
		WindowEnd:   timestamppb.New(end),
		Ranges:      make([]*sharedv1.Range, len(loads)),
	}
	for i, l := range loads {
		r.Ranges[i] = &sharedv1.Range{Start: l.Range.Start, End: l.Range.End, Load: l.Load, Samples: uint64(math.Round(l.Samples))}
	}
	return r
}
