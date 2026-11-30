package rangelet

import (
	"math"

	"github.com/reliant-labs/ranger/pkg/internal/loadcount"
	"github.com/reliant-labs/ranger/pkg/internal/rangerconn"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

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
	v.counters.Add(int(m.slot), cost)
}

// Misrouted returns how many RecordLoad calls so far named a key this task
// does not serve: requests that reached the wrong task, e.g. through a stale
// routing. A steady rate after assignment changes settle points at a routing
// problem.
func (s *Rangelet) Misrouted() uint64 { return s.misrouted.Load() }

// install makes a the current view. It runs on the watcher goroutine, before
// the assignment becomes visible anywhere else. Load already recorded
// against the replaced view is folded into the pending report by range, so
// range boundary changes lose nothing; the replaced view is also drained at
// the next reports, for recorders that read it just before the swap.
func (s *Rangelet) install(_, a *keyspace.Assignment) {
	nv := newView(a, s.id, s.incarnation)
	// A LEASED assignment that changes this task's own replicas is
	// acknowledged at once (see kickHeartbeat). The kick is sent after the
	// swap, so the heartbeat it triggers reports the new generation.
	kick := nv.leased && ownStateChanged(s.view.Load(), nv)
	s.load.Replace(s.prevView(), true, func() {
		s.view.Store(nv)
		s.publishOwnership()
	})
	if kick {
		s.kickHeartbeat()
	}
}

// prevView is the current view as a loadcount.Drainer, nil when there is
// none (a typed nil pointer in the interface would not compare equal).
func (s *Rangelet) prevView() loadcount.Drainer {
	if v := s.view.Load(); v != nil {
		return v
	}
	return nil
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
	s.load.Replace(s.prevView(), false, func() {
		s.view.Store(nv)
		s.publishOwnership()
	})
}

// Generation implements loadcount.Drainer.
func (v *view) Generation() uint64 { return v.gen }

// Drain implements loadcount.Drainer over the ranges the task serves.
func (v *view) Drain(idle bool) []keyspace.RangeLoad {
	var es []keyspace.RangeLoad
	for slot, si := range v.ownedRangeIndexes {
		sum, n := v.counters.Take(slot)
		if sum > 0 || idle {
			es = append(es, keyspace.RangeLoad{Range: v.assign.Range(int(si)), Load: sum, Samples: float64(n)})
		}
	}
	return es
}
