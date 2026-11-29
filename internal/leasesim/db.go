package leasesim

import (
	"fmt"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/lease"
)

// nullTime is a nullable database timestamp.
type nullTime struct {
	v  time.Duration
	ok bool
}

// age is what the store's nullableAge reports for the column at reading
// time `at`: -1 for NULL, else the age clamped at 0 (a timestamp written by
// a transaction that started after the reading one is "just now").
func (n nullTime) age(at time.Duration) time.Duration {
	if !n.ok {
		return -1
	}
	return max(at-n.v, 0)
}

// row is one tasks row (the columns the lease rules use).
type row struct {
	inc       string
	startedAt time.Duration
	applied   uint64
	fence     uint64
	lastHB    time.Duration
	fenceHB   nullTime
	predHB    nullTime
	draining  bool
}

func (r *row) describe(now time.Duration) string {
	return fmt.Sprintf("inc=%s applied=%d fence=%d hbAge=%.3fs fenceAge=%.3fs predAge=%.3fs draining=%v",
		r.inc, r.applied, r.fence, (now - r.lastHB).Seconds(), r.fenceHB.age(now).Seconds(), r.predHB.age(now).Seconds(), r.draining)
}

// db is the control plane's database: the tasks rows (one per slot), the
// published generations and the job's lease (the leader epoch).
type db struct {
	rows    []*row
	assigns []*keyspace.Assignment
	epoch   uint64
}

func (d *db) latest() uint64 {
	if len(d.assigns) == 0 {
		return 0
	}
	return d.assigns[len(d.assigns)-1].Generation
}

func (d *db) latestAssignment() *keyspace.Assignment {
	if len(d.assigns) == 0 {
		return nil
	}
	return d.assigns[len(d.assigns)-1]
}

// hbReq is a heartbeat request on the wire.
type hbReq struct {
	p         *proc
	seq       uint64
	inc       string
	startedAt time.Duration
	applied   uint64
}

// hbResp is its response.
type hbResp struct {
	seq        uint64
	job        string
	superseded bool
	minGen     uint64
	latest     uint64
}

// supersedes mirrors store.supersedes with StaleAfter = task_ttl and a
// StartedAt on every side.
func supersedes(in hbReq, old *row, start time.Duration) bool {
	if start-old.lastHB >= TaskTTL {
		return true
	}
	return in.startedAt > old.startedAt
}

// serverHeartbeat is a heartbeat request reaching a control-plane replica at
// now: the transaction starts (its now() is this instant) and takes its row
// locks, applying its effects atomically, after a database lag.
func (s *sim) serverHeartbeat(req hbReq) {
	start := s.now
	s.after(s.lag(), "hb.exec", func() { s.execHeartbeat(req, start) })
}

// execHeartbeat is store.Heartbeat for a LEASED job, at row-lock time, with
// start as its now(). Every branch mirrors internal/store/tasks.go.
func (s *sim) execHeartbeat(req hbReq, start time.Duration) {
	sl := req.p.sl
	r := s.db.rows[sl.idx]
	var (
		resp   = hbResp{seq: req.seq, job: s.jobID}
		poke   bool
		insert = r == nil
	)
	switch {
	case insert:
		s.db.rows[sl.idx] = &row{
			inc: req.inc, startedAt: req.startedAt, applied: req.applied,
			lastHB: start, fence: s.db.latest(),
		}
		poke = true
		s.stat("hb.insert")
	case r.inc != req.inc && !supersedes(req, r, start):
		resp.superseded = true
		s.stat("hb.superseded")
	default:
		age := start - r.lastHB
		if !s.cfg.Knobs.LapseAtTxStart {
			age = s.now - r.lastHB
		}
		replaced := r.inc != req.inc
		raise := replaced || age > gap
		if s.cfg.Knobs.SkipLapseFence && !replaced {
			raise = false
		}
		oldLast, wasAcked := r.lastHB, r.applied >= r.fence
		if raise {
			r.fence = max(r.fence, s.db.latest())
			r.fenceHB = nullTime{oldLast, true}
			if age > gap && !replaced {
				s.stat("hb.lapse")
			}
		}
		if replaced {
			r.predHB = nullTime{oldLast, true}
			if s.cfg.Knobs.SkipPredecessor {
				r.predHB = nullTime{}
			}
			r.inc, r.startedAt = req.inc, req.startedAt
			s.stat("hb.replace")
			poke = true
		}
		if s.cfg.Knobs.PlainLastHeartbeat {
			r.lastHB = start
		} else {
			r.lastHB = max(r.lastHB, start)
		}
		r.applied = req.applied
		r.draining = false
		if !replaced && !wasAcked && r.applied >= r.fence {
			poke = true
			s.stat("hb.ack")
		}
	}
	if !resp.superseded {
		r = s.db.rows[sl.idx]
		resp.minGen = r.fence
		resp.latest = s.db.latest()
	}
	if s.traceOn {
		s.tracef("db.hb %s %s start=%.3f superseded=%v %s", sl.id, req.inc, start.Seconds(), resp.superseded, s.rowDesc(sl.idx))
	}
	if poke {
		s.pokeLeader()
	}
	s.deliver(sl, legResp, "hb.resp", req.p.guard(func() { req.p.onHeartbeat(resp) }))
}

func (s *sim) rowDesc(i int) string {
	if r := s.db.rows[i]; r != nil {
		return r.describe(s.now)
	}
	return "<no row>"
}

// serverDeregister is store.Deregister: the row goes only when no
// predecessor's grant can still run, else it is marked DRAINING.
func (s *sim) serverDeregister(sl *slot, inc string) {
	start := s.now
	s.after(s.lag(), "dereg.exec", func() {
		r := s.db.rows[sl.idx]
		if r == nil || r.inc != inc {
			return
		}
		if !r.predHB.ok || start-r.predHB.v > gap {
			s.db.rows[sl.idx] = nil
			s.stat("dereg.delete")
		} else {
			r.draining = true
			s.stat("dereg.drain")
		}
		if s.traceOn {
			s.tracef("db.dereg %s %s -> %s", sl.id, inc, s.rowDesc(sl.idx))
		}
		s.pokeLeader()
	})
}

// gc deletes rows silent for GCAfter, as the assigner's garbage collector
// does (store.DeleteStaleTasks).
func (s *sim) gc() {
	for i, r := range s.db.rows {
		if r != nil && s.now-r.lastHB > GCAfter {
			s.db.rows[i] = nil
			s.stat("db.gc")
		}
	}
	s.after(time.Second, "db.gc", s.gc)
}

// records is what a leader's read of the task rows returns at now, with the
// ages the database computes.
func (s *sim) records() (map[keyspace.TaskID]lease.Record, []*slot) {
	recs := make(map[keyspace.TaskID]lease.Record, len(s.slots))
	var eligible []*slot
	for i, r := range s.db.rows {
		if r == nil {
			continue
		}
		sl := s.slots[i]
		recs[sl.id] = lease.Record{
			Incarnation:      r.inc,
			Applied:          r.applied,
			Fence:            r.fence,
			SinceHeartbeat:   s.now - r.lastHB,
			SinceFence:       r.fenceHB.age(s.now),
			SincePredecessor: r.predHB.age(s.now),
		}
		if s.now-r.lastHB < TaskTTL && !r.draining {
			eligible = append(eligible, sl)
		}
	}
	return recs, eligible
}

// publishErr is why a publish transaction refused.
type publishErr int

const (
	pubOK publishErr = iota
	pubFenced
	pubConflict
	pubStale
)

func (e publishErr) String() string {
	return [...]string{"ok", "fenced", "conflict", "stale"}[e]
}

// execPublish is store.PublishLeasedAssignment at row-lock time; start is
// the transaction's now().
func (s *sim) execPublish(l *leader, next *keyspace.Assignment, f lease.PlanFencing, start time.Duration) publishErr {
	if l.epoch != s.db.epoch {
		return pubFenced
	}
	latest := s.db.latest()
	if next.Generation <= latest {
		return pubConflict
	}
	if f.ExpectLatest != 0 && latest != f.ExpectLatest {
		return pubConflict
	}
	if len(f.DroppedDead) > 0 && !s.cfg.Knobs.SkipDeadRecheck {
		for _, id := range f.DroppedDead {
			if r := s.rowOf(id); r != nil && start-r.lastHB <= gap {
				return pubStale
			}
		}
	}
	raise := func(id keyspace.TaskID) {
		if r := s.rowOf(id); r != nil {
			r.fence = max(r.fence, next.Generation)
			r.fenceHB = nullTime{r.lastHB, true}
		}
	}
	switch {
	case f.FenceAll:
		for _, sl := range s.slots {
			raise(sl.id)
		}
	case !s.cfg.Knobs.NoRevokeFence:
		for _, id := range f.Revoke {
			raise(id)
		}
	}
	s.db.assigns = append(s.db.assigns, next)
	return pubOK
}

func (s *sim) rowOf(id keyspace.TaskID) *row {
	for _, sl := range s.slots {
		if sl.id == id {
			return s.db.rows[sl.idx]
		}
	}
	return nil
}
