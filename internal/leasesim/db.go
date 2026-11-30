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
	// incSeq counts the row's incarnation replacements (1 at insert).
	incSeq int
	// activeInc is the incarnation the last published assignment listed
	// ACTIVE for this task ("" when none): the one whose grants a
	// replacement must wait out (design fix 17b).
	activeInc string
}

func (r *row) describe(now time.Duration) string {
	return fmt.Sprintf("inc=%s active=%q applied=%d fence=%d hbAge=%.3fs fenceAge=%.3fs predAge=%.3fs draining=%v",
		r.inc, r.activeInc, r.applied, r.fence, (now - r.lastHB).Seconds(), r.fenceHB.age(now).Seconds(), r.predHB.age(now).Seconds(), r.draining)
}

// db is the control plane's database: the tasks rows (one per slot), the
// published generations and the job's lease (the leader epoch).
type db struct {
	rows    []*row
	assigns []*keyspace.Assignment
	epoch   uint64
}

// snapshot is a point-in-time copy of the database (rows, assignment history
// and the job lease's epoch), as a backup would take it.
type snapshot struct {
	at      time.Duration
	rows    []*row
	assigns []*keyspace.Assignment
	epoch   uint64
}

func (d *db) snapshot(at time.Duration) *snapshot {
	sn := &snapshot{at: at, epoch: d.epoch, assigns: append([]*keyspace.Assignment(nil), d.assigns...), rows: make([]*row, len(d.rows))}
	for i, r := range d.rows {
		if r != nil {
			c := *r
			sn.rows[i] = &c
		}
	}
	return sn
}

// restore replaces the rows and the assignment history with a copy of sn. The
// job lease's epoch stays what it is: the restored lease row names a holder
// whose lease has long run out, and the live replicas take it again at once
// (a fresh epoch); modeling the gap would only add a failover.
func (d *db) restore(sn *snapshot) {
	c := (&db{rows: sn.rows, assigns: sn.assigns}).snapshot(sn.at)
	d.rows, d.assigns = c.rows, c.assigns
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
	held      *keyspace.Assignment
}

// hbResp is its response.
type hbResp struct {
	seq        uint64
	job        string
	validFor   time.Duration
	superseded bool
	// noLease: the task reported a generation above the stored history (a
	// restored database), so the response carries no lease.
	noLease bool
	minGen  uint64
	latest  uint64
}

// supersedes mirrors store.supersedes with StaleAfter = task_ttl and a
// StartedAt on every side.
func (s *sim) supersedes(in hbReq, old *row, start time.Duration) bool {
	if start-old.lastHB >= s.job.ttl {
		return true
	}
	return in.startedAt > old.startedAt
}

// serverHeartbeat is a heartbeat request reaching a control-plane replica at
// now: the transaction starts (its now() is this instant) and takes its row
// locks, applying its effects atomically, after a database lag. While the
// database is unreachable (the outage around a restore) it is dropped, and a
// transaction caught by a restore or a job deletion never commits.
func (s *sim) serverHeartbeat(req hbReq) {
	if !s.dbUp() {
		s.stat("hb.dbdown")
		return
	}
	// The handler reads the latest generation (LatestAssignmentMeta) before
	// the heartbeat transaction; a task reporting more than that is
	// regressed and gets no lease.
	start, era, seen := s.now, s.era, s.db.latest()
	s.after(s.lag(), "hb.exec", func() {
		if s.era != era || !s.dbUp() {
			return
		}
		s.execHeartbeat(req, start, seen)
	})
}

// execHeartbeat is store.Heartbeat for a LEASED job, at row-lock time, with
// start as its now(). Every branch mirrors internal/store/tasks.go.
func (s *sim) execHeartbeat(req hbReq, start time.Duration, seen uint64) {
	sl := req.p.sl
	gap := s.job.gap
	r := s.db.rows[sl.idx]
	s.lastServed = s.now
	var (
		resp   = hbResp{seq: req.seq, job: s.job.id, validFor: s.job.lease}
		poke   bool
		insert = r == nil
	)
	switch {
	case insert:
		s.db.rows[sl.idx] = &row{
			inc: req.inc, startedAt: req.startedAt, applied: req.applied,
			lastHB: start, fence: s.db.latest(), incSeq: 1,
		}
		if !s.cfg.Knobs.InsertNotActive {
			s.db.rows[sl.idx].activeInc = req.inc
		}
		poke = true
		s.stat("hb.insert")
	case r.inc != req.inc && !s.supersedes(req, r, start):
		resp.superseded = true
		s.stat("hb.superseded")
	default:
		age := start - r.lastHB
		if !s.cfg.Knobs.LapseAtTxStart {
			age = s.now - r.lastHB
		}
		replaced := r.inc != req.inc
		lapse := age > gap
		if s.cfg.Knobs.SkipLapseFence && !replaced {
			lapse = false
		}
		oldLast, wasAcked := r.lastHB, r.applied >= r.fence
		// A replacement snapshots the replaced incarnation (as predecessor
		// and as fence snapshot) only if it was the task's active one: an
		// incarnation never listed ACTIVE can serve nothing, so its grants
		// need not be waited out. The fence rises either way.
		wasActive := r.activeInc != "" && r.activeInc == r.inc
		if s.cfg.Knobs.PredecessorAlways {
			wasActive = true
		}
		if replaced || lapse {
			r.fence = max(r.fence, s.db.latest())
		}
		switch {
		case replaced && wasActive:
			r.fenceHB = nullTime{oldLast, true}
		case !replaced && lapse:
			r.fenceHB = nullTime{oldLast, true}
			s.stat("hb.lapse")
		}
		if replaced {
			if wasActive {
				r.predHB = nullTime{oldLast, true}
				if s.cfg.Knobs.SkipPredecessor {
					r.predHB = nullTime{}
				}
			} else {
				s.stat("hb.replace.inactive")
			}
			r.inc, r.startedAt = req.inc, req.startedAt
			r.incSeq++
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
		// A task holding a generation above the stored history gets no
		// lease: after a restore the rows have forgotten fences raised
		// since the snapshot. (A recreated job's tasks that have not yet
		// installed its first assignment look the same, harmlessly.)
		if !s.cfg.Knobs.NoHeldIdentity && req.applied > 0 && s.storedAt(req.applied) != req.held {
			resp.noLease = true
			s.stat("hb.nolease.held")
		}
		if req.applied > seen {
			resp.noLease = true
			s.stat("hb.nolease")
			poke = true
		}
	}
	if s.traceOn {
		s.tracef("db.hb %s %s start=%.3f superseded=%v nolease=%v %s", sl.id, req.inc, start.Seconds(), resp.superseded, resp.noLease, s.rowDesc(sl.idx))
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
	if !s.dbUp() {
		return
	}
	start, era, gap := s.now, s.era, s.job.gap
	s.after(s.lag(), "dereg.exec", func() {
		if s.era != era || !s.dbUp() {
			return
		}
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

// gc is store.DeleteStaleTasks: a leader deletes rows silent for ten task
// TTLs, by the database clock, and only while it holds the job lease at its
// epoch (a deposed leader's sweep is refused).
func (s *sim) gc(l *leader) {
	if l.epoch != s.db.epoch || !s.dbUp() {
		return
	}
	for i, r := range s.db.rows {
		if r != nil && s.now-r.lastHB > 10*s.job.ttl {
			s.db.rows[i] = nil
			s.stat("db.gc")
		}
	}
}

// records is what a leader's read of the task rows returns at now, with the
// ages the database computes.
func (s *sim) records() (map[keyspace.TaskID]lease.Record, []*slot, map[keyspace.TaskID]int) {
	recs := make(map[keyspace.TaskID]lease.Record, len(s.slots))
	seqs := map[keyspace.TaskID]int{}
	var eligible []*slot
	for i, r := range s.db.rows {
		if r == nil {
			continue
		}
		sl := s.slots[i]
		seqs[sl.id] = r.incSeq
		recs[sl.id] = lease.Record{
			Incarnation:      r.inc,
			Applied:          r.applied,
			Fence:            r.fence,
			SinceHeartbeat:   s.now - r.lastHB,
			SinceFence:       r.fenceHB.age(s.now),
			SincePredecessor: r.predHB.age(s.now),
		}
		if s.now-r.lastHB < min(s.job.ttl, s.job.gap) && !r.draining {
			eligible = append(eligible, sl)
		}
	}
	return recs, eligible, seqs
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
// the transaction's now(). In order, as in the store: the job lease's epoch,
// the generation, the compare-and-set on the latest generation, the dead
// re-check, the active-incarnation check (every task the new generation lists
// ACTIVE must still run the incarnation it names) and, only if all pass, the
// fencing and the insert.
func (s *sim) execPublish(l *leader, next *keyspace.Assignment, f lease.PlanFencing, start time.Duration, seen map[keyspace.TaskID]int, expect *keyspace.Assignment) publishErr {
	gap := s.job.gap
	if l.epoch != s.db.epoch {
		return pubFenced
	}
	latest := s.db.latest()
	if next.Generation <= latest {
		return pubConflict
	}
	if f.ExpectLatest != 0 && !s.cfg.Knobs.PublishSkipsCAS {
		if latest != f.ExpectLatest || (!s.cfg.Knobs.NumberOnlyCAS && s.db.latestAssignment() != expect) {
			return pubConflict
		}
	}
	if len(f.DroppedDead) > 0 && !s.cfg.Knobs.SkipDeadRecheck {
		for _, id := range f.DroppedDead {
			if r := s.rowOf(id); r != nil && start-r.lastHB <= gap {
				return pubStale
			}
		}
	}
	active := map[keyspace.TaskID]string{}
	for _, ra := range next.Ranges {
		for _, rep := range ra.Replicas {
			if rep.State == keyspace.StateActive {
				active[rep.Task] = next.Tasks[rep.Task].Incarnation
			}
		}
	}
	if !s.cfg.Knobs.SkipActiveCheck {
		for id, inc := range active {
			r := s.rowOf(id)
			if r == nil || r.inc != inc || (!s.cfg.Knobs.ActiveChecksIncarnationOnly && r.incSeq != seen[id]) {
				return pubStale
			}
		}
	}
	for id, inc := range active {
		if r := s.rowOf(id); r != nil {
			r.activeInc = inc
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

// storedAt is the stored assignment of generation gen, nil when none.
func (s *sim) storedAt(gen uint64) *keyspace.Assignment {
	for _, a := range s.db.assigns {
		if a.Generation == gen {
			return a
		}
	}
	return nil
}
