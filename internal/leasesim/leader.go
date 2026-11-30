package leasesim

import (
	"fmt"
	"slices"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/lease"
)

// numRanges is how many fixed ranges the balancer cuts the key space into.
const numRanges = 8

func rangeStart(i int) uint64 { return uint64(i) * (keyspace.Size / numRanges) }

// leader is one assigner leader instance: it holds the job's lease at an
// epoch, remembers the assignment it last published, and decides with
// lease.Plan, the pure function production calls. A failover creates a new
// instance with no memory beyond the database. A deposed instance may live on
// (paused, or just slow to notice) until a publish is refused as fenced.
type leader struct {
	s     *sim
	epoch uint64
	// qEnd is when the quarantine ends (virtual time), measured on the
	// leader's own clock whose rate is within lease.Drift of real time.
	qEnd time.Duration
	// tombEnd is when the tombstone read at takeover expires, on the
	// leader's clock (0: none).
	tombEnd time.Duration
	rate    float64
	prev    *keyspace.Assignment
	// highWater is the highest generation the leader published, loaded or saw
	// a task report applied; regressed says the store's history is behind it
	// (a restore), so the next publish starts over (design fix 14).
	highWater   uint64
	regressed   bool
	flaps       lease.Flaps
	ticks       int
	pausedUntil time.Duration
	dead        bool
	busy        bool
	kickAt      time.Duration
	// churn is the chance, per step, of moving a random replica in the
	// target regardless of load or handoffs in flight (when the run does not
	// pin them): Reconcile is safe for every target sequence, so the
	// simulation feeds it adversarial ones.
	churn float64
}

// startLeader is a replica taking the job's lease at a new epoch: no memory
// beyond the database, and quarantined for one lease of this job by its own
// clock, and until the tombstone of a job deleted under the same name has
// expired (the remainder read now from the database clock, stretched by the
// drift bound, as lease.Quarantine stretches the lease).
func (s *sim) startLeader() *leader {
	s.epochSeq++
	s.db.epoch = s.epochSeq
	l := &leader{s: s, epoch: s.epochSeq, churn: s.churn}
	l.loadPrev()
	l.rate = 1 - clockSpread + 2*clockSpread*s.rng.Float64()
	if s.chance(0.3) {
		l.rate = 1 + clockSpread
	}
	q := lease.Quarantine(s.job.lease)
	if s.tombOK && !s.cfg.Knobs.NoTombstone && s.tombExpires > max(s.now, s.downUntil) {
		q = max(q, time.Duration(float64(s.tombExpires-max(s.now, s.downUntil))*(1+lease.Drift))+1)
	}
	// A replica takes the job lease through the database, so its quarantine
	// cannot start before the database is reachable.
	from := max(s.now, s.downUntil)
	l.qEnd = from + time.Duration(float64(q)/l.rate)
	if s.tombOK && !s.cfg.Knobs.NoTombstone && s.tombExpires > from {
		l.tombEnd = l.qEnd - time.Duration(float64(lease.Quarantine(s.job.lease))/l.rate)
		l.tombEnd = from + time.Duration(float64(time.Duration(float64(s.tombExpires-from)*(1+lease.Drift))+1)/l.rate)
	}
	if s.cfg.Knobs.NoQuarantine {
		l.qEnd = s.now
	}
	s.ldr = l
	s.stat("ldr.start")
	s.tracef("leader epoch=%d takes over prev=%s regressed=%v qEnd=%.3fs", l.epoch, genOf(l.prev), l.regressed, l.qEnd.Seconds())
	l.kick(0)
	l.tick()
	return l
}

// loadPrev is the assigner's loadPrevious: the latest stored assignment, and
// a floor of every generation stored or applied by a task; a held assignment
// older than the floor is a regression.
func (l *leader) loadPrev() {
	s := l.s
	l.prev = s.db.latestAssignment()
	floor := uint64(0)
	for _, r := range s.db.rows {
		if r != nil {
			floor = max(floor, r.applied)
		}
	}
	if l.prev != nil {
		floor = max(floor, l.prev.Generation)
	}
	l.highWater = max(l.highWater, floor)
	l.regressed = l.prev != nil && l.highWater > l.prev.Generation
}

// regressedFrom reports whether the store's history has fallen behind
// held, an assignment the leader holds: the stored latest generation is
// below it, or (the sound rule) is not above it yet is not the assignment
// held.
func (s *sim) regressedFrom(held *keyspace.Assignment) bool {
	latest := s.db.latest()
	if latest < held.Generation {
		return true
	}
	return !s.cfg.Knobs.NumberOnlyCAS && latest == held.Generation && s.db.latestAssignment() != held
}

func genOf(a *keyspace.Assignment) string {
	if a == nil {
		return "none"
	}
	return fmt.Sprintf("%s#%d", a.JobID, a.Generation)
}

func (l *leader) guard(fn func()) func() {
	return func() {
		if l.dead {
			return
		}
		if l.s.now < l.pausedUntil {
			l.s.at(l.pausedUntil, "ldr.resume", l.guard(fn))
			return
		}
		fn()
	}
}

func (l *leader) quarantined() bool { return l.s.now < l.qEnd }

// tick is the periodic step, which also sweeps long-dead task rows.
func (l *leader) tick() {
	l.s.after(time.Duration(float64(StepInterval)/l.rate), "ldr.tick", l.guard(func() {
		l.ticks++
		if l.ticks%2 == 0 {
			l.s.gc(l)
		}
		l.step()
		l.tick()
	}))
}

// kick schedules a step in d unless one is already due sooner.
func (l *leader) kick(d time.Duration) {
	s := l.s
	if l.kickAt > s.now && l.kickAt <= s.now+d {
		return
	}
	l.kickAt = s.now + d
	s.after(d, "ldr.step", l.guard(l.step))
}

// pokeLeader is the assigner's handoff trigger: a heartbeat changed
// membership or acknowledged a fence.
func (s *sim) pokeLeader() {
	if l := s.ldr; l != nil && !l.dead {
		l.kick(10 * time.Millisecond)
	}
}

// publishLag is the time between the leader reading the task rows and its
// publish transaction starting: usually negligible, sometimes a stall (GC, a
// busy database) of up to a second, which is what exposes a dropped task
// that comes back in between.
func (l *leader) publishLag() time.Duration {
	s := l.s
	if s.chance(0.1) {
		return s.between(100*time.Millisecond, 1500*time.Millisecond)
	}
	return s.between(0, 20*time.Millisecond)
}

func (l *leader) step() {
	s := l.s
	if l.busy || !s.dbUp() {
		return
	}
	// checkRegress: the store's latest generation fell below what this
	// leader holds (a restore under a live leader).
	if l.prev != nil && s.regressedFrom(l.prev) {
		l.highWater = max(l.highWater, l.prev.Generation)
		l.regressed = true
	}
	recs, eligible, seqs := s.records()
	// observeApplied: a task applied a generation above everything this
	// leader knows of, or above its own assignment.
	var maxApplied uint64
	for _, r := range recs {
		maxApplied = max(maxApplied, r.Applied)
	}
	if maxApplied > l.highWater {
		if l.prev != nil && maxApplied > l.prev.Generation {
			l.regressed = true
		}
		l.highWater = maxApplied
	}
	// Flapping tasks (design fix 17c) are not eligible for the target.
	present := map[keyspace.TaskID]bool{}
	for id, r := range recs {
		present[id] = true
		l.flaps.Observe(s.now, id, r.Incarnation, s.job.gap)
	}
	if s.cfg.Knobs.ForgetFlapsOnDelete {
		l.flaps.Forget(present)
	} else {
		// A graceful close deletes the row; the history stays until it ages
		// out (design fix 26).
		l.flaps.Prune(s.now, present, s.job.gap)
	}
	eligible = slices.DeleteFunc(eligible, func(sl *slot) bool {
		if l.flaps.Flapping(s.now, sl.id, s.job.gap) {
			s.stat("ldr.flapping")
			return true
		}
		return false
	})
	target := l.target(recs, eligible)
	if target == nil {
		return
	}
	prevGen := uint64(0)
	if l.prev != nil {
		prevGen = l.prev.Generation
	}
	in := lease.PlanInput{
		Prev: l.prev, Target: target, Generation: max(prevGen, l.highWater) + 1,
		Records: recs, Gap: s.job.gap, Quarantined: l.quarantined(), Regressed: l.regressed,
	}
	out := s.plan(in, l.prev)
	if out.RecheckIn > 0 {
		l.kick(out.RecheckIn)
	}
	if in.Quarantined {
		l.kick(l.qEnd - s.now + time.Millisecond)
	}
	if !out.Publish {
		return
	}
	if err := out.Next.Validate(); err != nil {
		s.failf("model", "reconcile produced an invalid assignment: %v\nprev=%s\nnext=%s", err, showAssignment(l.prev), showAssignment(out.Next))
		return
	}
	if in.Regressed {
		s.stat("ldr.regressed")
	}
	l.busy = true
	s.after(l.publishLag(), "ldr.publish", l.guard(func() { l.publish(out, s.now, in.Regressed, seqs, l.prev) }))
}

// plan is lease.Plan, except under two switches: ReleasePending reconciles
// with a Facts that releases every task holding a PENDING replica, and
// RestoreKeepsPrev answers a regression the old way, reconciling against the
// restored assignment (instead of from nothing) and republishing it with
// every fence raised.
func (s *sim) plan(in lease.PlanInput, prev *keyspace.Assignment) lease.PlanOutput {
	k := s.cfg.Knobs
	if k.RestoreKeepsPrev && in.Regressed {
		in.Regressed = false
		out := lease.Plan(in)
		out.Publish, out.Fencing.FenceAll, out.Fencing.ExpectLatest = true, true, 0
		return out
	}
	if !k.ReleasePending {
		return lease.Plan(in)
	}
	facts := releasePendingFacts{Facts: lease.Facts{Records: in.Records, Gap: in.Gap, Quarantined: in.Quarantined}, pending: map[keyspace.TaskID]bool{}}
	if prev != nil {
		for _, r := range prev.Ranges {
			for _, rep := range r.Replicas {
				if rep.State == keyspace.StatePending {
					facts.pending[rep.Task] = true
				}
			}
		}
	}
	res := keyspace.Reconcile(in.Prev, in.Target, in.Generation, facts)
	out := lease.PlanOutput{ReconcileResult: res}
	out.Publish = in.Prev == nil || !keyspace.Equivalent(in.Prev, res.Next)
	out.Fencing = lease.PlanFencing{Revoke: res.Revoked, DroppedDead: res.DroppedDead}
	if in.Prev != nil {
		out.Fencing.ExpectLatest = in.Prev.Generation
	}
	return out
}

// releasePendingFacts is the broken Facts of the ReleasePending knob.
type releasePendingFacts struct {
	lease.Facts
	pending map[keyspace.TaskID]bool
}

func (f releasePendingFacts) Released(id keyspace.TaskID) bool {
	return f.pending[id] || f.Facts.Released(id)
}

// publish runs the publishing transaction (started at start by the database's
// clock; it takes its locks after a transaction lag). regressed says the
// publish is the start-over after a detected regression: once it commits the
// leader restarts its quarantine, because it has just republished everything
// from facts it could not trust. A transaction caught by a restore (era) or
// by an outage never commits.
func (l *leader) publish(out lease.PlanOutput, start time.Duration, regressed bool, seqs map[keyspace.TaskID]int, expect *keyspace.Assignment) {
	s := l.s
	era := s.era
	s.after(s.lag(), "ldr.publish.exec", func() {
		l.busy = false
		if l.dead || s.era != era || !s.dbUp() {
			return
		}
		next := out.Next
		err := s.execPublish(l, next, out.Fencing, start, seqs, expect)
		if s.traceOn {
			s.tracef("ldr publish epoch=%d %s revoke=%v dead=%v regressed=%v -> %v", l.epoch, showAssignment(next), out.Fencing.Revoke, out.Fencing.DroppedDead, regressed, err)
		}
		switch err {
		case pubOK:
			s.stat("pub.ok")
			if len(out.Fencing.Revoke) > 0 {
				s.stat("pub.revoke")
			}
			if len(out.Fencing.DroppedDead) > 0 {
				s.stat("pub.droppedDead")
			}
			if out.Promoted > 0 {
				s.stat("pub.promote")
			}
			if out.ReleasedBy != "" {
				s.stat("released." + out.ReleasedBy)
			}
			l.prev = next
			l.highWater = max(l.highWater, next.Generation)
			if regressed {
				s.stat("pub.regressed")
				l.regressed = false
				if !s.cfg.Knobs.RestoreKeepsPrev {
					// The quarantine restarts; the tombstone's remainder
					// (read at takeover) still applies on top of it.
					l.qEnd = max(s.now+time.Duration(float64(lease.Quarantine(s.job.lease))/l.rate), l.tombEnd)
				}
			}
			s.onPublish(next)
			if out.InFlight {
				l.kick(50 * time.Millisecond)
			} else {
				l.kick(StepInterval)
			}
		case pubFenced:
			s.stat("pub.fenced")
			l.dead = true
		case pubConflict:
			s.stat("pub.conflict")
			held := l.prev
			l.loadPrev()
			if held != nil && s.regressedFrom(held) {
				l.highWater = max(l.highWater, held.Generation)
				l.regressed = true
			}
			l.kick(50 * time.Millisecond)
		case pubStale:
			s.stat("pub.stale")
			l.kick(50 * time.Millisecond)
		}
	})
}

// target is the balancer: the assignment the leader wants, every replica
// active, over the eligible tasks. It starts from keyspace.Target(prev) (no
// revoking replicas, pending ones as owners), repairs ranges whose owners are
// no longer eligible, fills ranges below max_replicas, and sometimes moves
// ranges: a joiner with nothing takes one, and (per the leader's churn) a
// random replica is replaced even in the middle of a handoff, which can want
// a revoking task back or reverse a move. Task entries carry the current
// incarnations, so a restart shows up as a replacement. nil: nothing to do.
func (l *leader) target(recs map[keyspace.TaskID]lease.Record, eligible []*slot) *keyspace.Assignment {
	s := l.s
	prevT := keyspace.Target(l.prev)
	if prevT == nil && len(eligible) == 0 {
		return nil
	}
	elig := map[keyspace.TaskID]bool{}
	var ids []keyspace.TaskID
	for _, sl := range eligible {
		elig[sl.id] = true
		ids = append(ids, sl.id)
	}
	owners := make([][]keyspace.TaskID, numRanges)
	for i := range owners {
		if prevT == nil {
			continue
		}
		for _, r := range prevT.Lookup(keyspace.Key(rangeStart(i))) {
			owners[i] = append(owners[i], r.Task)
		}
	}
	load := func() map[keyspace.TaskID]int {
		m := map[keyspace.TaskID]int{}
		for _, o := range owners {
			for _, id := range o {
				m[id]++
			}
		}
		return m
	}
	leastLoaded := func(exclude []keyspace.TaskID) (keyspace.TaskID, bool) {
		ld := load()
		var best keyspace.TaskID
		found := false
		for _, id := range ids {
			if slices.Contains(exclude, id) {
				continue
			}
			if !found || ld[id] < ld[best] {
				best, found = id, true
			}
		}
		return best, found
	}
	if len(ids) > 0 {
		want := min(s.maxRep, len(ids))
		for i := range owners {
			kept := owners[i][:0:0]
			for _, id := range owners[i] {
				if elig[id] {
					kept = append(kept, id)
				}
			}
			if len(kept) == 0 && len(owners[i]) > 0 {
				kept = nil
			}
			owners[i] = kept
			for len(owners[i]) < want {
				id, ok := leastLoaded(owners[i])
				if !ok {
					break
				}
				owners[i] = append(owners[i], id)
			}
			if len(owners[i]) > s.maxRep {
				owners[i] = owners[i][:s.maxRep]
			}
		}
		if !s.healed {
			l.perturb(owners, ids, load())
		}
	}
	t := &keyspace.Assignment{JobID: s.job.id, Tasks: map[keyspace.TaskID]keyspace.Task{}}
	for i, o := range owners {
		ra := keyspace.RangeAssignment{Start: rangeStart(i)}
		for _, id := range o {
			ra.Replicas = append(ra.Replicas, keyspace.Replica{Task: id})
			inc := ""
			if r, ok := recs[id]; ok {
				inc = r.Incarnation
			} else if l.prev != nil {
				inc = l.prev.Tasks[id].Incarnation
			}
			t.Tasks[id] = keyspace.Task{ID: id, Incarnation: inc}
		}
		t.Ranges = append(t.Ranges, ra)
	}
	if s.pin && len(eligible) > 0 {
		// Production's balancer result goes through PinInFlight, so moves
		// never pile up on a range with a handoff in flight.
		current := map[keyspace.TaskID]keyspace.Task{}
		for _, sl := range eligible {
			current[sl.id] = keyspace.Task{ID: sl.id, Incarnation: recs[sl.id].Incarnation}
		}
		t = keyspace.PinInFlight(l.prev, t, current)
	}
	return t
}

// perturb is the fault-time part of the balancer: while no handoff is in
// flight an idle joiner may take a random range, and (per the leader's
// churn) a random replica is replaced, even mid-handoff. owners is modified
// in place; ld is the current replica count per task.
func (l *leader) perturb(owners [][]keyspace.TaskID, ids []keyspace.TaskID, ld map[keyspace.TaskID]int) {
	s := l.s
	if !keyspace.InFlight(l.prev) {
		for _, id := range ids {
			if ld[id] == 0 && s.chance(0.5) {
				i := s.rng.IntN(numRanges)
				owners[i] = append(owners[i][:0:0], id)
				owners[i] = fillTo(owners[i], min(s.maxRep, len(ids)), ids, s.rng.IntN)
				break
			}
		}
	}
	if !s.chance(l.churn) {
		return
	}
	i := s.rng.IntN(numRanges)
	id := ids[s.rng.IntN(len(ids))]
	if slices.Contains(owners[i], id) {
		return
	}
	if len(owners[i]) >= s.maxRep {
		j := s.rng.IntN(len(owners[i]))
		owners[i] = append(owners[i][:j:j], owners[i][j+1:]...)
	}
	owners[i] = append(owners[i], id)
}

func fillTo(owners []keyspace.TaskID, want int, ids []keyspace.TaskID, pick func(int) int) []keyspace.TaskID {
	for len(owners) < want {
		id := ids[pick(len(ids))]
		if !slices.Contains(owners, id) {
			owners = append(owners, id)
		}
	}
	return owners
}
