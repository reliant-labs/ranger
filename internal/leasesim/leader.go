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
	qEnd        time.Duration
	rate        float64
	prev        *keyspace.Assignment
	pausedUntil time.Duration
	dead        bool
	busy        bool
	kickAt      time.Duration
	// churn is the chance, per step, of moving a random replica in the
	// target regardless of load or handoffs in flight: Reconcile is safe for
	// every target sequence, so the simulation feeds it adversarial ones.
	churn float64
}

func (s *sim) startLeader() *leader {
	s.db.epoch++
	l := &leader{s: s, epoch: s.db.epoch, prev: s.db.latestAssignment(), churn: s.churn}
	l.rate = 1 - clockSpread + 2*clockSpread*s.rng.Float64()
	if s.chance(0.3) {
		l.rate = 1 + clockSpread
	}
	l.qEnd = s.now + time.Duration(float64(lease.Quarantine(LeaseDuration))/l.rate)
	if s.cfg.Knobs.NoQuarantine {
		l.qEnd = s.now
	}
	s.ldr = l
	s.stat("ldr.start")
	s.tracef("leader epoch=%d takes over prev=%s qEnd=%.3fs", l.epoch, genOf(l.prev), l.qEnd.Seconds())
	l.kick(0)
	l.tick()
	return l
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

// tick is the periodic step.
func (l *leader) tick() {
	l.s.after(time.Duration(float64(StepInterval)/l.rate), "ldr.tick", l.guard(func() {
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
	if l.busy {
		return
	}
	recs, eligible := s.records()
	target := l.target(recs, eligible)
	if target == nil {
		return
	}
	var maxApplied uint64
	for _, r := range recs {
		maxApplied = max(maxApplied, r.Applied)
	}
	var prevGen uint64
	if l.prev != nil {
		prevGen = l.prev.Generation
	}
	in := lease.PlanInput{
		Prev: l.prev, Target: target, Generation: max(prevGen, maxApplied) + 1,
		Records: recs, Gap: gap, Quarantined: l.quarantined(),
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
	l.busy = true
	s.after(l.publishLag(), "ldr.publish", l.guard(func() { l.publish(out, s.now) }))
}

// plan is lease.Plan, except under the ReleasePending knob, which reconciles
// with a Facts that releases every task holding a PENDING replica.
func (s *sim) plan(in lease.PlanInput, prev *keyspace.Assignment) lease.PlanOutput {
	if !s.cfg.Knobs.ReleasePending {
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
// clock; it takes its locks after a transaction lag).
func (l *leader) publish(out lease.PlanOutput, start time.Duration) {
	s := l.s
	s.after(s.lag(), "ldr.publish.exec", func() {
		l.busy = false
		if l.dead {
			return
		}
		next := out.Next
		err := s.execPublish(l, next, out.Fencing, start)
		if s.traceOn {
			s.tracef("ldr publish epoch=%d %s revoke=%v dead=%v -> %v", l.epoch, showAssignment(next), out.Fencing.Revoke, out.Fencing.DroppedDead, err)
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
			l.prev = s.db.latestAssignment()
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
	t := &keyspace.Assignment{JobID: s.jobID, Tasks: map[keyspace.TaskID]keyspace.Task{}}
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
