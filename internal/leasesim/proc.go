package leasesim

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/lease"
)

// slot is a task ID: a place in the cluster where processes run one after
// another (or, for a zombie, side by side). Network faults attach to the slot,
// not the process, as they do to a host.
type slot struct {
	idx    int
	id     keyspace.TaskID
	cur    *proc
	win    [numLegs]window
	starts int
}

// proc is one Rangelet process under a slot's task ID.
//
// It models the SDK rules (pkg/rangelet/lease.go): it holds the newest
// assignment it was sent and never installs an older generation of the same
// job; it owns a key iff lease.Serves says so, at its own monotonic clock; its
// heartbeats are serialized with a timeout, a response arriving after the
// timeout is ignored, and a grant is anchored at the clock reading taken just
// before the heartbeat was sent; it heartbeats at once after installing an
// assignment that changed its own replicas; closing drops the grant before
// the deregister is sent.
type proc struct {
	s    *sim
	sl   *slot
	inc  string
	born time.Duration // virtual time of the start; the heartbeat's StartedAt

	// The monotonic clock is mono(T) = off + rate*T for virtual time T. Its
	// offset is arbitrary and its rate strictly within lease.Drift.
	off  time.Duration
	rate float64

	alive       bool
	superseded  bool
	pausedUntil time.Duration

	installed *keyspace.Assignment
	// left are the job ids this process has moved on from; it never adopts
	// one again (design fix 21).
	left  map[string]bool
	grant *lease.Grant
	dist  *dist

	hbBusy      bool
	hbSeq       uint64
	hbSent      time.Duration // monotonic reading taken just before sending
	kickPending bool
}

func (p *proc) mono(t time.Duration) time.Duration { return p.off + time.Duration(float64(t)*p.rate) }

// owns is Rangelet.Owns at virtual time t. A crashed or closed process owns
// nothing; a paused one still does, by its clock.
func (p *proc) owns(t time.Duration, k keyspace.Key) bool {
	if !p.alive {
		return false
	}
	inc := p.inc
	if p.s.cfg.Knobs.RangeletIgnoresIncarnation && p.installed != nil {
		inc = p.installed.Tasks[p.sl.id].Incarnation
	}
	return lease.Serves(p.installed, p.sl.id, inc, p.grant, p.mono(t), k)
}

// guard wraps a process-side event: it is dropped once the process is gone and
// postponed until a pause ends.
func (p *proc) guard(fn func()) func() {
	return func() {
		if !p.alive {
			return
		}
		if p.s.now < p.pausedUntil {
			p.s.at(p.pausedUntil, "resume", p.guard(fn))
			return
		}
		fn()
	}
}

func (p *proc) describe(now time.Duration) string {
	gen, id := uint64(0), ""
	if p.installed != nil {
		gen, id = p.installed.Generation, p.installed.JobID
	}
	g := "no grant"
	if p.grant != nil {
		g = fmt.Sprintf("grant{job=%s min=%d left=%.3fs}", p.grant.JobID, p.grant.MinGeneration, (p.grant.Expiry - p.mono(now)).Seconds())
	}
	return fmt.Sprintf("%s/%s rate=%.4f installed=%s#%d %s paused=%v superseded=%v", p.sl.id, p.inc, p.rate, id, gen, g, p.pausedUntil > now, p.superseded)
}

func (s *sim) startProc(sl *slot) *proc {
	sl.starts++
	p := &proc{s: s, sl: sl, inc: fmt.Sprintf("%s.%d", sl.id, sl.starts), alive: true, left: map[string]bool{}}
	// Later incarnations carry later start times, as processes started later
	// do; the nanosecond tie-break covers two starts in one virtual instant.
	p.born = s.now + time.Duration(sl.starts)
	p.off, p.rate = s.clock()
	sl.cur = p
	s.stat("proc.start")
	if s.traceOn {
		s.tracef("start %s", p.describe(s.now))
	}
	s.procs = slices.DeleteFunc(s.procs, func(q *proc) bool { return !q.alive })
	s.procs = append(s.procs, p)
	s.connect(p, s.dists[s.rng.IntN(len(s.dists))])
	s.after(s.between(0, 50*time.Millisecond), "hb.first", p.guard(p.tick))
	s.after(s.between(time.Second, 5*time.Second), "watch.reconnect", p.guard(p.reconnect))
	return p
}

func (p *proc) crash() {
	if !p.alive {
		return
	}
	p.alive = false
	p.s.disconnect(p)
	p.s.stat("proc.crash")
	p.s.tracef("crash %s/%s", p.sl.id, p.inc)
}

// close is a graceful shutdown: the lease is dropped (Owns turns false)
// before the Deregister is sent.
func (p *proc) close() {
	if !p.alive {
		return
	}
	p.grant = nil
	p.alive = false
	p.s.disconnect(p)
	p.s.stat("proc.close")
	p.s.tracef("close %s/%s", p.sl.id, p.inc)
	inc := p.inc
	p.s.deliver(p.sl, legReq, "dereg.req", func() { p.s.serverDeregister(p.sl, inc) })
}

// tick is the periodic heartbeat: every interval, +-10%, on the process's own
// clock.
func (p *proc) tick() {
	if p.superseded {
		return
	}
	next := time.Duration(float64(HeartbeatInterval) * (0.9 + 0.2*p.s.rng.Float64()) / p.rate)
	p.s.after(next, "hb.tick", p.guard(p.tick))
	p.sendHeartbeat()
}

func (p *proc) sendHeartbeat() {
	s := p.s
	if p.hbBusy || p.superseded || !p.alive {
		return
	}
	p.hbBusy, p.kickPending = true, false
	p.hbSeq++
	seq := p.hbSeq
	p.hbSent = p.mono(s.now)
	var applied uint64
	if p.installed != nil {
		applied = p.installed.Generation
	}
	req := hbReq{p: p, seq: seq, inc: p.inc, startedAt: p.born, applied: applied, held: p.installed}
	s.stat("hb.sent")
	s.deliver(p.sl, legReq, "hb.req", func() { s.serverHeartbeat(req) })
	s.after(time.Duration(float64(HeartbeatTimeout)/p.rate), "hb.timeout", p.guard(func() {
		if p.hbBusy && p.hbSeq == seq {
			s.stat("hb.timeout")
			p.hbDone()
		}
	}))
}

// hbDone ends the heartbeat in flight and sends the one a kick asked for.
func (p *proc) hbDone() {
	p.hbBusy = false
	if p.kickPending {
		p.sendHeartbeat()
	}
}

func (p *proc) onHeartbeat(r hbResp) {
	s := p.s
	if !p.hbBusy || r.seq != p.hbSeq {
		s.stat("hb.resp.late")
		return
	}
	if p.mono(s.now)-p.hbSent > HeartbeatTimeout {
		s.stat("hb.resp.late")
		p.hbDone()
		return
	}
	switch {
	case r.noLease:
		// A successful reply without a lease: the job is not granting one
		// (design fix 14), so the held grant goes.
		p.grant = nil
		s.stat("hb.nolease.dropped")
	case r.superseded:
		p.superseded = true
		p.grant = nil
		s.stat("proc.superseded")
		s.tracef("%s/%s superseded", p.sl.id, p.inc)
	default:
		sentAt := p.hbSent
		if s.cfg.Knobs.GrantAtReceipt {
			sentAt = p.mono(s.now)
		}
		minGen := r.minGen
		if s.cfg.Knobs.IgnoreMinGeneration {
			minGen = 0
		}
		g := lease.NewGrant(sentAt, r.validFor, minGen, r.job)
		p.grant = &g
		s.dirty = true
		s.stat("hb.granted")
	}
	p.hbDone()
}

// install is a watch delivery. A process installs an assignment of another
// job over its own, and one of the same job only when newer.
func (p *proc) install(a *keyspace.Assignment) {
	s := p.s
	if p.superseded {
		return
	}
	// Never re-adopt a job id it has left, nor adopt an older job than the
	// one it holds (ids sort in creation order); a newer generation of the
	// held job, or a newer job, replaces it.
	if old := p.installed; old != nil {
		switch {
		case p.left[a.JobID], a.JobID < old.JobID:
			s.stat("install.ignored")
			return
		case a.JobID == old.JobID && a.Generation <= old.Generation:
			s.stat("install.ignored")
			return
		case a.JobID > old.JobID:
			p.left[old.JobID] = true
			s.stat("install.newjob")
		}
	}
	changed := ownView(p.installed, p.sl.id) != ownView(a, p.sl.id)
	p.installed = a
	s.dirty = true
	s.stat("install")
	if s.traceOn {
		s.tracef("install %s/%s %s changed=%v", p.sl.id, p.inc, showAssignment(a), changed)
	}
	if changed {
		p.kickPending = true
		p.sendHeartbeat()
	}
}

// ownView summarizes what an assignment says about one task: the states of its
// replicas, by range start.
func ownView(a *keyspace.Assignment, id keyspace.TaskID) string {
	if a == nil {
		return ""
	}
	var b strings.Builder
	for _, r := range a.Ranges {
		for _, rep := range r.Replicas {
			if rep.Task == id {
				fmt.Fprintf(&b, "%d:%d;", r.Start, rep.State)
			}
		}
	}
	return b.String()
}

// dist is one distributor replica: it learns each generation after its own
// lag, never moves backwards within a job, and sends what it knows to the
// processes attached to it, on every change and on a resync tick, and to a
// process when it attaches (which may be an older generation than the process
// holds, or a stale one on the first connect).
type dist struct {
	latest      *keyspace.Assignment
	watchers    []*proc
	baseLag     time.Duration
	lagMax      time.Duration
	frozenUntil time.Duration
}

func (s *sim) startDist(d *dist) {
	s.after(s.between(0, time.Second), "dist.resync", d.resync(s))
}

func (d *dist) resync(s *sim) func() {
	return func() {
		// A replica polls the database now and then, so one that restarted
		// against a stale snapshot catches up (unless it is frozen).
		if a := s.db.latestAssignment(); a != nil && s.dbUp() && s.now >= d.frozenUntil && (s.healed || s.chance(0.3)) {
			// A replica follows the database: a generation at or above the
			// stored latest that is not the stored assignment is a history
			// that no longer exists (a restore), which it drops.
			if d.latest != nil && d.latest != a && d.latest.JobID == a.JobID && d.latest.Generation >= a.Generation {
				d.latest = nil
				s.stat("dist.dropped")
			}
			d.learn(s, a)
		}
		for _, p := range d.watchers {
			d.push(s, p, d.latest)
		}
		s.after(time.Second, "dist.resync", d.resync(s))
	}
}

func (d *dist) push(s *sim, p *proc, a *keyspace.Assignment) {
	if a == nil {
		return
	}
	s.deliver(p.sl, legWatch, "watch", p.guard(func() { p.install(a) }))
}

// learn is the distributor noticing generation a.
func (d *dist) learn(s *sim, a *keyspace.Assignment) {
	if l := d.latest; l != nil && (a.JobID < l.JobID || a.JobID == l.JobID && a.Generation <= l.Generation) {
		return
	}
	d.latest = a
	s.stat("dist.learn")
	for _, p := range d.watchers {
		d.push(s, p, a)
	}
}

// onPublish hands a new generation to every distributor, each after its own
// lag, so they hold different generations for a while.
func (s *sim) onPublish(a *keyspace.Assignment) {
	for _, d := range s.dists {
		lag := s.between(d.baseLag, max(d.lagMax, d.baseLag))
		at := max(s.now+lag, d.frozenUntil)
		s.at(at, "dist.learn", func() { d.learn(s, a) })
	}
}

func (s *sim) connect(p *proc, d *dist) {
	s.disconnect(p)
	p.dist = d
	d.watchers = append(d.watchers, p)
	d.push(s, p, d.latest)
}

func (s *sim) disconnect(p *proc) {
	d := p.dist
	if d == nil {
		return
	}
	for i, w := range d.watchers {
		if w == p {
			d.watchers = append(d.watchers[:i], d.watchers[i+1:]...)
			break
		}
	}
	p.dist = nil
}

// reconnect moves the process's watch to another distributor now and then.
func (p *proc) reconnect() {
	s := p.s
	s.after(s.between(time.Second, 5*time.Second), "watch.reconnect", p.guard(p.reconnect))
	if s.chance(0.4) {
		s.stat("watch.reconnect")
		s.connect(p, s.dists[s.rng.IntN(len(s.dists))])
	}
}
