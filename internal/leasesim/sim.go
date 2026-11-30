package leasesim

import (
	"container/heap"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/lease"
)

// The timing of a job. The numbers are smaller than the production defaults
// (ttl 15s, heartbeat 5s, lease 10s) so a run covers many leases in a short
// virtual time, but obey the same validation: lease >= 2*HeartbeatInterval
// and lease + lease.Slack <= task_ttl. Tasks heartbeat at a fixed interval;
// the lease and task_ttl are per job, so a recreated job may be shorter or
// longer than the one it replaces.
const (
	HeartbeatInterval = time.Second
	// HeartbeatTimeout is how long a task waits for a heartbeat's response
	// (on its own monotonic clock) before it gives up and may send another.
	HeartbeatTimeout = 800 * time.Millisecond
	// StepInterval is the leader's periodic step (its poll).
	StepInterval = 500 * time.Millisecond

	// maxPause and maxPartition bound the fault windows.
	maxPause     = 4 * time.Second
	maxPartition = 6 * time.Second
	// clockSpread is how far a clock's rate strays from real time: strictly
	// within lease.Drift.
	clockSpread = 0.009
	numDists    = 3
)

// leaseChoices are the lease durations a job may be created with.
var leaseChoices = []time.Duration{2 * time.Second, 3 * time.Second, 4 * time.Second}

// maxGap is the largest lease gap any job of a run can have.
var maxGap = lease.Gap(leaseChoices[len(leaseChoices)-1])

// jobInfo is one incarnation of the job (a delete and re-create under the same
// name makes a new one with a new id, and possibly another lease).
type jobInfo struct {
	seq int
	// id sorts in creation order, like the ULIDs of production job ids.
	id         string
	lease, ttl time.Duration
	gap        time.Duration
}

func newJobInfo(seq int, leaseDur, ttlExtra time.Duration) *jobInfo {
	return &jobInfo{seq: seq, id: fmt.Sprintf("job-%04d", seq), lease: leaseDur, ttl: leaseDur + lease.Slack + ttlExtra, gap: lease.Gap(leaseDur)}
}

// LivenessBound is how long after the faults stop every key must be owned
// again by some live process, and stay owned for livenessHold, for a run
// whose longest lease gap is g.
//
// The chain it covers, worst case: the faults stop while a leader that just
// took over (or just detected a restore, or inherited a deleted job's
// tombstone) is quarantined (about one gap, plus the tombstone's remainder,
// which is at most another) after waking from a pause (pauses are clipped to
// the end of the faults); a handoff then waits for the old owner's fence to
// expire (a gap) or for a dead or replaced owner's predecessor grant to
// expire (another gap); the leader notices within a couple of steps (0.5s
// each), publishes, and the new owner installs it (distributor lag, 0.1s
// once healed) and heartbeats for its grant (a heartbeat interval or two).
// That is five or six gaps; 8 leaves room for two chained handoffs. A task
// crash-looping past the heal adds only the time to be recognized as flapping
// (three restarts), one gap for its revocations to expire and a handoff.
func LivenessBound(g time.Duration) time.Duration { return 8 * g }

const livenessHold = 3 * time.Second

// Knobs break one rule of the protocol each. They exist so the tests can
// prove the simulation has teeth: with a knob on, some seed must violate the
// invariant. All are false in production and in every real run.
type Knobs struct {
	// SkipDeadRecheck: the publish transaction does not re-check the tasks it
	// drops as dead under their row locks.
	SkipDeadRecheck bool
	// SkipLapseFence: a heartbeat arriving more than gap after the previous
	// one does not raise the task's fence (only insert and replacement do).
	SkipLapseFence bool
	// PlainLastHeartbeat: last_heartbeat_at = now() instead of
	// GREATEST(last_heartbeat_at, now()).
	PlainLastHeartbeat bool
	// ReleasePending: the leader's facts call a PENDING replica's task
	// released, so a task that was revoking and is wanted back can be dropped
	// unreleased.
	ReleasePending bool
	// GrantAtReceipt: a task anchors its lease at the response's arrival
	// instead of at the time it sent the heartbeat.
	GrantAtReceipt bool
	// NoRevokeFence: the publish transaction does not raise the fence of a
	// newly revoking task.
	NoRevokeFence bool
	// NoQuarantine: a new leader trusts the database's facts at once.
	NoQuarantine bool
	// IgnoreMinGeneration: a task ignores the grant's min_generation.
	IgnoreMinGeneration bool
	// LapseAtTxStart: the heartbeat judges whether the task's grants lapsed
	// by the database clock at its transaction's START (now()), as
	// internal/store.Heartbeat did when this simulation first found the bug
	// (seed 1191). The publish's dead re-check judges death at ITS start, so
	// a heartbeat that starts earlier but locks later can call a task alive
	// that the publish just dropped as dead: no fence, and the task serves
	// the assignment it was dropped from. The sound rule, and the default
	// here, judges the lapse at the moment the row lock is held.
	LapseAtTxStart bool
	// SkipPredecessor: a replaced incarnation's last heartbeat is not
	// recorded, so the replacement counts as cleared at once.
	SkipPredecessor bool

	// NoHeldIdentity: the heartbeat does not name the assignment the task
	// holds by identity (job, generation and a digest of its content), so
	// "applied <= stored latest" is all the control plane checks before
	// granting a lease. After a restore the same generation number can name
	// different content (a regression publish reuses a number a task already
	// holds), and the task is re-granted a lease covering its old
	// assignment. Found by this simulation (Focus "restore", seed 15163).
	// The sound rule, and the default here: no lease unless the held
	// assignment is the stored one at that generation.
	NoHeldIdentity bool
	// ForgetFlapsOnDelete reproduces production's lease.Flaps usage: the
	// leader forgets a task's restart history when its row is gone, which a
	// graceful close (Deregister) causes. A crash loop of processes that
	// close gracefully then never accumulates enough changes to be flapping,
	// and keeps being re-promoted. The sound rule, and the default here, keeps
	// the history until it ages out. (Found by seed 1008460.)
	ForgetFlapsOnDelete bool
	// InsertNotActive: a heartbeat that inserts a task row leaves
	// active_incarnation NULL (production after fix 17b). A zombie whose row
	// was deleted (its replacement closed gracefully) then re-registers
	// under an incarnation a published assignment still lists ACTIVE, gets a
	// grant covering that assignment, and its own replacement, finding no
	// "active" incarnation to wait out, is promoted while it still serves.
	// Found by this simulation (seed 1011218). The sound rule, and the
	// default here: an insert records its incarnation as possibly active.
	InsertNotActive bool
	// ActiveChecksIncarnationOnly: the publish's active check compares only
	// the incarnation string the assignment names with the row's, as
	// production does (fix 17b). The sound rule, and the default here, also
	// compares the row's incarnation SEQUENCE (how many replacements the row
	// has had): a task can flip incarnation A -> B -> A inside the leader's
	// publish window (a stale newcomer B is superseded by the returning
	// zombie A, which the newer B then replaces again), so the string
	// matches though A's returning grant, issued after the leader judged A
	// cleared, covers the assignment B is being promoted over. Found by this
	// simulation (seed 7124, focus leader-pause).
	ActiveChecksIncarnationOnly bool
	// NumberOnlyCAS: the leader's staleness checks compare generation
	// NUMBERS only: the publish's compare-and-set against the latest
	// generation, and the regression check "stored latest < held". After a
	// restore the same number can name different content, so a leader whose
	// prev is a pre-restore assignment passes both, reconciles against a
	// history that no longer exists and publishes the next number. The sound
	// rule, and the default here, compares the publish identity (the stored
	// assignment at the generation must be the very one the leader holds); a
	// mismatch is a conflict and, when the stored latest is not above the
	// held generation, a regression. Found by seed 60312, focus restore.
	NumberOnlyCAS bool
	// NoTombstone: the leader of a job recreated under a deleted job's name
	// ignores the tombstone and quarantines only for its own lease.
	NoTombstone bool
	// RestoreKeepsPrev: on a detected history regression the leader
	// reconciles against the restored assignment (republishing it with every
	// fence raised, as before the review) instead of starting over from
	// nothing, and does not restart its quarantine at the publish.
	RestoreKeepsPrev bool
	// RestoreWithoutOutage: a database restore happens with no outage, i.e.
	// the documented operator requirement is not met. EXPECTED to violate
	// safety: it shows the requirement is needed.
	RestoreWithoutOutage bool
	// PredecessorAlways: a replacement always snapshots the replaced
	// incarnation's last heartbeat as predecessor and fence snapshot (the
	// rule before active_incarnation). EXPECTED to break liveness for a task
	// that crash-loops: its revocations never expire.
	PredecessorAlways bool
	// RangeletIgnoresIncarnation: a Rangelet serves from a replica listed
	// under any incarnation of its task ID.
	RangeletIgnoresIncarnation bool
	// PublishSkipsCAS: a publish does not check that the latest generation is
	// the one the leader reconciled against.
	PublishSkipsCAS bool
	// SkipActiveCheck: a publish does not verify that each task it lists
	// ACTIVE still runs the incarnation the assignment names.
	SkipActiveCheck bool
}

// AllKnobs names every knob, for the tests.
func AllKnobs() map[string]Knobs {
	return map[string]Knobs{
		"LapseAtTxStart":      {LapseAtTxStart: true},
		"SkipDeadRecheck":     {SkipDeadRecheck: true},
		"SkipLapseFence":      {SkipLapseFence: true},
		"PlainLastHeartbeat":  {PlainLastHeartbeat: true},
		"ReleasePending":      {ReleasePending: true},
		"GrantAtReceipt":      {GrantAtReceipt: true},
		"NoRevokeFence":       {NoRevokeFence: true},
		"NoQuarantine":        {NoQuarantine: true},
		"IgnoreMinGeneration": {IgnoreMinGeneration: true},
		"SkipPredecessor":     {SkipPredecessor: true},

		"NoHeldIdentity":              {NoHeldIdentity: true},
		"ForgetFlapsOnDelete":         {ForgetFlapsOnDelete: true},
		"InsertNotActive":             {InsertNotActive: true},
		"ActiveChecksIncarnationOnly": {ActiveChecksIncarnationOnly: true},
		"NumberOnlyCAS":               {NumberOnlyCAS: true},
		"NoTombstone":                 {NoTombstone: true},
		"RestoreKeepsPrev":            {RestoreKeepsPrev: true},
		"RestoreWithoutOutage":        {RestoreWithoutOutage: true},
		"PredecessorAlways":           {PredecessorAlways: true},
		"RangeletIgnoresIncarnation":  {RangeletIgnoresIncarnation: true},
		"PublishSkipsCAS":             {PublishSkipsCAS: true},
		"SkipActiveCheck":             {SkipActiveCheck: true},
	}
}

// Config is one run. Every field but Seed may be left zero; the seed then
// picks the rest, so Run(Config{Seed: n}) is what the safety test runs and
// what a failing seed reproduces.
type Config struct {
	Seed  uint64
	Knobs Knobs
	// MaxReplicas is the job's max_replicas (0: 1 for ~70% of seeds, else 2).
	MaxReplicas int
	// Tasks is the number of task slots (0: 3 to 5).
	Tasks int
	// FaultPhase is how long faults are injected (0: 20s).
	FaultPhase time.Duration
	// TxnLag bounds the delay between a database transaction's start (its
	// now()) and its taking its row locks. 0: drawn from [0, 40ms]; negative:
	// none (every transaction is atomic at its now()).
	TxnLag time.Duration
	// Calm injects no faults at all (a healthy cluster must converge).
	Calm bool
	// Focus names a fault ("restore", "recreate-job", "crashloop", ...) whose
	// weight is multiplied by ten, so a search for a switch that only a rare
	// fault can break needs fewer seeds. The default runs have no focus.
	Focus string
	// TraceLines keeps the last n trace lines in Result.Trace.
	TraceLines int
}

// Result is what one run found.
type Result struct {
	Seed uint64
	// Err is nil, or a *Failure naming the first thing that went wrong.
	Err error
	// Stats counts what the run exercised (the tests assert the interesting
	// paths are hit).
	Stats  Stats
	Events int
	// EndedAt is the virtual time the run stopped.
	EndedAt time.Duration
	Trace   []string
}

// Stats counts events by name.
type Stats map[string]int

// merge folds o into s.
func (s Stats) merge(o Stats) {
	for k, v := range o {
		s[k] += v
	}
}

// Failure is a safety violation, a liveness failure or a model error (the
// control plane published something invalid).
type Failure struct {
	Seed uint64
	// Kind is "safety", "liveness" or "model".
	Kind string
	Time time.Duration
	Msg  string
}

func (f *Failure) Error() string {
	return fmt.Sprintf("%s failure, seed=%d at t=%.3fs: %s", f.Kind, f.Seed, f.Time.Seconds(), f.Msg)
}

type event struct {
	at   time.Duration
	seq  uint64
	name string
	fn   func()
}

type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() any {
	old := *q
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	*q = old[:n-1]
	return e
}

type sim struct {
	cfg    Config
	rng    *rand.Rand
	now    time.Duration
	q      eventQueue
	seq    uint64
	events int
	fail   *Failure
	stats  Stats

	maxRep int
	txnLag time.Duration
	job    *jobInfo
	// maxJobGap is the longest gap of any job of this run so far.
	maxJobGap time.Duration
	bound     time.Duration
	// tombExpires is the expiry (database clock) of the tombstone the last
	// deleted job left under the job's name; tombOK says there is one.
	tombExpires time.Duration
	tombOK      bool
	// downUntil: the control plane's database is unreachable before then (an
	// outage around a restore). lastServed is the last time it answered a
	// heartbeat; era counts restores, so work scheduled before one is dropped.
	downUntil, lastServed time.Duration
	era                   int
	snaps                 []*snapshot
	oldAssigns            []*keyspace.Assignment
	epochSeq              uint64
	loopSlot              *slot
	// pin: the leader post-processes its target with keyspace.PinInFlight (as
	// production does); otherwise it feeds Reconcile adversarial targets.
	pin bool

	slots []*slot
	procs []*proc
	db    db
	dists []*dist
	ldr   *leader
	net   netParams

	healAt, endAt time.Duration
	healed        bool
	liveSince     time.Duration
	finished      bool
	stormUntil    time.Duration
	churn         float64
	// dirty is set by anything that can make a process own a key it did not
	// (a grant, an installed assignment); the run loop then checks safety.
	dirty bool

	traceOn  bool
	traceMax int
	trace    []string
}

// Run executes one simulation. It is deterministic: the same Config always
// yields the same Result, including the trace.
func Run(cfg Config) Result {
	s := &sim{
		cfg:       cfg,
		rng:       rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15)),
		stats:     Stats{},
		liveSince: -1,
		traceOn:   cfg.TraceLines > 0,
		traceMax:  cfg.TraceLines,
	}
	s.setup()
	for s.fail == nil && !s.finished && len(s.q) > 0 {
		e := heap.Pop(&s.q).(*event)
		if e.at > s.endAt {
			s.now = s.endAt
			break
		}
		s.now = e.at
		s.events++
		if s.traceOn {
			s.tracef("· %s", e.name)
		}
		e.fn()
		if s.dirty {
			s.dirty = false
			s.checkSafety()
		}
	}
	res := Result{Seed: cfg.Seed, Stats: s.stats, Events: s.events, EndedAt: s.now}
	if s.fail != nil {
		res.Err = s.fail
	} else if !s.finished {
		s.failf("liveness", "the run ended at t=%v without proving liveness", s.now)
		res.Err = s.fail
	}
	if s.traceOn {
		res.Trace = s.trace
		if len(res.Trace) > s.traceMax {
			res.Trace = res.Trace[len(res.Trace)-s.traceMax:]
		}
	}
	return res
}

func (s *sim) at(t time.Duration, name string, fn func()) {
	if t < s.now {
		t = s.now
	}
	s.seq++
	heap.Push(&s.q, &event{at: t, seq: s.seq, name: name, fn: fn})
}

func (s *sim) after(d time.Duration, name string, fn func()) { s.at(s.now+d, name, fn) }

func (s *sim) tracef(format string, args ...any) {
	if !s.traceOn {
		return
	}
	s.trace = append(s.trace, fmt.Sprintf("%9.3fs ", s.now.Seconds())+fmt.Sprintf(format, args...))
	if len(s.trace) > 4*s.traceMax {
		s.trace = append(s.trace[:0], s.trace[len(s.trace)-s.traceMax:]...)
	}
}

func (s *sim) failf(kind, format string, args ...any) {
	if s.fail != nil {
		return
	}
	s.fail = &Failure{Seed: s.cfg.Seed, Kind: kind, Time: s.now, Msg: fmt.Sprintf(format, args...)}
	s.tracef("!! %s: %s", kind, s.fail.Msg)
}

func (s *sim) stat(name string) { s.stats[name]++ }

func (s *sim) chance(p float64) bool { return s.rng.Float64() < p }

// between returns a duration uniform in [lo, hi].
func (s *sim) between(lo, hi time.Duration) time.Duration {
	if hi <= lo {
		return lo
	}
	return lo + time.Duration(s.rng.Int64N(int64(hi-lo)+1))
}

// newJob starts the job over, as a delete and re-create under the same name
// does: a new job id (and lease), empty task rows and no history. Processes
// keep what they hold. Deleting a job leaves a tombstone: at the deletion's
// database time t, with every task row locked (so every grant of the old job
// was issued before and none can be after), it expires at
// t + gap_old*(1+drift). Distributor replicas that have not noticed the
// deletion keep serving the old job's assignment for a while.
func (s *sim) newJob(leaseDur, ttlExtra time.Duration) {
	seq := 1
	if s.job != nil {
		seq = s.job.seq + 1
		exp := s.now + time.Duration(float64(s.job.gap)*(1+lease.Drift))
		if s.tombOK {
			exp = max(exp, s.tombExpires)
		}
		s.tombExpires, s.tombOK = exp, true
	}
	if n := len(s.db.assigns); n > 0 {
		s.oldAssigns = append(s.oldAssigns, s.db.assigns[max(0, n-4):]...)
	}
	s.job = newJobInfo(seq, leaseDur, ttlExtra)
	s.maxJobGap = max(s.maxJobGap, s.job.gap)
	s.db = db{rows: make([]*row, len(s.slots)), epoch: s.db.epoch}
	s.snaps = nil
	s.era++
	for _, d := range s.dists {
		if s.job.seq == 1 || s.chance(0.5) {
			d.latest = nil
		}
	}
}

func (s *sim) dbUp() bool { return s.now >= s.downUntil }

// takeSnapshot is the backup: now and then the database is copied, and the
// last few copies are kept for a restore to pick from.
func (s *sim) takeSnapshot() {
	if s.dbUp() {
		s.snaps = append(s.snaps, s.db.snapshot(s.now))
		if len(s.snaps) > 4 {
			s.snaps = s.snaps[1:]
		}
	}
	s.after(s.between(time.Second, 3*time.Second), "db.snapshot", s.takeSnapshot)
}

// drawLease picks a job's lease and how much room task_ttl leaves above
// lease + slack. The first job of a run is mostly the shortest lease.
func (s *sim) drawLease(first bool) (time.Duration, time.Duration) {
	l := leaseChoices[0]
	if !first || s.chance(0.4) {
		l = leaseChoices[s.rng.IntN(len(leaseChoices))]
	}
	return l, []time.Duration{0, 500 * time.Millisecond}[s.rng.IntN(2)]
}

func (s *sim) lag() time.Duration {
	if s.txnLag <= 0 {
		return 0
	}
	// Usually a few ms; now and then a transaction stalls on a lock or a
	// busy disk for up to a second and a half, long enough for a later
	// transaction of the same task to commit first.
	if s.chance(0.03) {
		return s.between(0, 1500*time.Millisecond)
	}
	return time.Duration(s.rng.Int64N(int64(s.txnLag) + 1))
}

// clock draws a monotonic clock: an arbitrary offset and a rate within
// clockSpread of real time, often at its extremes, where drift hurts most.
func (s *sim) clock() (off time.Duration, rate float64) {
	off = time.Duration(s.rng.Int64N(int64(time.Hour)))
	switch u := s.rng.Float64(); {
	case u < 0.25:
		rate = 1 - clockSpread
	case u < 0.5:
		rate = 1 + clockSpread
	default:
		rate = 1 - clockSpread + 2*clockSpread*s.rng.Float64()
	}
	return off, rate
}

func (s *sim) setup() {
	cfg := s.cfg
	s.maxRep = cfg.MaxReplicas
	if s.maxRep == 0 {
		s.maxRep = 1
		if s.chance(0.3) {
			s.maxRep = 2
		}
	}
	n := cfg.Tasks
	if n == 0 {
		n = 3 + s.rng.IntN(3)
	}
	s.txnLag = cfg.TxnLag
	if s.txnLag == 0 {
		s.txnLag = s.between(0, 40*time.Millisecond)
	}
	faultPhase := cfg.FaultPhase
	if faultPhase == 0 {
		faultPhase = 20 * time.Second
	}
	if cfg.Calm {
		faultPhase = 0
	}
	s.healAt = faultPhase
	s.endAt = s.healAt + LivenessBound(maxGap) + 2*livenessHold
	s.pin = s.chance(0.6)
	s.net = s.faultyNet()

	for i := range n {
		s.slots = append(s.slots, &slot{idx: i, id: keyspace.TaskID(fmt.Sprintf("t%d", i))})
	}
	s.newJob(s.drawLease(true))
	for d := range numDists {
		// Distributor 0 is prompt; the others lag by their own amounts.
		s.dists = append(s.dists, &dist{lagMax: s.between(0, time.Duration(d)*700*time.Millisecond) + 30*time.Millisecond, baseLag: s.between(time.Millisecond, 30*time.Millisecond)})
	}

	s.churn = []float64{0, 0.3, 1}[s.rng.IntN(3)]
	for _, d := range s.dists {
		s.startDist(d)
	}
	s.startLeader()
	for _, sl := range s.slots {
		s.at(s.between(0, time.Second), "boot", func() {
			if sl.cur == nil {
				s.startProc(sl)
			}
		})
	}
	s.after(s.between(time.Second, 3*time.Second), "db.snapshot", s.takeSnapshot)
	if !cfg.Calm {
		s.scheduleFaults(faultPhase)
	}
	s.at(s.healAt, "heal", s.heal)
}

// heal stops every fault: windows end, the network turns healthy, every dead
// slot is restarted, and the leader stops moving ranges for load. From here
// LivenessBound applies.
func (s *sim) heal() {
	s.healed = true
	s.bound = LivenessBound(s.maxJobGap)
	s.endAt = s.healAt + s.bound + 2*livenessHold
	s.net, s.stormUntil = healthyNet(), 0
	for _, sl := range s.slots {
		sl.win = [numLegs]window{}
		if sl != s.loopSlot && sl.cur != nil && !sl.cur.alive {
			s.startProc(sl)
		}
	}
	for _, d := range s.dists {
		d.lagMax = min(d.lagMax, 100*time.Millisecond)
	}
	s.tracef("HEAL")
	s.at(s.now, "live.tick", s.livenessTick)
}

func (s *sim) livenessTick() {
	if s.fail != nil || s.finished {
		return
	}
	switch {
	case s.allOwned():
		if s.liveSince < 0 {
			s.liveSince = s.now
		}
		if s.now-s.liveSince >= livenessHold {
			s.finished = true
			return
		}
	default:
		s.liveSince = -1
		if s.now > s.healAt+s.bound {
			s.failf("liveness", "%s", s.livenessReport())
			return
		}
	}
	s.after(250*time.Millisecond, "live.tick", s.livenessTick)
}

// allOwned reports whether every range of the latest published assignment is
// owned by some live process.
func (s *sim) allOwned() bool {
	a := s.db.latestAssignment()
	if a == nil {
		return false
	}
	for i := range a.Ranges {
		k := keyspace.Key(a.Ranges[i].Start)
		owned := false
		for _, p := range s.procs {
			if p.alive && p.owns(s.now, k) {
				owned = true
				break
			}
		}
		if !owned {
			return false
		}
	}
	return true
}

func (s *sim) livenessReport() string {
	var b strings.Builder
	fmt.Fprintf(&b, "not every key is owned by a live process %v after the faults stopped (bound %v)\n", s.now-s.healAt, s.bound)
	a := s.db.latestAssignment()
	if a == nil {
		b.WriteString("  no assignment published\n")
		return b.String()
	}
	fmt.Fprintf(&b, "  latest %s job=%s (current job %s)\n", showAssignment(a), a.JobID, s.job.id)
	ids := make([]keyspace.TaskID, 0, len(a.Tasks))
	for id := range a.Tasks {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		fmt.Fprintf(&b, "    task %s names %s\n", id, a.Tasks[id].Incarnation)
	}
	for _, p := range s.procs {
		if p.alive {
			fmt.Fprintf(&b, "  %s\n", p.describe(s.now))
		}
	}
	for i, r := range s.db.rows {
		if r != nil {
			fmt.Fprintf(&b, "  row t%d: %s\n", i, r.describe(s.now))
		}
	}
	return b.String()
}

func showAssignment(a *keyspace.Assignment) string {
	var b strings.Builder
	fmt.Fprintf(&b, "gen=%d [", a.Generation)
	for i, r := range a.Ranges {
		if i > 0 {
			b.WriteString(" | ")
		}
		fmt.Fprintf(&b, "%d:", r.Start>>(keyspace.Bits-8))
		for j, rep := range r.Replicas {
			if j > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "%s/%.1s", rep.Task, rep.State)
		}
	}
	b.WriteString("]")
	return b.String()
}
