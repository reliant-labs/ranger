package leasesim

import (
	"container/heap"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/lease"
)

// The job's timing. They are smaller than the production defaults (ttl 15s,
// heartbeat 5s, lease 10s) so a run covers many leases in a short virtual
// time, but obey the same validation: LeaseDuration >= 2*HeartbeatInterval
// and LeaseDuration + lease.Slack <= TaskTTL.
const (
	LeaseDuration     = 2 * time.Second
	TaskTTL           = 3 * time.Second
	HeartbeatInterval = time.Second
	// HeartbeatTimeout is how long a task waits for a heartbeat's response
	// (on its own monotonic clock) before it gives up and may send another.
	HeartbeatTimeout = 800 * time.Millisecond
	// StepInterval is the leader's periodic step.
	StepInterval = 500 * time.Millisecond
	// GCAfter is how long a task row may be silent before it is deleted.
	GCAfter = 10 * TaskTTL

	// maxPause and maxPartition bound the fault windows.
	maxPause     = 4 * time.Second
	maxPartition = 6 * time.Second
	// clockSpread is how far a clock's rate strays from real time: strictly
	// within lease.Drift.
	clockSpread = 0.009
	numDists    = 3
)

var gap = lease.Gap(LeaseDuration)

// LivenessBound is how long after the faults stop every key must be owned
// again by some live process, and stay owned for livenessHold.
//
// The chain it covers, worst case: the faults stop while a leader that just
// took over is quarantined (lease.Quarantine, 2.5s) after waking from a pause
// (up to maxPause, 4s, though pauses are clipped to the end of the faults);
// a handoff then waits for the old owner's fence to expire (gap, 2.5s) or for
// a dead or replaced owner's predecessor grant to expire (another gap); the
// leader notices within a couple of steps (0.5s each), publishes, and the new
// owner installs it (distributor lag, 0.1s once healed) and heartbeats for
// its grant (a heartbeat interval or two). That sums to ~14s; 8 gaps (20s)
// leaves room for two chained handoffs.
func LivenessBound() time.Duration { return 8 * gap }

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
	jobID  string
	jobSeq int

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
// does: a new job id, empty task rows and no history. Processes keep what
// they hold.
func (s *sim) newJob() {
	s.jobSeq++
	s.jobID = fmt.Sprintf("job-%d", s.jobSeq)
	s.db = db{rows: make([]*row, len(s.slots)), epoch: s.db.epoch}
	for _, d := range s.dists {
		d.latest = nil
	}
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
	s.endAt = s.healAt + LivenessBound() + 2*livenessHold
	s.net = s.faultyNet()

	for i := range n {
		s.slots = append(s.slots, &slot{idx: i, id: keyspace.TaskID(fmt.Sprintf("t%d", i))})
	}
	s.newJob()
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
	s.at(time.Second, "db.gc", s.gc)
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
	s.net, s.stormUntil = healthyNet(), 0
	for _, sl := range s.slots {
		sl.win = [numLegs]window{}
		if sl.cur != nil && !sl.cur.alive {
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
		if s.now > s.healAt+LivenessBound() {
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
	fmt.Fprintf(&b, "not every key is owned by a live process %v after the faults stopped (bound %v)\n", s.now-s.healAt, LivenessBound())
	a := s.db.latestAssignment()
	if a == nil {
		b.WriteString("  no assignment published\n")
		return b.String()
	}
	fmt.Fprintf(&b, "  latest %s\n", showAssignment(a))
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
