// Package rangelet is the server-side half of Ranger (the paper's Rangelet).
// A job's server process embeds a Rangelet to join the job, learn which keys
// it owns, and tell Ranger how much load those keys carry:
//
//	sl, err := rangelet.New(rangelet.Config{
//		Config: rangerclient.Config{
//			Target: "https://ranger.example.com",
//			APIKey: key,
//			Job:    rangerclient.Job{Namespace: "prod", Name: "kvcache"},
//		},
//		TaskID:  os.Getenv("POD_NAME"),
//		Address: os.Getenv("POD_IP") + ":9000",
//	})
//	if err != nil { ... }
//	sl.OnChange(func(acquired, released []keyspace.Range) { ... })
//	if err := sl.Start(ctx); err != nil { ... }
//	defer sl.Close(shutdownCtx)
//	// <-sl.Done() fires if a newer process took over this TaskID; then
//	// sl.Err() is ErrSuperseded and the process should exit.
//
//	// per request:
//	if !sl.Owns(key) { /* misrouted: bounce or forward */ }
//	h := sl.Handle(key)
//	result := compute(key)
//	if !h.Continuous() { /* ownership was lost meanwhile: do not externalize */ }
//	sl.RecordLoad(key, 1)
//
// Ignoring the ownership API is valid — an application may simply serve
// whatever reaches it and let Ranger improve its cache hit rate. Heartbeats
// and load reports are then all the Rangelet does.
//
// The lifecycle is New (validate, no network), Start (register, heartbeat and
// watch in the background), Close (deregister); the Router has the same shape.
//
// A Rangelet fails static: if Ranger is unreachable it keeps answering
// ownership queries from the last assignment received, indefinitely, and keeps
// retrying in the background. The exception is a job created with
// CONSISTENCY_MODE_LEASED, where at most max_replicas tasks may serve a key at
// any instant: there a task serves only while it holds a lease its heartbeats
// renew, and stops serving when the lease runs out (see lease.go and
// docs/design/leased-consistency.md). It is safe for concurrent use.
package rangelet

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	mrand "math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	tasksv1 "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/internal/loadcount"
	"github.com/reliant-labs/ranger/pkg/internal/rangerconn"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/lease"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// ErrSuperseded is what Err returns once Ranger has told this Rangelet that a
// newer process registered under the same TaskID. The older process must stop
// serving: it no longer owns anything, and exiting is the right response.
var ErrSuperseded = errors.New("rangelet: superseded by a newer incarnation of this task")

// DefaultHeartbeatInterval is used until the server states one.
const DefaultHeartbeatInterval = 5 * time.Second

// minHeartbeatTimeout floors the per-call heartbeat deadline, so a
// pathologically short announced interval cannot make every call time out.
const minHeartbeatTimeout = 200 * time.Millisecond

// Config configures a Rangelet. The embedded rangerclient.Config supplies the
// connection settings; set Prehashed there if the job uses PREHASHED keys.
type Config struct {
	rangerclient.Config

	// TaskID names this task within the job and must be stable across
	// restarts of the same logical task, e.g. a pod name. Required.
	TaskID string
	// Address is where clients reach this task (host:port). Required.
	Address string
	// Capacity is this task's size relative to its peers; 0 means 1.
	Capacity float64
	// Zone is the task's failure domain, e.g. "us-east-1a".
	Zone string
	// Labels are free-form task metadata sent with every heartbeat.
	Labels map[string]string
}

// Rangelet represents one running task of a job. Create it with New, then
// Start it.
type Rangelet struct {
	conn        *rangerconn.Conn
	watcher     *rangerclient.Watcher
	pushSub     func(*keyspace.Assignment)
	subscribe   func(func(old, new *keyspace.Assignment)) func()
	id          keyspace.TaskID
	incarnation string
	startedAt   time.Time
	cfg         Config

	view       atomic.Pointer[view]
	misrouted  atomic.Uint64
	draining   atomic.Bool
	stopped    atomic.Bool  // set by Close; no heartbeat may be sent after it
	superseded atomic.Bool  // a newer incarnation took over; serve nothing
	hbTimeout  atomic.Int64 // per-call heartbeat deadline, nanoseconds

	// LEASED jobs (lease.go). monoBase anchors mono(); grant is the held
	// lease (nil: none); leaseEpoch counts lease gaps (a Handle is
	// continuous only within one); grantMu serializes setGrant with Close
	// and guards expiry, the timer that announces an unrenewed lease
	// running out. ownMu serializes ownership pushes and guards ownChanged,
	// closed at each one (WaitOwns). kick asks for an immediate heartbeat.
	monoBase      time.Time
	grant         atomic.Pointer[lease.Grant]
	leaseEpoch    atomic.Uint64
	leaseFailures atomic.Uint64
	grantMu       sync.Mutex
	expiry        *time.Timer
	ownMu         sync.Mutex
	ownChanged    chan struct{}
	kick          chan struct{}

	done     chan struct{}
	doneOnce sync.Once
	subsDone chan struct{} // closes the OnChange callbacks

	load *loadcount.Tracker // load windows: replaced views, stragglers, an unsent window

	lifecycle  sync.Mutex // guards the fields below
	started    bool
	closed     bool
	closeErr   error
	cancel     context.CancelFunc
	loopDone   chan struct{}
	registered chan struct{} // closed on the first successful heartbeat
	regOnce    sync.Once
	hbSem      chan struct{} // capacity 1: serializes heartbeats (loop, Flush, Drain, Close)
}

// New validates cfg and returns a Rangelet. It does not touch the network;
// call Start. The Rangelet's start time, which orders it against other
// processes using the same TaskID, is taken here.
func New(cfg Config) (*Rangelet, error) {
	switch {
	case cfg.TaskID == "":
		return nil, errors.New("rangelet: Config.TaskID is required")
	case cfg.Address == "":
		return nil, errors.New("rangelet: Config.Address is required")
	case cfg.Capacity < 0:
		return nil, errors.New("rangelet: Config.Capacity must not be negative")
	}
	w, err := rangerclient.NewWatcher(cfg.Config)
	if err != nil {
		return nil, err
	}
	var inc [16]byte
	if _, err := rand.Read(inc[:]); err != nil {
		return nil, fmt.Errorf("rangelet: generating incarnation: %w", err)
	}
	cfg.Labels = maps.Clone(cfg.Labels)
	backoff := cfg.Backoff
	conn := rangerconn.New(rangerconn.Settings{
		Target:       cfg.Target,
		APIKey:       cfg.APIKey,
		HTTPClient:   cfg.HTTPClient,
		ReadMaxBytes: cfg.ReadMaxBytes,
		Namespace:    cfg.Job.Namespace,
		Name:         cfg.Job.Name,
		Logger:       cfg.Logger,
		Prehashed:    cfg.Prehashed,
		Backoff:      backoff.Delay,
	})
	now := time.Now()
	s := &Rangelet{
		conn:        conn,
		watcher:     w,
		id:          keyspace.TaskID(cfg.TaskID),
		incarnation: hex.EncodeToString(inc[:]),
		startedAt:   now,
		cfg:         cfg,
		registered:  make(chan struct{}),
		load:        loadcount.NewTracker(now),
		hbSem:       make(chan struct{}, 1),
		done:        make(chan struct{}),
		subsDone:    make(chan struct{}),
		monoBase:    now,
		ownChanged:  make(chan struct{}),
		kick:        make(chan struct{}, 1),
	}
	s.pushSub, s.subscribe = rangerconn.NewSubscribers(conn.Logger, s.subsDone)
	s.hbTimeout.Store(int64(DefaultHeartbeatInterval))
	w.OnApply(s.install)
	w.SilenceStopWarning()
	return s, nil
}

// Incarnation returns this process's random identity, sent with every
// heartbeat so Ranger can tell a restarted task from a live one.
func (s *Rangelet) Incarnation() string { return s.incarnation }

// StartedAt returns when this Rangelet was created. It is sent with every
// heartbeat: of two processes using one TaskID, Ranger keeps the later one.
func (s *Rangelet) StartedAt() time.Time { return s.startedAt }

// Done is closed when the Rangelet stops for good: it was superseded (see
// Err), or Close was called. Servers select on it to exit.
func (s *Rangelet) Done() <-chan struct{} { return s.done }

// Err returns ErrSuperseded once Ranger has told this process that a newer
// one registered under the same TaskID, and nil before that (including after
// an ordinary Close). From then on the Rangelet owns nothing (Owns and
// Handle report false, OnChange has reported every range released), sends no
// more heartbeats and does not deregister, so the newer process is not
// disturbed. The application should stop serving and exit.
func (s *Rangelet) Err() error {
	if s.superseded.Load() {
		return ErrSuperseded
	}
	return nil
}

// supersede stops this Rangelet serving because a newer incarnation of its
// TaskID exists. It happens at most once.
func (s *Rangelet) supersede() {
	if !s.superseded.CompareAndSwap(false, true) {
		return
	}
	s.conn.Logger.Error("this task was superseded by a newer incarnation of the same task ID; it no longer serves any keys and has stopped heartbeating — exit this process",
		"task", s.cfg.TaskID, "incarnation", s.incarnation)
	// Stop following the assignment (waits out an install in flight), then
	// replace the view with one that owns nothing and tell subscribers.
	s.watcher.Close()
	s.setGrant(nil)
	s.dropOwnership()
	s.doneOnce.Do(func() { close(s.done) })
}

// TaskID returns the configured task ID.
func (s *Rangelet) TaskID() string { return s.cfg.TaskID }

// Start registers the task and begins heartbeating and watching the
// assignment in the background. It returns at once and does not require the
// server to be reachable. The loops stop when ctx is done or Close is
// called; cancelling ctx does not deregister the task, so shut down with
// Close. Start may be called once.
func (s *Rangelet) Start(ctx context.Context) error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	switch {
	case s.closed:
		return rangerclient.ErrClosed
	case s.started:
		return errors.New("rangelet: already started")
	}
	if err := s.watcher.Start(ctx); err != nil {
		return err
	}
	s.started = true
	parent := ctx
	ctx, s.cancel = context.WithCancel(parent)
	s.loopDone = make(chan struct{})
	go func() {
		defer close(s.loopDone)
		s.heartbeatLoop(ctx)
		if parent.Err() != nil && !s.stopped.Load() {
			s.conn.Logger.WarnContext(context.WithoutCancel(parent), "background loops stopped because the Start context was cancelled; the assignment will no longer update and heartbeats have stopped, so Ranger will drop this task after its TTL")
			s.stopSubscribers()
		}
	}()
	return nil
}

func (s *Rangelet) stopSubscribers() {
	select {
	case <-s.subsDone:
	default:
		close(s.subsDone)
	}
}

// Ready blocks until the first assignment has been received, ctx is done, or
// the Rangelet is closed first. Until then Owns reports false.
func (s *Rangelet) Ready(ctx context.Context) error { return s.watcher.Ready(ctx) }

// WaitGeneration blocks until the assignment Owns answers from is at least
// generation gen, without polling. It returns nil at once if it already is,
// ctx.Err() if ctx ends first, and rangerclient.ErrClosed if the Rangelet stops
// following the assignment (Close, or a cancelled Start context) before
// reaching gen. When it returns nil, Owns, Handle, RecordLoad and OwnedRanges
// already reflect gen.
func (s *Rangelet) WaitGeneration(ctx context.Context, gen uint64) error {
	return s.watcher.WaitGeneration(ctx, gen)
}

// WaitReleased blocks until this task serves no range in the newest
// assignment, i.e. Ranger has moved everything away after Drain; it is the
// signal that it is safe to Close without dropping traffic. It returns nil at
// once if the task already serves nothing — including before the first
// assignment arrives, so call Ready first if that matters — ctx.Err() if ctx
// ends first, and rangerclient.ErrClosed if the Rangelet stops following the
// assignment while it still serves ranges.
func (s *Rangelet) WaitReleased(ctx context.Context) error {
	return s.watcher.Wait(ctx, func(a *keyspace.Assignment) bool {
		if a == nil {
			return true
		}
		for i := range a.Ranges {
			if a.Ranges[i].HasTask(s.id) {
				return false
			}
		}
		return true
	})
}

// Registered blocks until the first heartbeat has succeeded, i.e. Ranger
// knows about this task, or ctx is done.
func (s *Rangelet) Registered(ctx context.Context) error {
	select {
	case <-s.registered:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Generation returns the generation of the assignment Owns answers from, 0
// before the first.
func (s *Rangelet) Generation() uint64 {
	if v := s.view.Load(); v != nil {
		return v.gen
	}
	return 0
}

// Assignment returns the assignment Owns answers from, or nil before the
// first. It is immutable.
func (s *Rangelet) Assignment() *keyspace.Assignment {
	if v := s.view.Load(); v != nil {
		return v.assign
	}
	return nil
}

// OwnedRanges returns the key ranges this task serves in the newest
// assignment, in order, with adjacent ranges merged.
//
// In a LEASED job only the ranges it serves now count (ACTIVE replicas of its
// own incarnation, under a covering lease), so it is empty while the lease
// is not held.
func (s *Rangelet) OwnedRanges() []keyspace.Range {
	if v := s.view.Load(); v != nil {
		return v.ownedRanges(s.serving)
	}
	return nil
}

// OnChange calls fn whenever the set of keys this task serves changes (the
// paper's onChangedSlices): the ranges it gained and the ranges it lost, each
// sorted and non-overlapping. In a LEASED job a range is acquired only when
// it becomes ACTIVE under a covering lease, and released when it stops being
// ACTIVE or the lease runs out unrenewed (and acquired again on renewal). The first call reports everything the task
// serves in the first assignment as acquired, and happens even if that is
// nothing; later calls are made only when something changed. A range that was
// lost and regained between two generations is reported as released and
// acquired at once, since its state may be stale.
//
// Calls are ordered and never concurrent with each other, run on their own
// goroutine, and never delay the assignment stream or Owns. If fn is slower
// than assignments arrive, changes are combined: each call describes the net
// difference since the previous call. Register before Start to be certain of
// seeing the initial call; a later registration receives the initial call for
// the assignment held at that time. The returned function unsubscribes.
// Registering costs no goroutine until an assignment arrives, so an OnChange
// on a Rangelet that is never started leaks nothing.
//
// If the Rangelet is superseded (see Err) every range it served is reported
// released, once.
func (s *Rangelet) OnChange(fn func(acquired, released []keyspace.Range)) (cancel func()) {
	return s.OnChangeAt(func(_ uint64, acquired, released []keyspace.Range) { fn(acquired, released) })
}

// OnChangeAt is OnChange that also passes the generation of the assignment
// each change was computed against: the generation at which the task gained
// and lost those ranges. Reading Generation inside an OnChange callback is not
// the same thing — a newer assignment may already have been installed by the
// time the callback runs. A change caused by a LEASED task's lease running out
// or being renewed carries the generation of the assignment held at the time.
func (s *Rangelet) OnChangeAt(fn func(generation uint64, acquired, released []keyspace.Range)) (cancel func()) {
	return s.subscribe(func(old, cur *keyspace.Assignment) {
		acquired, released := ownershipDelta(s.id, old, cur)
		if old == nil || len(acquired) > 0 || len(released) > 0 {
			var gen uint64
			if cur != nil {
				gen = cur.Generation
			}
			fn(gen, acquired, released)
		}
	})
}

// ownershipDelta computes the ranges task id gains and loses going from old
// (nil for none) to cur.
func ownershipDelta(id keyspace.TaskID, old, cur *keyspace.Assignment) (acquired, released []keyspace.Range) {
	keyspace.Overlay(old, cur, func(seg keyspace.Segment) {
		var in *keyspace.Replica
		var wasMine, isMine bool
		if seg.A >= 0 {
			for _, r := range old.Ranges[seg.A].Replicas {
				if r.Task == id {
					wasMine = true
					break
				}
			}
		}
		if seg.B >= 0 {
			for i, r := range cur.Ranges[seg.B].Replicas {
				if r.Task == id {
					isMine, in = true, &cur.Ranges[seg.B].Replicas[i]
					break
				}
			}
		}
		switch {
		case isMine && !wasMine:
			acquired = appendRange(acquired, seg.Range)
		case wasMine && !isMine:
			released = appendRange(released, seg.Range)
		case wasMine && isMine && (in.Since > old.Generation || old.JobID != cur.JobID):
			// Lost and regained in between, or the job was recreated:
			// ownership was not continuous.
			acquired = appendRange(acquired, seg.Range)
			released = appendRange(released, seg.Range)
		}
	})
	return acquired, released
}

// Flush sends a heartbeat now, with the load recorded since the previous one,
// instead of waiting for the next scheduled heartbeat. It is for shutdown
// paths and tests; the background loop keeps its own schedule. It is bounded
// by ctx and by the per-call heartbeat deadline, and by ctx while waiting for
// a heartbeat already in flight, so it cannot hang behind a stalled one. It
// returns ErrSuperseded once the Rangelet has been superseded.
//
// A load window shorter than the server accepts (loadcount.MinWindow, 100ms:
// a Flush right after a heartbeat) is not dropped or deferred to a later
// heartbeat: Flush waits out the rest of it, so everything recorded before
// the call is reported when it returns.
func (s *Rangelet) Flush(ctx context.Context) error {
	_, err := s.heartbeatFlush(ctx, true)
	return err
}

// Drain tells Ranger this task is about to shut down, so it moves the task's
// ranges elsewhere while the task keeps serving. It sends the DRAINING state
// at once and on every later heartbeat, and returns the error if the first
// attempt fails (the state is still sent by later heartbeats). Call it, wait
// for OnChange to report the ranges released, then Close.
//
// Unlike Flush, Drain does not wait out a short load window: DRAINING starts
// the handoff of every range the task serves (in a LEASED job, a two-phase
// move per range), so it must not sit out up to loadcount.MinWindow first. A
// window too short to report is kept for the next heartbeat, not lost.
func (s *Rangelet) Drain(ctx context.Context) error {
	s.draining.Store(true)
	_, err := s.heartbeatFlush(ctx, false)
	return err
}

// Close stops the background loops, deregisters this incarnation from the job
// so its ranges are reassigned without waiting for the task TTL, and releases
// resources. Ownership queries keep answering from the last assignment,
// except in a LEASED job: there the lease is dropped first (Owns turns
// false) and only then is the task deregistered, since deregistering tells
// Ranger this process serves nothing.
// Deregistration failure is returned, but the Rangelet is closed regardless;
// Ranger will drop the task when its heartbeats stop. Deregistration is
// bounded (5s) when ctx has no deadline, and skipped for a superseded
// Rangelet, whose newer replacement it would remove. Close is idempotent.
func (s *Rangelet) Close(ctx context.Context) error {
	s.lifecycle.Lock()
	if s.closed {
		s.lifecycle.Unlock()
		return s.closeErr
	}
	s.closed = true
	started, cancel, done := s.started, s.cancel, s.loopDone
	s.lifecycle.Unlock()

	var err error
	s.stopped.Store(true)
	s.setGrant(nil)
	if started {
		cancel()
		<-done
		if !s.superseded.Load() {
			err = s.deregister(ctx)
		}
	}
	s.watcher.Close()
	s.stopSubscribers()
	s.doneOnce.Do(func() { close(s.done) })

	s.lifecycle.Lock()
	s.closeErr = err
	s.lifecycle.Unlock()
	return err
}

// deregisterTimeout bounds Deregister when the caller's context has none.
const deregisterTimeout = 5 * time.Second

// deregister removes this incarnation from the job. It holds the heartbeat
// slot, so a Flush or Drain still in flight finishes first and none can start
// after: nothing re-registers the task behind the Deregister.
func (s *Rangelet) deregister(ctx context.Context) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, deregisterTimeout)
		defer cancel()
	}
	if err := s.acquire(ctx); err != nil {
		return fmt.Errorf("rangelet: deregister: %w", err)
	}
	defer s.release()
	_, err := s.conn.Tasks.Deregister(ctx, &tasksv1.DeregisterRequest{
		Job:         s.conn.Ref,
		TaskId:      s.cfg.TaskID,
		Incarnation: s.incarnation,
	})
	if err != nil {
		return fmt.Errorf("rangelet: deregister: %w", err)
	}
	return nil
}

// acquire takes the heartbeat slot, giving up when ctx ends so that a
// Flush, Drain or Close never waits forever behind another call.
func (s *Rangelet) acquire(ctx context.Context) error {
	select {
	case s.hbSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Rangelet) release() { <-s.hbSem }

func (s *Rangelet) heartbeatLoop(ctx context.Context) {
	log := s.conn.Logger
	interval := DefaultHeartbeatInterval
	failures, lag := 0, 0
	for {
		resp, err := s.heartbeat(ctx)
		var wait time.Duration
		switch {
		case ctx.Err() != nil:
			return
		case errors.Is(err, ErrSuperseded):
			return
		case err != nil:
			if s.grant.Load() != nil {
				s.leaseFailures.Add(1)
			}
			// Fail static: keep serving the last assignment, retry soon, and
			// never retry slower than the normal cadence.
			wait = min(s.conn.Backoff(failures), jitter(interval))
			failures++
			log.Warn("heartbeat failed; serving last assignment and retrying", "err", err, "in", wait)
		default:
			failures = 0
			if d := resp.GetHeartbeatInterval().AsDuration(); d > 0 {
				interval = d
			}
			wait = jitter(interval)
			// A stream that fell behind the server is redialed after two
			// consecutive heartbeats see it, so ordinary propagation delay
			// does not trigger it.
			if latest := resp.GetLatestGeneration(); latest > s.watcher.Generation() {
				if lag++; lag >= 2 {
					log.Warn("assignment stream is behind; redialing", "held", s.watcher.Generation(), "latest", latest)
					s.watcher.Redial()
					lag = 0
				}
			} else {
				lag = 0
			}
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		case <-s.kick:
			// A LEASED assignment changed this task's replicas:
			// acknowledge it now (see kickHeartbeat).
			t.Stop()
		}
	}
}

// jitter spreads d uniformly over ±10%, so tasks started together do not
// heartbeat in lockstep.
func jitter(d time.Duration) time.Duration {
	return d - d/10 + time.Duration(mrand.Int64N(int64(d/5)+1))
}

// heartbeatTimeout is the per-call deadline for a heartbeat: the shorter of
// the interval and a third of the TTL the server announced, so a call that
// hangs on one replica is abandoned in time to retry before Ranger drops the
// task.
func heartbeatTimeout(interval, ttl time.Duration) time.Duration {
	d := DefaultHeartbeatInterval
	if interval > 0 {
		d = interval
	}
	if ttl > 0 {
		d = min(d, ttl/3)
	}
	return max(d, minHeartbeatTimeout)
}

// heartbeat sends one heartbeat with the load of the window ending now. If
// the call fails the window is kept and folded into the next report. The call
// runs under a deadline (see heartbeatTimeout) and ctx; it returns
// ErrSuperseded once Ranger reports a newer incarnation of this task.
func (s *Rangelet) heartbeat(ctx context.Context) (*tasksv1.HeartbeatResponse, error) {
	return s.heartbeatFlush(ctx, false)
}

// heartbeatFlush is heartbeat; with flush, a load window still shorter than
// loadcount.MinWindow is waited out (bounded by ctx) instead of being kept
// for the next heartbeat.
//
// The wait happens BEFORE the heartbeat slot is taken, never while holding
// it: a LEASED task's acknowledgement heartbeat (kickHeartbeat) must not
// queue behind a Flush sleeping out the window, since a handoff waits on
// that acknowledgement. Load stays in the counters meanwhile. If another
// heartbeat runs during the wait and reports, it carried everything
// recorded before the Flush, and the window this one then sees is short and
// is kept, which still satisfies Flush's promise.
func (s *Rangelet) heartbeatFlush(ctx context.Context, flush bool) (*tasksv1.HeartbeatResponse, error) {
	if flush && s.view.Load() != nil {
		if wait := loadcount.MinWindow - time.Since(s.load.WindowStart(time.Now())); wait > 0 {
			t := time.NewTimer(wait)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				return nil, ctx.Err()
			}
		}
	}
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.release()
	switch {
	case s.stopped.Load():
		return nil, rangerclient.ErrClosed
	case s.superseded.Load():
		return nil, ErrSuperseded
	}

	now := time.Now()
	gen, loads, start, haveLoad := s.load.Harvest(now, s.prevView)
	var report *sharedv1.LoadReport
	if haveLoad {
		loads, start = s.load.Resume(now, loads, start)
		switch {
		case now.Sub(start) < loadcount.MinWindow:
			// Too short for the server to accept: the heartbeat goes
			// without a report and the window joins the next one.
			s.load.Keep(loads, start)
			haveLoad = false
		default:
			report = loadcount.Report(gen, loads, start, now)
		}
	}

	state := tasksv1.TaskState_TASK_STATE_ACTIVE
	if s.draining.Load() {
		state = tasksv1.TaskState_TASK_STATE_DRAINING
	}
	callCtx, cancel := context.WithTimeout(ctx, time.Duration(s.hbTimeout.Load()))
	defer cancel()
	// A lease runs from when the request was SENT (read just before it), so
	// it ends before the control plane's record of it in real time.
	sentAt := s.mono()
	// The generation and publish_id of the held assignment, from one view.
	var appliedGen uint64
	var appliedID string
	if v := s.view.Load(); v != nil {
		appliedGen, appliedID = v.gen, v.assign.PublishID
	}
	resp, err := s.conn.Tasks.Heartbeat(callCtx, &tasksv1.HeartbeatRequest{
		Job:               s.conn.Ref,
		TaskId:            s.cfg.TaskID,
		Incarnation:       s.incarnation,
		Address:           s.cfg.Address,
		Capacity:          s.cfg.Capacity,
		Zone:              s.cfg.Zone,
		Labels:            s.cfg.Labels,
		State:             state,
		AppliedGeneration: appliedGen,
		AppliedPublishId:  appliedID,
		Load:              report,
		StartedAt:         timestamppb.New(s.startedAt),
		LeaseAware:        true,
	})
	if err != nil {
		if haveLoad {
			s.load.Keep(loads, start)
		}
		return nil, err
	}
	if resp.GetSuperseded() {
		s.supersede()
		return nil, ErrSuperseded
	}
	s.hbTimeout.Store(int64(heartbeatTimeout(resp.GetHeartbeatInterval().AsDuration(), resp.GetTaskTtl().AsDuration())))
	switch l := resp.GetLease(); {
	case l != nil:
		g := lease.NewGrant(sentAt, l.GetValidFor().AsDuration(), l.GetMinGeneration(), l.GetJobId())
		s.setGrant(&g)
	case s.grant.Load() != nil:
		// No lease: the job is not LEASED, or the control plane refuses this
		// task one (it reported a generation above the stored history after
		// a database restore). Either way stop serving under the old one.
		s.setGrant(nil)
	}
	s.regOnce.Do(func() { close(s.registered) })
	return resp, nil
}
