package rangerclient

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	assignmentsv1 "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/internal/rangerconn"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// defaultIdleTimeout is how long a watch stream may be silent before the
// Watcher redials, until the server has announced its keepalive interval.
const defaultIdleTimeout = 45 * time.Second

// idleTimer is the part of time.Timer the idle detector uses; tests supply a
// fake to control time.
type idleTimer interface {
	Reset(d time.Duration) bool
	Stop() bool
}

func realAfterFunc(d time.Duration, f func()) idleTimer { return time.AfterFunc(d, f) }

// idleKeepalives is how many announced keepalive intervals of silence mark a
// stream as dead.
const idleKeepalives = 3

// ErrClosed is returned by Watcher.Ready when the watcher stopped before it
// ever received an assignment.
var ErrClosed = errors.New("rangerclient: watcher closed")

// errRedial marks a stream the Watcher itself dropped; it reconnects without
// backing off.
var errRedial = errors.New("rangerclient: redial requested")

// errBehind marks a stream whose keepalive named a newer generation than any
// message of that stream delivered; the redial is paced so a server that keeps
// announcing a generation it never delivers cannot make the Watcher spin.
var errBehind = errors.New("rangerclient: stream is behind the server")

// Watcher keeps the newest assignment of one job, following the server's
// WatchAssignment stream. It is safe for concurrent use.
//
// Fail static: the Watcher never discards an assignment. If the server is
// unreachable, erroring, or draining, the last good assignment keeps being
// returned by Current for as long as the process lives, while the Watcher
// redials in the background with jittered exponential backoff. Servers end
// watch streams when they shut down; that is routine and is handled the same
// way as an error.
//
// The Watcher also redials a stream that has gone quiet: the server sends a
// keepalive whenever nothing else was sent for its keepalive interval, and
// silence for three of those intervals (45s before the first message names
// one) ends the stream. A keepalive that reports a newer generation than the
// one held makes the Watcher redial at once, to fetch it.
//
// An assignment of a different job (the job was deleted and recreated under
// the same name, so its generations restarted) replaces the held one even
// though its generation is lower; a Warn is logged and subscribers see the
// usual (old, new). Redials send the held job's ID, so the server answers with
// the current assignment whenever that job is no longer the one it serves. An
// assignment of the same job at a lower or equal generation is ignored.
type Watcher struct {
	conn      *rangerconn.Conn
	backoff   Backoff
	push      func(*keyspace.Assignment)
	subscribe func(func(old, new *keyspace.Assignment)) func()

	cur      atomic.Pointer[keyspace.Assignment]
	ready    chan struct{} // closed on the first assignment
	closed   chan struct{} // closed when the watcher stops
	closeOne sync.Once

	mu        sync.Mutex // guards the fields below
	hooks     []func(old, new *keyspace.Assignment)
	started   bool
	afterFunc func(d time.Duration, f func()) idleTimer // time.AfterFunc; replaced by tests
	idleLimit atomic.Int64                              // nanoseconds of silence that end a stream; 0 until the server announces an interval
	quiet     atomic.Bool                               // suppress the cancelled-context warning
	closing   atomic.Bool                               // set by Close, to tell it from a cancelled Start ctx
	changed   chan struct{}                             // closed and replaced each time an assignment is applied
	left      []string                                  // job ids this watcher moved away from, newest last (bounded)
	cancel    context.CancelFunc
	redial    context.CancelFunc // cancels the current stream only
	done      chan struct{}      // closed when the run loop exits
}

// NewWatcher validates cfg and returns a Watcher for its job. It does not
// touch the network; nothing runs until Start. An API key sent over plain
// http to a non-loopback host is logged as a warning.
func NewWatcher(cfg Config) (*Watcher, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg.Backoff = cfg.Backoff.withDefaults()
	conn := rangerconn.New(cfg.settings())
	rangerconn.WarnIfInsecureKey(conn.Logger, cfg.Target, cfg.APIKey)
	w := &Watcher{
		conn:      conn,
		backoff:   cfg.Backoff,
		afterFunc: realAfterFunc,
		ready:     make(chan struct{}),
		closed:    make(chan struct{}),
		done:      make(chan struct{}),
		changed:   make(chan struct{}),
	}
	w.push, w.subscribe = rangerconn.NewSubscribers(conn.Logger, w.closed)
	return w, nil
}

// OnApply registers fn to run synchronously, on the watcher's goroutine, for
// every new assignment (old is nil for the first), after it is validated and
// before it becomes visible to Current or to Subscribe callbacks. It is the
// one place a consumer can keep state derived from the assignment exactly in
// step with it. fn must be fast and must not block or call back into the
// Watcher. OnApply must be called before Start; it panics afterwards.
func (w *Watcher) OnApply(fn func(old, new *keyspace.Assignment)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		panic("rangerclient: Watcher.OnApply called after Start")
	}
	w.hooks = append(w.hooks, fn)
}

// Start begins watching in the background and returns at once; it never
// blocks on the network. The Watcher stops when ctx is done or Close is
// called. Start may be called once.
//
// ctx must outlive the Watcher: it is the lifetime of the background loop,
// not a timeout for Start. Cancelling it before Close stops the Watcher, which
// then keeps serving its last assignment but never updates it again; a warning
// is logged once when that happens.
func (w *Watcher) Start(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case w.started:
		return errors.New("rangerclient: Watcher already started")
	case isClosed(w.closed):
		return ErrClosed
	}
	w.started = true
	parent := ctx
	ctx, w.cancel = context.WithCancel(parent)
	go func() {
		defer close(w.done)
		defer w.shutdown()
		w.run(ctx)
		if parent.Err() != nil && !w.closing.Load() && !w.quiet.Load() {
			w.conn.Logger.WarnContext(context.WithoutCancel(parent), "background loops stopped because the Start context was cancelled; the assignment will no longer update")
		}
	}()
	return nil
}

// SilenceStopWarning stops the Watcher from logging its own warning when the
// Start context is cancelled, for owners that log a fuller one themselves.
func (w *Watcher) SilenceStopWarning() { w.quiet.Store(true) }

// Close stops the watcher and waits for its goroutine to exit. Assignments
// already received stay readable through Current. Subscriber callbacks that
// are mid-flight are not waited for. Close is idempotent.
func (w *Watcher) Close() {
	w.closing.Store(true)
	w.mu.Lock()
	cancel, started := w.cancel, w.started
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if started {
		<-w.done
	}
	w.shutdown()
}

func (w *Watcher) shutdown() { w.closeOne.Do(func() { close(w.closed) }) }

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// Hash maps application key bytes to a keyspace.Key with the job's hash
// function. It panics if the job is Prehashed, where raw keys are a
// programming error: callers must supply keyspace.Keys instead.
func (w *Watcher) Hash(key []byte) keyspace.Key { return rangerconn.Hash(w.conn.Prehashed, key) }

// HashString is Hash over a string, without copying.
func (w *Watcher) HashString(key string) keyspace.Key {
	return rangerconn.HashString(w.conn.Prehashed, key)
}

// Current returns the newest assignment received, or nil before the first.
// The result is immutable and may be retained.
func (w *Watcher) Current() *keyspace.Assignment { return w.cur.Load() }

// Generation returns the generation of Current, 0 before the first
// assignment.
func (w *Watcher) Generation() uint64 {
	if a := w.cur.Load(); a != nil {
		return a.Generation
	}
	return 0
}

// Ready blocks until the first assignment has been received. It returns nil
// then, ctx.Err() if ctx ends first, or ErrClosed if the watcher stopped
// without ever receiving one.
func (w *Watcher) Ready(ctx context.Context) error {
	select {
	case <-w.ready:
		return nil
	default:
	}
	select {
	case <-w.ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-w.closed:
		if isClosed(w.ready) {
			return nil
		}
		return ErrClosed
	}
}

// Redial drops the current stream so the Watcher reconnects at once, resuming
// from the generation it holds. Use it when something else (a heartbeat
// response naming a newer generation) shows the stream has stalled. It is a
// no-op between connections.
func (w *Watcher) Redial() {
	w.mu.Lock()
	cancel := w.redial
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// WaitGeneration blocks until the held generation is at least gen, without
// polling. It returns nil at once if it already is, ctx.Err() if ctx ends
// first, and ErrClosed if the Watcher stops (Close, or a cancelled Start
// context) while the generation is still short of gen. Anything derived
// through OnApply is already updated when it returns.
func (w *Watcher) WaitGeneration(ctx context.Context, gen uint64) error {
	return w.Wait(ctx, func(a *keyspace.Assignment) bool { return a != nil && a.Generation >= gen })
}

// Wait blocks until cond reports true for the held assignment (nil before the
// first one), re-evaluating it each time a new assignment is applied. cond
// must be fast, side-effect free and safe to call from any goroutine. Wait
// returns nil when cond holds, ctx.Err() if ctx ends first, and ErrClosed if
// the Watcher stops with cond still false.
func (w *Watcher) Wait(ctx context.Context, cond func(*keyspace.Assignment) bool) error {
	for {
		w.mu.Lock()
		ch, cur := w.changed, w.cur.Load()
		w.mu.Unlock()
		if cond(cur) {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-w.closed:
			if cond(w.cur.Load()) {
				return nil
			}
			return ErrClosed
		}
	}
}

// Subscribe registers fn to be told about every change of assignment as
// (old, new); old is nil for the first assignment. If an assignment is
// already held, fn is called with it (old nil) first. fn runs on its own
// goroutine, strictly in order, never concurrently with itself, and never
// holds a lock the watch stream needs: a slow fn cannot delay the stream,
// Current, or other subscribers. While fn is busy, further changes are
// coalesced, so a callback may see generation jumps; each call's old is the
// previous call's new, so (old → new) always describes the net change. A
// panic in fn is recovered and logged. The returned function unsubscribes;
// it does not wait for a running callback. A subscription costs no goroutine
// until the first assignment arrives, and none outlives Close (or the end of
// the Start context).
func (w *Watcher) Subscribe(fn func(old, new *keyspace.Assignment)) (cancel func()) {
	return w.subscribe(fn)
}

func (w *Watcher) run(ctx context.Context) {
	log := w.conn.Logger
	attempt := 0
	for ctx.Err() == nil {
		progressed, err := w.watchOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		if progressed || errors.Is(err, errRedial) {
			attempt = 0
		}
		if errors.Is(err, errRedial) {
			continue
		}
		if errors.Is(err, errBehind) {
			attempt = 0
			if !sleep(ctx, w.backoff.Delay(0)) {
				return
			}
			continue
		}
		delay := w.backoff.Delay(attempt)
		attempt++
		switch {
		case err == nil || errors.Is(err, io.EOF):
			log.InfoContext(ctx, "assignment stream ended; redialing", "generation", w.Generation(), "in", delay)
		default:
			log.WarnContext(ctx, "assignment stream failed; serving last assignment and redialing",
				"err", err, "generation", w.Generation(), "in", delay)
		}
		if !sleep(ctx, delay) {
			return
		}
	}
}

// sleep waits d or until ctx ends, reporting whether the full time passed.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// watchOnce runs one stream until it ends. progressed reports whether it
// delivered a message, which resets the backoff.
func (w *Watcher) watchOnce(ctx context.Context) (progressed bool, err error) {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w.mu.Lock()
	w.redial = cancel
	w.mu.Unlock()

	startGen := w.Generation()
	req := &assignmentsv1.WatchAssignmentRequest{
		Job:             w.conn.Ref,
		KnownGeneration: w.Generation(),
	}
	if cur := w.cur.Load(); cur != nil {
		req.KnownJobId = cur.JobID
	}
	stream, err := w.conn.Assignments.WatchAssignment(sctx, req)
	if err != nil {
		return false, err
	}
	defer func() { _ = stream.Close() }()

	// A stream that goes quiet is dead (a middlebox dropped it, a proxy
	// stalled): the server sends a keepalive whenever it has nothing else.
	idleLimit := time.Duration(w.idleLimit.Load())
	if idleLimit <= 0 {
		idleLimit = defaultIdleTimeout
	}
	var stalled atomic.Bool
	idle := w.afterFunc(idleLimit, func() { stalled.Store(true); cancel() })
	defer idle.Stop()

	for {
		msg, err := stream.Receive()
		if err != nil {
			switch {
			case ctx.Err() != nil:
				return progressed, err
			case stalled.Load():
				w.conn.Logger.WarnContext(ctx, "assignment stream went quiet; redialing", "silent_for", idleLimit, "generation", w.Generation())
				return progressed, errRedial
			case sctx.Err() != nil:
				return progressed, errRedial
			}
			return progressed, err
		}
		progressed = true
		switch ev := msg.GetEvent().(type) {
		case *assignmentsv1.WatchAssignmentResponse_Assignment:
			w.apply(ev.Assignment)
		case *assignmentsv1.WatchAssignmentResponse_Keepalive:
			if d := ev.Keepalive.GetInterval().AsDuration(); d > 0 {
				idleLimit = idleKeepalives * d
				w.idleLimit.Store(int64(idleLimit))
			}
			if latest := ev.Keepalive.GetLatestGeneration(); latest > w.Generation() {
				w.conn.Logger.WarnContext(ctx, "server holds a newer generation than the stream delivered; redialing", "held", w.Generation(), "latest", latest)
				if w.Generation() == startGen {
					return progressed, errBehind
				}
				return progressed, errRedial
			}
		}
		idle.Reset(idleLimit)
	}
}

// maxLeftJobs bounds how many abandoned job ids a watcher remembers.
const maxLeftJobs = 16

// olderJobID reports whether job id a was created before b, when both are
// ULIDs (as the control plane mints them: 26 Crockford base32 characters,
// lexically time-ordered). Ids it cannot order are not older.
func olderJobID(a, b string) bool {
	return isULID(a) && isULID(b) && a < b
}

func isULID(s string) bool {
	if len(s) != 26 {
		return false
	}
	for _, c := range s {
		if !strings.ContainsRune("0123456789ABCDEFGHJKMNPQRSTVWXYZ", c) {
			return false
		}
	}
	return true
}

// apply decodes p and installs it if it is newer than the held assignment,
// or belongs to a different job that is not one it left or an older one.
func (w *Watcher) apply(p *sharedv1.Assignment) {
	a, err := keyspace.FromProto(p)
	if err != nil {
		w.conn.Logger.Error("ignoring invalid assignment from server", "err", err)
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	old := w.cur.Load()
	switch {
	case old == nil:
	case a.JobID != old.JobID && (slices.Contains(w.left, a.JobID) || olderJobID(a.JobID, old.JobID)):
		// A lagging distributor replaying the job this watcher already left,
		// or one older than it holds: a deleted job never comes back, so its
		// assignment must never be installed again.
		w.conn.Logger.Warn("ignoring an assignment of a job this watcher has moved past (deleted and recreated)",
			"held_job_id", old.JobID, "job_id", a.JobID, "generation", a.Generation)
		return
	case a.JobID != old.JobID:
		w.conn.Logger.Warn("assignment is for a different job (recreated under the same name?); adopting it",
			"old_job_id", old.JobID, "new_job_id", a.JobID, "old_generation", old.Generation, "new_generation", a.Generation)
		w.left = append(w.left, old.JobID)
		if len(w.left) > maxLeftJobs {
			w.left = w.left[1:]
		}
	case a.Generation <= old.Generation:
		w.conn.Logger.Debug("ignoring stale assignment", "generation", a.Generation, "held", old.Generation)
		return
	}
	for _, h := range w.hooks {
		h(old, a)
	}
	w.cur.Store(a)
	close(w.changed)
	w.changed = make(chan struct{})
	w.push(a)
	if old == nil {
		close(w.ready)
	}
	w.conn.Logger.Debug("assignment updated", "generation", a.Generation, "ranges", len(a.Ranges), "tasks", len(a.Tasks))
}
