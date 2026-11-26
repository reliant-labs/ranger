package rangerconn

import (
	"log/slog"
	"runtime/debug"
	"sync"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// subscribers fans assignment changes out to callbacks, each on its own
// goroutine. Changes that arrive while a callback is busy are coalesced into
// one (oldest old, newest new), so a stuck callback costs O(1) memory and can
// never stall the producer or another subscriber. A subscriber's goroutine is
// started by its first push, so a fan-out nobody pushes to starts none.
type subscribers struct {
	log  *slog.Logger
	done <-chan struct{}

	mu   sync.Mutex
	cur  *keyspace.Assignment
	subs map[*sub]struct{}
}

// NewSubscribers returns the two operations of a fan-out whose callbacks stop
// when done closes. push records a as the newest assignment and delivers it to
// every subscriber. subscribe registers fn; if an assignment was already
// pushed, fn is told of it first (old nil). The function it returns
// unsubscribes; it does not wait for a running callback.
func NewSubscribers(log *slog.Logger, done <-chan struct{}) (push func(*keyspace.Assignment), subscribe func(fn func(old, new *keyspace.Assignment)) (cancel func())) {
	h := &subscribers{log: log, done: done, subs: make(map[*sub]struct{})}
	return h.push, h.subscribe
}

type sub struct {
	fn  func(old, new *keyspace.Assignment)
	log *slog.Logger

	mu      sync.Mutex
	last    *keyspace.Assignment // newest assignment pushed so far
	pending bool
	pOld    *keyspace.Assignment
	pNew    *keyspace.Assignment
	running bool

	wake chan struct{} // capacity 1
	stop chan struct{} // closed on cancel
	once sync.Once
}

func (h *subscribers) push(a *keyspace.Assignment) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cur = a
	for s := range h.subs {
		s.push(a, h.done)
	}
}

func (h *subscribers) subscribe(fn func(old, new *keyspace.Assignment)) (cancel func()) {
	s := &sub{fn: fn, log: h.log, wake: make(chan struct{}, 1), stop: make(chan struct{})}
	h.mu.Lock()
	select {
	case <-h.done:
		h.mu.Unlock()
		return func() {}
	default:
	}
	h.subs[s] = struct{}{}
	if h.cur != nil {
		s.push(h.cur, h.done)
	}
	h.mu.Unlock()
	return func() {
		s.once.Do(func() { close(s.stop) })
		h.mu.Lock()
		delete(h.subs, s)
		h.mu.Unlock()
	}
}

func (s *sub) push(a *keyspace.Assignment, done <-chan struct{}) {
	s.mu.Lock()
	if !s.pending {
		s.pending = true
		s.pOld = s.last
	}
	s.pNew = a
	s.last = a
	start := !s.running
	s.running = true
	s.mu.Unlock()
	if start {
		go s.run(done)
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *sub) run(done <-chan struct{}) {
	for {
		select {
		case <-s.wake:
		case <-s.stop:
			return
		case <-done:
			return
		}
		s.mu.Lock()
		old, cur, ok := s.pOld, s.pNew, s.pending
		s.pending, s.pOld, s.pNew = false, nil, nil
		s.mu.Unlock()
		if ok {
			s.call(old, cur)
		}
	}
}

func (s *sub) call(old, cur *keyspace.Assignment) {
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("assignment subscriber panicked", "panic", r, "stack", string(debug.Stack()))
		}
	}()
	s.fn(old, cur)
}
