package rangerclient

import (
	"sync"
	"time"
)

// FakeIdle replaces the Watcher's idle timers with ones the test fires by
// hand, so idle detection is tested by events, not by waiting out a clock.
type FakeIdle struct {
	mu     sync.Mutex
	timers []*fakeTimer
	armed  chan struct{} // closed and replaced whenever a timer is created or re-armed
}

type fakeTimer struct {
	owner  *FakeIdle
	f      func()
	active bool
	last   time.Duration // the most recent arming
	arms   int
}

func (c *FakeIdle) signal() { close(c.armed); c.armed = make(chan struct{}) }

func (t *fakeTimer) Reset(d time.Duration) bool {
	t.owner.mu.Lock()
	defer t.owner.mu.Unlock()
	was := t.active
	t.active, t.last = true, d
	t.arms++
	t.owner.signal()
	return was
}

func (t *fakeTimer) Stop() bool {
	t.owner.mu.Lock()
	defer t.owner.mu.Unlock()
	was := t.active
	t.active = false
	return was
}

// UseFakeIdle installs a FakeIdle on w; call it before w.Start.
func UseFakeIdle(w *Watcher) *FakeIdle {
	c := &FakeIdle{armed: make(chan struct{})}
	w.afterFunc = func(d time.Duration, f func()) idleTimer {
		t := &fakeTimer{owner: c, f: f, active: true, last: d, arms: 1}
		c.mu.Lock()
		c.timers = append(c.timers, t)
		c.signal()
		c.mu.Unlock()
		return t
	}
	return c
}

// Wait blocks until cond(timers) holds, where it is given, per timer, how
// often it was armed and its latest duration (-1 once stopped).
func (c *FakeIdle) Wait(done <-chan struct{}, cond func(arms []int, last []time.Duration) bool) bool {
	for {
		c.mu.Lock()
		arms, last := make([]int, len(c.timers)), make([]time.Duration, len(c.timers))
		for i, t := range c.timers {
			arms[i], last[i] = t.arms, t.last
			if !t.active {
				last[i] = -1
			}
		}
		ch := c.armed
		c.mu.Unlock()
		if cond(arms, last) {
			return true
		}
		select {
		case <-ch:
		case <-done:
			return false
		}
	}
}

// Fire expires the newest active timer, as if its stream had been silent for
// the whole limit. It reports whether one was active.
func (c *FakeIdle) Fire() bool {
	c.mu.Lock()
	var t *fakeTimer
	if n := len(c.timers); n > 0 && c.timers[n-1].active {
		t = c.timers[n-1]
		t.active = false
	}
	c.mu.Unlock()
	if t == nil {
		return false
	}
	t.f()
	return true
}
