package loadcount

import (
	"sync"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

const (
	// MaxCarry bounds how long an unsent load window is kept for the next
	// report after failures; older load no longer describes the present.
	MaxCarry = 5 * time.Minute

	// MinWindow is the shortest window a client sends: the server refuses a
	// load report whose window is shorter (loadreport.MinWindow, which a test
	// keeps equal to this). A window that short is carried into the next
	// report instead, so a Flush right after a scheduled report is not
	// refused.
	MinWindow = 100 * time.Millisecond

	// maxGrace bounds how many replaced views are kept to catch straggling
	// recorders that read the view just before it was replaced.
	maxGrace = 32

	// graceHarvests is how many reports a replaced view is drained into
	// before it is forgotten. A recorder that read the view just before the
	// swap lands its cost within a few microseconds, so two is generous; load
	// recorded against a view later than that (a goroutine descheduled for
	// more than a report interval, mid-record) is dropped, which costs one
	// observation, not correctness.
	graceHarvests = 2
)

// Drainer is one assignment's set of counters, as the Tracker reads it.
type Drainer interface {
	// Generation is the generation of the assignment the counters follow.
	Generation() uint64
	// Drain empties the counters and returns the per-range load. With idle,
	// ranges that recorded nothing are returned as zero entries, so the
	// server can tell "idle" from "no data"; without it only ranges with
	// load are.
	Drain(idle bool) []keyspace.RangeLoad
}

type graceView struct {
	d        Drainer
	harvests int
}

type carried struct {
	loads []keyspace.RangeLoad
	start time.Time
}

// Tracker is the window bookkeeping around a sequence of Drainers: the load
// of replaced assignments folded into the next report by range (so boundary
// changes lose nothing), replaced views kept briefly for stragglers, and an
// unsent window carried into the next report. The Rangelet and the Router
// each own one. All methods are safe for concurrent use.
type Tracker struct {
	mu          sync.Mutex
	windowStart time.Time
	pending     []keyspace.RangeLoad // load of replaced views, by range
	grace       []graceView
	carry       *carried
}

// NewTracker starts the first window at now.
func NewTracker(now time.Time) *Tracker { return &Tracker{windowStart: now} }

// Replace folds the load already recorded against prev (nil for none) into
// the pending report and runs swap, which makes the new view current, all
// atomically with respect to Harvest. With stragglers, prev is also drained
// again at the next reports, for recorders that read it just before swap.
func (t *Tracker) Replace(prev Drainer, stragglers bool, swap func()) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if prev != nil {
		if es := prev.Drain(false); len(es) > 0 {
			t.pending = Disjoint(append(t.pending, es...))
		}
		if stragglers {
			if len(t.grace) >= maxGrace {
				if es := t.grace[0].d.Drain(false); len(es) > 0 {
					t.pending = Disjoint(append(t.pending, es...))
				}
				t.grace = t.grace[1:]
			}
			t.grace = append(t.grace, graceView{d: prev})
		}
	}
	swap()
}

// Harvest ends the current window: it drains the current view (cur is called
// under the Tracker's lock and returns nil when there is none), the pending
// load of replaced views and the grace views, and returns the load per key
// range, the current view's generation and the window's start. Ranges, not
// range indexes, so load gathered under a replaced assignment stays
// meaningful. ok is false, and nothing is drained, when there is no view; the
// window then still ends.
func (t *Tracker) Harvest(now time.Time, cur func() Drainer) (gen uint64, loads []keyspace.RangeLoad, start time.Time, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	start, t.windowStart = t.windowStart, now
	c := cur()
	if c == nil {
		return 0, nil, start, false
	}
	// The current view reports every range it covers, idle ones as zero.
	es := c.Drain(true)
	es = append(es, t.pending...)
	t.pending = nil
	kept := t.grace[:0]
	for _, g := range t.grace {
		es = append(es, g.d.Drain(false)...)
		if g.harvests++; g.harvests < graceHarvests {
			kept = append(kept, g)
		}
	}
	clear(t.grace[len(kept):])
	t.grace = kept
	return c.Generation(), Disjoint(es), start, true
}

// Resume prepends a previously unsent window (see Keep) to the harvested
// loads of the window starting at start, returning the combined load and the
// combined window's start. A window older than MaxCarry is dropped.
func (t *Tracker) Resume(now time.Time, loads []keyspace.RangeLoad, start time.Time) ([]keyspace.RangeLoad, time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c := t.carry; c != nil {
		t.carry = nil
		if now.Sub(c.start) <= MaxCarry {
			return Merge(c.loads, loads), c.start
		}
	}
	return loads, start
}

// WindowStart returns when the window the next Harvest+Resume would report
// began: the start of a carried window still within MaxCarry, else the
// current window's start. It drains nothing, so a caller can wait out
// MinWindow without holding anything the next report needs.
func (t *Tracker) WindowStart(now time.Time) time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c := t.carry; c != nil && now.Sub(c.start) <= MaxCarry && c.start.Before(t.windowStart) {
		return c.start
	}
	return t.windowStart
}

// Keep stores a window whose report failed, to be folded into the next one.
func (t *Tracker) Keep(loads []keyspace.RangeLoad, start time.Time) {
	t.mu.Lock()
	t.carry = &carried{loads: loads, start: start}
	t.mu.Unlock()
}
