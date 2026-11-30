package lease

import (
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// FlapChanges is how many incarnation changes within FlapWindow make a task
// flapping (design fix 17c).
const FlapChanges = 3

// FlapWindow is the window, as a multiple of the job's gap, in which
// FlapChanges incarnation changes make a task flapping, and how long it must
// then go without one to be stable again.
const FlapWindow = 5

// Flaps tracks how often each task of a LEASED job restarts (changes
// incarnation), so a task in a crash loop can be kept out of the target: its
// ranges then move to stable tasks instead of cycling through PENDING. It is
// pure (times are durations on any monotonic clock the caller keeps) and not
// safe for concurrent use. The zero value is ready.
type Flaps struct {
	inc     map[keyspace.TaskID]string
	changes map[keyspace.TaskID][]time.Duration
}

// Observe records that task id runs incarnation inc at now. Call it for
// every task row each time the rows are read; Forget the ones that vanish.
func (f *Flaps) Observe(now time.Duration, id keyspace.TaskID, inc string, gap time.Duration) {
	if f.inc == nil {
		f.inc, f.changes = map[keyspace.TaskID]string{}, map[keyspace.TaskID][]time.Duration{}
	}
	old, seen := f.inc[id]
	f.inc[id] = inc
	if !seen || old == inc {
		return
	}
	// Keep what can still matter: changes within two windows.
	keep := f.changes[id][:0]
	for _, c := range f.changes[id] {
		if now-c < 2*FlapWindow*gap {
			keep = append(keep, c)
		}
	}
	f.changes[id] = append(keep, now)
}

// Prune drops what can no longer matter: task ids not in present whose last
// incarnation change is at least two windows old at now. The history of an
// absent task is kept until then, because a graceful close deletes a task's
// row: forgetting it at once would let a crash loop of gracefully closing
// processes never count as flapping (design fix 26).
func (f *Flaps) Prune(now time.Duration, present map[keyspace.TaskID]bool, gap time.Duration) {
	for id := range f.inc {
		if present[id] {
			continue
		}
		cs := f.changes[id]
		if len(cs) == 0 || now-cs[len(cs)-1] >= 2*FlapWindow*gap {
			delete(f.inc, id)
			delete(f.changes, id)
		}
	}
}

// Forget drops task ids not in present at once, history included. Prefer
// Prune: forgetting a task whose row was deleted by a graceful close loses
// the restart history that makes a crash loop flapping.
func (f *Flaps) Forget(present map[keyspace.TaskID]bool) {
	for id := range f.inc {
		if !present[id] {
			delete(f.inc, id)
			delete(f.changes, id)
		}
	}
}

// Flapping reports whether task id is flapping at now: its last incarnation
// change is less than a window (FlapWindow × gap) ago, and at least
// FlapChanges changes fall in the window ending at that change.
func (f *Flaps) Flapping(now time.Duration, id keyspace.TaskID, gap time.Duration) bool {
	cs := f.changes[id]
	if len(cs) < FlapChanges {
		return false
	}
	window := FlapWindow * gap
	last := cs[len(cs)-1]
	if now-last >= window {
		return false
	}
	n := 0
	for _, c := range cs {
		if last-c < window {
			n++
		}
	}
	return n >= FlapChanges
}
