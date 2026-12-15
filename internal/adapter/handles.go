package adapter

import (
	"container/list"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/pkg/rangelet"
)

// Defaults for the handle table.
const (
	DefaultHandleTTL  = 10 * time.Minute
	DefaultMaxHandles = 65_536
)

// handleTable holds the rangelet.Handles the application took through
// AcquireHandle, by a random id, until they are released, expire (ttl after
// they were taken) or are evicted (the oldest goes when the table is full).
//
// A Handle's state (generation, Since, lease epoch, job id) is meaningful only
// to the Rangelet that issued it, so the handle stays here and the client
// holds an id. A forgotten id answers "not continuous", the safe direction:
// an application never externalizes on a handle the adapter cannot vouch for.
// Ids are random, not sequential, so an id kept across an adapter restart
// cannot name another handle. Every handle has the same ttl, so insertion
// order is expiry order and one list serves both expiry and eviction.
type handleTable struct {
	ttl time.Duration
	max int
	now func() time.Time

	mu    sync.Mutex
	byID  map[uint64]*list.Element
	order *list.List // of *handleEntry, oldest first
}

type handleEntry struct {
	id      uint64
	h       rangelet.Handle
	expires time.Time
}

func newHandleTable(ttl time.Duration, maxHandles int) *handleTable {
	if ttl <= 0 {
		ttl = DefaultHandleTTL
	}
	if maxHandles <= 0 {
		maxHandles = DefaultMaxHandles
	}
	return &handleTable{ttl: ttl, max: maxHandles, now: time.Now, byID: map[uint64]*list.Element{}, order: list.New()}
}

// put stores h and returns its id and expiry.
func (t *handleTable) put(h rangelet.Handle) (uint64, time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	t.expireLocked(now)
	for t.order.Len() >= t.max {
		t.removeLocked(t.order.Front())
		metrics.AdapterHandleEvicted()
	}
	id := rand.Uint64()
	for _, taken := t.byID[id]; id == 0 || taken; _, taken = t.byID[id] {
		id = rand.Uint64()
	}
	e := &handleEntry{id: id, h: h, expires: now.Add(t.ttl)}
	t.byID[id] = t.order.PushBack(e)
	metrics.AddAdapterHandles(1)
	return id, e.expires
}

// get returns the handle with id, if it is held and has not expired; with
// release it is forgotten too.
func (t *handleTable) get(id uint64, release bool) (rangelet.Handle, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.expireLocked(t.now())
	el, ok := t.byID[id]
	if !ok {
		return rangelet.Handle{}, false
	}
	h := el.Value.(*handleEntry).h
	if release {
		t.removeLocked(el)
	}
	return h, true
}

// release forgets the handles with the given ids; unknown ids are ignored.
func (t *handleTable) release(ids []uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, id := range ids {
		if el, ok := t.byID[id]; ok {
			t.removeLocked(el)
		}
	}
}

// len returns how many handles are held (expired ones included until the
// next operation sweeps them).
func (t *handleTable) len() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.order.Len()
}

func (t *handleTable) expireLocked(now time.Time) {
	for el := t.order.Front(); el != nil && !now.Before(el.Value.(*handleEntry).expires); el = t.order.Front() {
		t.removeLocked(el)
	}
}

func (t *handleTable) removeLocked(el *list.Element) {
	delete(t.byID, el.Value.(*handleEntry).id)
	t.order.Remove(el)
	metrics.AddAdapterHandles(-1)
}
