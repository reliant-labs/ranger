package rangelet

import (
	"runtime"

	"github.com/reliant-labs/ranger/pkg/internal/rangerconn"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// mine is this task's standing on one range of a view.
type mine struct {
	// since is the generation from which the task has continuously served
	// the range; meaningful only if slot >= 0.
	since uint64
	// slot indexes the range's load cells, -1 if the task does not serve it.
	slot int32
}

// view is the rangelet's immutable picture of one assignment from this
// task's point of view, built once when the assignment arrives so that the
// hot-path queries (Owns, Handle, RecordLoad) are a binary search and an
// array read. Only the load cells mutate.
type view struct {
	assign *keyspace.Assignment
	gen    uint64
	job    string // the assignment's job ID
	starts []uint64
	mine   []mine
	// ownedRangeIndexes maps a slot to its range index.
	ownedRangeIndexes []int32

	shards int    // cells per slot; a power of two
	cells  []cell // len(ownedRangeIndexes) * shards
}

// maxLoadCells bounds the cells a view allocates; past it the view stops
// sharding its counters.
const maxLoadCells = 1 << 16

func newView(a *keyspace.Assignment, id keyspace.TaskID) *view {
	v := &view{
		assign: a,
		gen:    a.Generation,
		job:    a.JobID,
		starts: make([]uint64, len(a.Ranges)),
		mine:   make([]mine, len(a.Ranges)),
	}
	for i, s := range a.Ranges {
		v.starts[i] = s.Start
		v.mine[i].slot = -1
		for _, r := range s.Replicas {
			if r.Task == id {
				v.mine[i] = mine{since: r.Since, slot: int32(len(v.ownedRangeIndexes))}
				v.ownedRangeIndexes = append(v.ownedRangeIndexes, int32(i))
				break
			}
		}
	}
	v.shards = 1
	for v.shards < min(runtime.GOMAXPROCS(0), 8) {
		v.shards <<= 1
	}
	if len(v.ownedRangeIndexes)*v.shards > maxLoadCells {
		v.shards = 1
	}
	v.cells = make([]cell, len(v.ownedRangeIndexes)*v.shards)
	return v
}

// find returns the index of the range containing k.
func (v *view) find(k uint64) int {
	lo, hi := 0, len(v.starts) // first start > k
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if v.starts[m] > k {
			hi = m
		} else {
			lo = m + 1
		}
	}
	return lo - 1
}

// ownedRanges returns the key ranges this task serves, adjacent ranges merged.
func (v *view) ownedRanges() []keyspace.Range {
	var out []keyspace.Range
	for _, i := range v.ownedRangeIndexes {
		out = appendRange(out, v.assign.Range(int(i)))
	}
	return out
}

// appendRange appends r to rs, extending the last range if r is adjacent.
func appendRange(rs []keyspace.Range, r keyspace.Range) []keyspace.Range {
	if n := len(rs); n > 0 && rs[n-1].End == r.Start {
		rs[n-1].End = r.End
		return rs
	}
	return append(rs, r)
}

// Owns reports whether this task currently serves the application key key
// (the paper's isAffinitizedKey): whether it is a replica of the range the
// key hashes into, in the newest assignment received. It is false until the
// first assignment arrives. Owns is lock-free and does not allocate.
//
// On a Prehashed job use OwnsKey; Owns panics there.
func (s *Rangelet) Owns(key []byte) bool { return s.OwnsKey(rangerconn.Hash(s.conn.Prehashed, key)) }

// OwnsString is Owns for a string key, without copying it.
func (s *Rangelet) OwnsString(key string) bool {
	return s.OwnsKey(rangerconn.HashString(s.conn.Prehashed, key))
}

// OwnsKey is Owns for a ready-made range key.
func (s *Rangelet) OwnsKey(key keyspace.Key) bool {
	v := s.view.Load()
	return v != nil && v.mine[v.find(uint64(key))].slot >= 0
}

// Handle is a proof of ownership taken when a request arrives (the paper's
// getSliceKeyHandle). Checking Owns at the start and end of a request is not
// enough, because the key may have left this task and returned in between;
// Handle.Continuous detects that. A Handle is a small comparable value, safe
// to copy, cache across requests (a user's session) and share between
// goroutines. The zero Handle is never continuous.
type Handle struct {
	s   *Rangelet
	key keyspace.Key
	gen uint64
	job string
	ok  bool
}

// Handle captures whether this task serves key now, and at which generation.
// It never fails: if the task does not serve the key, or has no assignment,
// the returned Handle's Continuous is false forever. Handle is lock-free and
// does not allocate; on a Prehashed job use HandleKey.
func (s *Rangelet) Handle(key []byte) Handle {
	return s.HandleKey(rangerconn.Hash(s.conn.Prehashed, key))
}

// HandleString is Handle for a string key, without copying it.
func (s *Rangelet) HandleString(key string) Handle {
	return s.HandleKey(rangerconn.HashString(s.conn.Prehashed, key))
}

// HandleKey is Handle for a ready-made range key.
func (s *Rangelet) HandleKey(key keyspace.Key) Handle {
	v := s.view.Load()
	if v == nil {
		return Handle{s: s, key: key}
	}
	return Handle{s: s, key: key, gen: v.gen, job: v.job, ok: v.mine[v.find(uint64(key))].slot >= 0}
}

// Continuous reports whether the key has stayed assigned to this task, without
// interruption, since the Handle was taken (the paper's isAssignedContinuously).
// Call it before externalizing a result computed from the key's state.
//
// It is true iff the task was serving the key when the Handle was taken and,
// in the newest assignment, is still a replica of the key's range with a
// Since generation no later than the Handle's: the server resets Since
// whenever the task lost the key range and regained it, so an away-and-back
// round trip — even one this task never observed generation by generation —
// makes every earlier Handle non-continuous, while a split or merge that
// keeps the key on this task does not. Continuous is lock-free and does not
// allocate.
//
// A Handle taken under one job incarnation is never continuous under another
// (the job was deleted and recreated under the same name), and none survives
// the Rangelet being superseded (see Err).
//
// Ownership is judged against the assignments this task has received, so in
// the default eventual-consistency mode it cannot rule out that another
// task also believes it owns the key.
func (h Handle) Continuous() bool {
	if !h.ok {
		return false
	}
	v := h.s.view.Load()
	if v.job != h.job {
		// The job was deleted and recreated: its generations restarted, so
		// Since says nothing about the Handle's.
		return false
	}
	m := v.mine[v.find(uint64(h.key))]
	return m.slot >= 0 && m.since <= h.gen
}

// Key returns the range key the Handle is for.
func (h Handle) Key() keyspace.Key { return h.key }

// Generation returns the assignment generation the Handle was taken at, 0 if
// no assignment was held.
func (h Handle) Generation() uint64 { return h.gen }

// Owned reports whether the task served the key when the Handle was taken.
func (h Handle) Owned() bool { return h.ok }

// Owner is a task serving a range, as reported by OwnerOf.
type Owner struct {
	TaskID  keyspace.TaskID
	Address string
	Zone    string
	// Since is the generation from which the task has continuously served
	// the range.
	Since uint64
}

// OwnerOf returns the tasks serving key in the newest assignment this task
// holds, in assignment order — typically to tell a misrouted client where to
// go (an HTTP 421 or redirect hint). It includes this task if it is a
// replica, and is nil before the first assignment. Like Owns it reflects only
// what this task has been told, so under eventual consistency the hint may
// itself be briefly stale. It allocates one small slice; it is for the
// misrouted path, not the per-request hot path.
//
// On a Prehashed job use OwnerOfKey; OwnerOf panics there.
func (s *Rangelet) OwnerOf(key []byte) []Owner {
	return s.OwnerOfKey(rangerconn.Hash(s.conn.Prehashed, key))
}

// OwnerOfString is OwnerOf for a string key, without copying it.
func (s *Rangelet) OwnerOfString(key string) []Owner {
	return s.OwnerOfKey(rangerconn.HashString(s.conn.Prehashed, key))
}

// OwnerOfKey is OwnerOf for a ready-made range key.
func (s *Rangelet) OwnerOfKey(key keyspace.Key) []Owner {
	v := s.view.Load()
	if v == nil {
		return nil
	}
	reps := v.assign.Ranges[v.find(uint64(key))].Replicas
	out := make([]Owner, len(reps))
	for i, r := range reps {
		t := v.assign.Tasks[r.Task]
		out[i] = Owner{TaskID: r.Task, Address: t.Address, Zone: t.Zone, Since: r.Since}
	}
	return out
}
