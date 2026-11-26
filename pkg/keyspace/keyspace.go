// Package keyspace is Ranger's data model: the 63-bit SliceKey space, slices,
// tasks and assignments, and the operations every other package needs on
// them (lookup, validation, churn, proto conversion).
//
// It has no network or storage dependency, so the SDK, the balancers and the
// control plane all share one definition of what an assignment is.
package keyspace

import (
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/cespare/xxhash/v2"
)

// Bits is the width of the key space. Keys are in [0, 2^63), as in Slicer:
// every key is a non-negative int64, and Size itself fits in a uint64, so
// the last slice's exclusive end is representable.
const Bits = 63

// Size is the number of keys in the space and the exclusive end of the last
// slice.
const Size uint64 = 1 << Bits

const keyMask = Size - 1

// Key is a SliceKey: a position in [0, Size).
type Key uint64

// Hash maps application key bytes to a Key with the default hash function
// (HASH_FUNCTION_XXH64_63): the low 63 bits of XXH64 with seed 0. Every SDK
// must produce identical values; see the test vectors in keyspace_test.go.
func Hash(key []byte) Key { return Key(xxhash.Sum64(key) & keyMask) }

// HashString is Hash over the UTF-8 bytes of key, without copying.
func HashString(key string) Key { return Key(xxhash.Sum64String(key) & keyMask) }

// FromUint64 masks an application-supplied hash (HASH_FUNCTION_PREHASHED)
// into the key space.
func FromUint64(h uint64) Key { return Key(h & keyMask) }

// Range is the half-open key range [Start, End). End may equal Size.
type Range struct {
	Start uint64
	End   uint64
}

// Width is the number of keys in r.
func (r Range) Width() uint64 { return r.End - r.Start }

// Fraction is r's share of the whole key space, in [0, 1].
func (r Range) Fraction() float64 { return float64(r.Width()) / float64(Size) }

// Contains reports whether k is in r.
func (r Range) Contains(k Key) bool { return uint64(k) >= r.Start && uint64(k) < r.End }

// Overlap returns the number of keys r and o share.
func (r Range) Overlap(o Range) uint64 {
	lo, hi := max(r.Start, o.Start), min(r.End, o.End)
	if hi <= lo {
		return 0
	}
	return hi - lo
}

// Valid reports whether r is a non-empty range inside the key space.
func (r Range) Valid() bool { return r.Start < r.End && r.End <= Size }

func (r Range) String() string { return fmt.Sprintf("[%#x,%#x)", r.Start, r.End) }

// TaskID identifies a task within its job.
type TaskID string

// Task is one server process of a job as an assignment refers to it.
type Task struct {
	ID          TaskID
	Incarnation string
	Address     string
	Zone        string
	// Capacity is relative; 0 is treated as 1.
	Capacity float64
}

// Capacity bounds. A capacity outside [MinCapacity, MaxCapacity] is clamped
// so load/capacity can neither overflow nor underflow to a non-finite or
// zero utilization.
const (
	MinCapacity = 1e-6
	MaxCapacity = 1e6
)

// EffectiveCapacity is the capacity balancers divide load by: t.Capacity
// clamped to [MinCapacity, MaxCapacity], with the zero value, a negative
// value and any non-finite value (NaN, +/-Inf) all meaning 1. A bad capacity
// therefore degrades to "unknown" instead of silently disabling balancing.
func (t Task) EffectiveCapacity() float64 {
	c := t.Capacity
	if !(c > 0) || math.IsInf(c, 0) {
		return 1
	}
	return min(max(c, MinCapacity), MaxCapacity)
}

// Replica is one task serving one slice.
type Replica struct {
	Task TaskID
	// Since is the generation from which Task has continuously held this
	// slice's keys.
	Since uint64
}

// Slice is the key range from Start to the next slice's Start (or Size).
type Slice struct {
	Start    uint64
	Replicas []Replica
}

// HasTask reports whether id is one of s's replicas.
func (s Slice) HasTask(id TaskID) bool {
	for _, r := range s.Replicas {
		if r.Task == id {
			return true
		}
	}
	return false
}

// Stats describes how an assignment was produced. Mirrors
// shared.v1.AssignmentStats.
type Stats struct {
	Imbalance  float64
	KeyChurn   float64
	TotalLoad  float64
	SliceCount int
	TaskCount  int
	Balancer   string
	Reason     string
}

// Assignment maps the whole key space of one job, at one generation, onto
// tasks. Slices are sorted by Start, Slices[0].Start == 0, and starts are
// strictly increasing; slice i covers [Slices[i].Start, Slices[i+1].Start).
//
// An Assignment is treated as immutable once published: readers share it
// across goroutines without locking. Use Clone before modifying.
type Assignment struct {
	JobID      string
	Namespace  string
	JobName    string
	Generation uint64
	// Tasks referenced by the slices, by ID.
	Tasks  map[TaskID]Task
	Slices []Slice
	Stats  Stats
}

// SliceRange returns the key range of slice i.
func (a *Assignment) SliceRange(i int) Range {
	end := Size
	if i+1 < len(a.Slices) {
		end = a.Slices[i+1].Start
	}
	return Range{Start: a.Slices[i].Start, End: end}
}

// Find returns the index of the slice containing k. The assignment must be
// valid (non-empty, Slices[0].Start == 0); on an empty one it returns -1.
// A Key at or above Size is not in the key space; Find masks it into the
// space exactly as FromUint64 would (it never indexes past the last slice),
// so a Key should still come from Hash, HashString or FromUint64.
func (a *Assignment) Find(k Key) int {
	k &= Key(keyMask)
	// The first slice whose start is > k, minus one.
	return sort.Search(len(a.Slices), func(i int) bool { return a.Slices[i].Start > uint64(k) }) - 1
}

// Lookup returns the replicas serving k (masked into the key space, see
// Find), nil for an empty assignment.
func (a *Assignment) Lookup(k Key) []Replica {
	if a == nil || len(a.Slices) == 0 {
		return nil
	}
	return a.Slices[a.Find(k)].Replicas
}

// TaskSlices returns the indexes of the slices task id serves.
func (a *Assignment) TaskSlices(id TaskID) []int {
	var out []int
	for i, s := range a.Slices {
		if s.HasTask(id) {
			out = append(out, i)
		}
	}
	return out
}

// Clone returns a deep copy of a.
func (a *Assignment) Clone() *Assignment {
	if a == nil {
		return nil
	}
	c := *a
	c.Tasks = make(map[TaskID]Task, len(a.Tasks))
	for k, v := range a.Tasks {
		c.Tasks[k] = v
	}
	c.Slices = make([]Slice, len(a.Slices))
	// One backing array for every slice's replicas (capacity-limited, so an
	// append to one slice's Replicas reallocates instead of overwriting the
	// next): a clone costs three allocations, not one per slice.
	var n int
	for _, s := range a.Slices {
		n += len(s.Replicas)
	}
	backing := make([]Replica, 0, n)
	for i, s := range a.Slices {
		start := len(backing)
		backing = append(backing, s.Replicas...)
		c.Slices[i] = Slice{Start: s.Start, Replicas: backing[start:len(backing):len(backing)]}
	}
	return &c
}

// ErrInvalid is wrapped by every Validate failure.
var ErrInvalid = errors.New("keyspace: invalid assignment")

// Validate checks the invariants a published assignment must hold: it covers
// the key space from 0, starts are strictly increasing and inside the space,
// every slice has at least one replica, no slice names a task twice, every
// replica refers to a task in Tasks, and every Tasks entry is keyed by its own
// non-empty ID (Tasks[k].ID == k).
func (a *Assignment) Validate() error {
	if a == nil || len(a.Slices) == 0 {
		return fmt.Errorf("%w: no slices", ErrInvalid)
	}
	for id, t := range a.Tasks {
		if id == "" {
			return fmt.Errorf("%w: task with an empty id", ErrInvalid)
		}
		if t.ID != id {
			return fmt.Errorf("%w: Tasks[%q] has ID %q", ErrInvalid, id, t.ID)
		}
	}
	if a.Slices[0].Start != 0 {
		return fmt.Errorf("%w: first slice starts at %#x, not 0", ErrInvalid, a.Slices[0].Start)
	}
	for i, s := range a.Slices {
		if s.Start >= Size {
			return fmt.Errorf("%w: slice %d starts at %#x, outside the key space", ErrInvalid, i, s.Start)
		}
		if i > 0 && s.Start <= a.Slices[i-1].Start {
			return fmt.Errorf("%w: slice %d start %#x not above slice %d start %#x", ErrInvalid, i, s.Start, i-1, a.Slices[i-1].Start)
		}
		if len(s.Replicas) == 0 {
			return fmt.Errorf("%w: slice %d %s has no replicas", ErrInvalid, i, a.SliceRange(i))
		}
		if err := checkReplicas(i, s.Replicas, a.Tasks); err != nil {
			return err
		}
	}
	return nil
}

// Segment is a maximal key range over which two assignments (or one) are
// constant: the same slice index in each.
type Segment struct {
	Range Range
	// Indexes of the slice containing Range in the first and second
	// assignment; -1 when that assignment is nil or empty.
	A, B int
}

// Overlay walks the union of both assignments' slice boundaries, calling fn
// for each segment in key order. Either assignment may be nil or empty.
func Overlay(a, b *Assignment, fn func(Segment)) {
	na, nb := 0, 0
	if a != nil {
		na = len(a.Slices)
	}
	if b != nil {
		nb = len(b.Slices)
	}
	i, j := 0, 0
	var pos uint64
	for pos < Size {
		end := Size
		ai, bi := -1, -1
		if na > 0 {
			ai = i
			end = min(end, a.SliceRange(i).End)
		}
		if nb > 0 {
			bi = j
			end = min(end, b.SliceRange(j).End)
		}
		fn(Segment{Range: Range{Start: pos, End: end}, A: ai, B: bi})
		pos = end
		if na > 0 && a.SliceRange(i).End == end {
			i++
		}
		if nb > 0 && b.SliceRange(j).End == end {
			j++
		}
	}
}

// KeyChurn is the fraction of the key space, in [0, 1], whose replica set
// differs between prev and next. A key gaining or losing any replica
// counts once. A nil or empty prev means everything moved (1), unless next
// is also empty (0).
func KeyChurn(prev, next *Assignment) float64 {
	if prev == nil || len(prev.Slices) == 0 {
		if next == nil || len(next.Slices) == 0 {
			return 0
		}
		return 1
	}
	var moved uint64
	Overlay(prev, next, func(s Segment) {
		if s.B < 0 || !sameTasks(prev.Slices[s.A].Replicas, next.Slices[s.B].Replicas) {
			moved += s.Range.Width()
		}
	})
	return float64(moved) / float64(Size)
}

func sameTasks(a, b []Replica) bool {
	if len(a) != len(b) {
		return false
	}
	for _, r := range a {
		found := false
		for _, o := range b {
			if o.Task == r.Task {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// StampSince sets every replica's Since in next: a replica whose task held
// the same keys across the whole slice in prev, under the same incarnation,
// keeps the latest (maximum) Since it had over the prev slices that cover the
// new slice, so Since is the generation from which the task has held every key
// of the slice; any other replica gets next.Generation. Call it after a
// balancer produced next and before publishing.
func StampSince(prev, next *Assignment) {
	for i := range next.Slices {
		for k := range next.Slices[i].Replicas {
			next.Slices[i].Replicas[k].Since = next.Generation
		}
	}
	if prev == nil || len(prev.Slices) == 0 {
		return
	}
	// For each next slice, a replica is continuous only if every prev
	// segment overlapping the slice had the task; its Since is then the max
	// (latest) of those segments' Since values.
	type acc struct {
		since uint64
		ok    bool
	}
	state := make([]map[TaskID]*acc, len(next.Slices))
	Overlay(prev, next, func(s Segment) {
		if s.A < 0 || s.B < 0 {
			return
		}
		m := state[s.B]
		if m == nil {
			m = make(map[TaskID]*acc, len(next.Slices[s.B].Replicas))
			for _, r := range next.Slices[s.B].Replicas {
				m[r.Task] = &acc{ok: true}
			}
			state[s.B] = m
		}
		for id, st := range m {
			if !st.ok {
				continue
			}
			found := false
			for _, pr := range prev.Slices[s.A].Replicas {
				if pr.Task == id {
					found = true
					st.since = max(st.since, pr.Since)
					break
				}
			}
			st.ok = st.ok && found
		}
	})
	for i, m := range state {
		for k, r := range next.Slices[i].Replicas {
			if st := m[r.Task]; st != nil && st.ok && prev.Tasks[r.Task].Incarnation == next.Tasks[r.Task].Incarnation {
				next.Slices[i].Replicas[k].Since = st.since
			}
		}
	}
}

// checkReplicas verifies slice i's replicas are known tasks, each named once.
// Small sets (the norm) use a quadratic scan; a hostile wire message with
// many replicas on one slice gets a map instead.
func checkReplicas(i int, reps []Replica, tasks map[TaskID]Task) error {
	var seen map[TaskID]struct{}
	if len(reps) > 8 {
		seen = make(map[TaskID]struct{}, len(reps))
	}
	for j, r := range reps {
		if _, ok := tasks[r.Task]; !ok {
			return fmt.Errorf("%w: slice %d names unknown task %q", ErrInvalid, i, r.Task)
		}
		if seen != nil {
			if _, dup := seen[r.Task]; dup {
				return fmt.Errorf("%w: slice %d names task %q twice", ErrInvalid, i, r.Task)
			}
			seen[r.Task] = struct{}{}
			continue
		}
		for _, o := range reps[:j] {
			if o.Task == r.Task {
				return fmt.Errorf("%w: slice %d names task %q twice", ErrInvalid, i, r.Task)
			}
		}
	}
	return nil
}
