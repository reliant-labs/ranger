package keyspace

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"math"
	"slices"
)

// Digest identifies an assignment's content: SHA-256 over its canonical
// encoding. Two assignments have the same digest exactly when everything a
// reader can see of them is equal, so a digest — unlike (job id, generation),
// which a restored history can reuse for other content, or publish id, which
// EVENTUAL jobs leave empty — names one assignment. Delta-encoded watch
// streams use it to apply a delta only to the base it was computed against,
// and to check that applying it produced the server's assignment
// (docs/design/delta-watch.md).
type Digest [sha256.Size]byte

// digestDomain prefixes the canonical encoding; a different encoding gets a
// different prefix, so digests of two versions can never be confused.
const digestDomain = "ranger-assignment-digest/v1"

// Digest returns a's digest. It covers the job (id, namespace, name), the
// generation, Leased, PublishID, MinReplicas, Stats, every task (ID,
// Incarnation, Address, Zone; sorted by ID) and every range (Start, then each
// replica's Task, Since and State, in order). Task.Capacity, which is not on
// the wire, is not covered. a should be valid; Digest never fails, and a
// replica naming a task a does not list is encoded by its id.
//
// Its cost is one pass over the ranges, about 15ms for 150,000.
func (a *Assignment) Digest() Digest {
	d, _ := a.digest(false)
	return d
}

// digest computes the digest; with strict, a replica naming a task a does
// not list is an error instead (the check ApplyDelta needs on the ranges it
// kept, made in the same pass).
func (a *Assignment) digest(strict bool) (Digest, error) {
	e := digester{h: sha256.New(), buf: make([]byte, 0, 32<<10)}
	e.str(digestDomain)
	e.str(a.JobID)
	e.str(a.Namespace)
	e.str(a.JobName)
	e.uint(a.Generation)
	e.bool(a.Leased)
	e.str(a.PublishID)
	e.int(int64(a.MinReplicas))
	st := a.Stats
	for _, f := range []float64{st.Imbalance, st.MeasuredImbalance, st.KeyChurn, st.TotalLoad} {
		e.uint(math.Float64bits(f))
	}
	e.int(int64(st.RangeCount))
	e.int(int64(st.TaskCount))
	e.str(st.Balancer)
	e.str(st.Reason)

	ids := sortedTaskIDs(a.Tasks)
	index := make(map[TaskID]uint64, len(ids))
	e.uint(uint64(len(ids)))
	for i, id := range ids {
		t := a.Tasks[id]
		index[id] = uint64(i)
		e.str(string(id))
		e.str(t.Incarnation)
		e.str(t.Address)
		e.str(t.Zone)
	}
	e.uint(uint64(len(a.Ranges)))
	var prev TaskID
	var prevIdx uint64
	for _, r := range a.Ranges {
		e.uint(r.Start)
		e.uint(uint64(len(r.Replicas)))
		for _, rep := range r.Replicas {
			// Consecutive replicas often name the same task (a task's
			// neighbouring ranges); skip the map lookup then.
			ti, ok := prevIdx, rep.Task == prev && prev != ""
			if !ok {
				ti, ok = index[rep.Task]
			}
			if ok {
				prev, prevIdx = rep.Task, ti
				e.uint(ti << 1)
			} else if strict {
				return Digest{}, fmt.Errorf("%w: a range names unknown task %q", ErrInvalid, rep.Task)
			} else {
				// Not in Tasks (an invalid assignment): by id, tagged so it
				// cannot collide with an index.
				e.uint(1)
				e.str(string(rep.Task))
			}
			e.uint(rep.Since)
			e.uint(uint64(rep.State))
		}
	}
	return e.sum(), nil
}

// sortedTaskIDs returns the keys of tasks in ascending order: the task
// table order of ToProto, the digest and a delta's task indexes.
func sortedTaskIDs(tasks map[TaskID]Task) []TaskID {
	ids := make([]TaskID, 0, len(tasks))
	for id := range tasks {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// digester writes the canonical encoding — uvarints, and strings as a
// uvarint length then the bytes — through a buffer into the hash.
type digester struct {
	h   hash.Hash
	buf []byte
}

func (e *digester) flush() {
	e.h.Write(e.buf)
	e.buf = e.buf[:0]
}

func (e *digester) room(n int) {
	if len(e.buf)+n > cap(e.buf) {
		e.flush()
	}
}

func (e *digester) uint(v uint64) {
	e.room(binary.MaxVarintLen64)
	e.buf = binary.AppendUvarint(e.buf, v)
}

func (e *digester) int(v int64) { e.uint(uint64(v)) }

func (e *digester) bool(b bool) {
	if b {
		e.uint(1)
	} else {
		e.uint(0)
	}
}

func (e *digester) str(s string) {
	e.uint(uint64(len(s)))
	if len(s) > cap(e.buf)/2 {
		e.flush()
		e.h.Write([]byte(s))
		return
	}
	e.room(len(s))
	e.buf = append(e.buf, s...)
}

func (e *digester) sum() Digest {
	e.flush()
	var d Digest
	e.h.Sum(d[:0])
	return d
}
