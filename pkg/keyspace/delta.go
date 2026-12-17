package keyspace

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// Errors of ApplyDelta besides ErrInvalid (a malformed delta, or a result
// that is not a valid assignment). Each means the delta must be discarded
// and the full assignment fetched instead.
var (
	// ErrDeltaBase: the delta was computed against another assignment
	// (another job, generation or digest) than the one it was applied to.
	ErrDeltaBase = errors.New("keyspace: delta does not apply to this assignment")
	// ErrDeltaDigest: applying the delta produced an assignment whose
	// digest is not the delta's.
	ErrDeltaDigest = errors.New("keyspace: assignment built from delta does not match its digest")
)

// NewDelta encodes target as its changes from base (docs/design/delta-watch.md):
// the target's header, the task table changes by task id, and the runs of
// base ranges replaced by target ranges. created_at, which the model does not
// carry, is left for the caller to copy from the target's wire Assignment. baseDigest and targetDigest must be
// base.Digest() and target.Digest() (callers usually hold them already); a
// wrong one makes every reader refuse the delta. base and target must be
// valid assignments of the same job, target at a higher generation, and
// every replica's Since at most target.Generation.
func NewDelta(base, target *Assignment, baseDigest, targetDigest Digest) (*sharedv1.AssignmentDelta, error) {
	switch {
	case base == nil || target == nil || len(base.Ranges) == 0 || len(target.Ranges) == 0:
		return nil, fmt.Errorf("%w: delta needs two non-empty assignments", ErrInvalid)
	case base.JobID != target.JobID:
		return nil, fmt.Errorf("%w: delta between jobs %q and %q", ErrInvalid, base.JobID, target.JobID)
	case target.Generation <= base.Generation:
		return nil, fmt.Errorf("%w: delta from generation %d to %d", ErrInvalid, base.Generation, target.Generation)
	}
	d := &sharedv1.AssignmentDelta{
		JobId:          target.JobID,
		BaseGeneration: base.Generation,
		BaseDigest:     baseDigest[:],
		Job:            &sharedv1.JobRef{Namespace: target.Namespace, Name: target.JobName},
		Generation:     target.Generation,
		Stats:          statsToProto(target.Stats),
		PublishId:      target.PublishID,
		MinReplicas:    uint32(max(target.MinReplicas, 0)),
		Leased:         target.Leased,
		Digest:         targetDigest[:],
	}
	for _, id := range sortedTaskIDs(base.Tasks) {
		if _, ok := target.Tasks[id]; !ok {
			d.RemovedTaskIds = append(d.RemovedTaskIds, string(id))
		}
	}
	ids := sortedTaskIDs(target.Tasks)
	index := make(map[TaskID]uint32, len(ids))
	for i, id := range ids {
		index[id] = uint32(i)
		t := target.Tasks[id]
		if old, ok := base.Tasks[id]; !ok || !sameWireTask(old, t) {
			d.UpsertedTasks = append(d.UpsertedTasks, &sharedv1.AssignedTask{TaskId: string(id), Incarnation: t.Incarnation, Address: t.Address, Zone: t.Zone})
		}
	}
	edits, err := rangeEdits(base, target, index)
	if err != nil {
		return nil, err
	}
	d.RangeEdits = edits
	return d, nil
}

// sameWireTask reports whether a and b are equal in every field the wire
// carries (Capacity is not).
func sameWireTask(a, b Task) bool {
	return a.ID == b.ID && a.Incarnation == b.Incarnation && a.Address == b.Address && a.Zone == b.Zone
}

// rangeEdits walks base and target in key order. Both partition the key
// space from 0, so at every step the two cursors start at the same key;
// identical ranges are kept, and from the first differing pair both sides
// advance until their ranges end at a common key again. Neighbouring
// differing runs merge into one edit.
func rangeEdits(base, target *Assignment, index map[TaskID]uint32) (*sharedv1.RangeEdits, error) {
	out := &sharedv1.RangeEdits{Ranges: &sharedv1.RangeTable{}}
	tbl := out.Ranges
	if target.Leased {
		tbl.ReplicaStates = []sharedv1.ReplicaState{}
	}
	nb, nt := len(base.Ranges), len(target.Ranges)
	i, j, kept := 0, 0, 0
	for i < nb && j < nt {
		if base.Ranges[i].Start != target.Ranges[j].Start {
			return nil, fmt.Errorf("%w: ranges out of step at %#x and %#x", ErrInvalid, base.Ranges[i].Start, target.Ranges[j].Start)
		}
		if base.Range(i).End == target.Range(j).End && slices.Equal(base.Ranges[i].Replicas, target.Ranges[j].Replicas) {
			i, j, kept = i+1, j+1, kept+1
			continue
		}
		i0, j0 := i, j
		bEnd, tEnd := base.Range(i).End, target.Range(j).End
		for bEnd != tEnd {
			if bEnd < tEnd {
				i++
				bEnd = base.Range(i).End
			} else {
				j++
				tEnd = target.Range(j).End
			}
		}
		i, j = i+1, j+1
		// A run right after the previous one extends that edit, so its
		// first range is not an edit's first.
		extend := len(out.Keep) > 0 && kept == 0
		if err := addRanges(tbl, target, j0, j, !extend, index); err != nil {
			return nil, err
		}
		if n := len(out.Keep); extend {
			out.Remove[n-1] += uint32(i - i0)
			out.Add[n-1] += uint32(j - j0)
		} else {
			out.Keep = append(out.Keep, uint32(kept))
			out.Remove = append(out.Remove, uint32(i-i0))
			out.Add = append(out.Add, uint32(j-j0))
		}
		kept = 0
	}
	if i != nb || j != nt {
		return nil, fmt.Errorf("%w: ranges do not both end at the end of the key space", ErrInvalid)
	}
	return out, nil
}

// addRanges appends target ranges [from, to) to tbl. When first, they begin
// an edit and the first one's start delta is 0 (it starts where the replaced
// run starts); otherwise every start is relative to the previous range.
func addRanges(tbl *sharedv1.RangeTable, target *Assignment, from, to int, first bool, index map[TaskID]uint32) error {
	for k := from; k < to; k++ {
		r := target.Ranges[k]
		if k == from && first {
			tbl.StartDeltas = append(tbl.StartDeltas, 0)
		} else {
			tbl.StartDeltas = append(tbl.StartDeltas, r.Start-target.Ranges[k-1].Start)
		}
		tbl.ReplicaCounts = append(tbl.ReplicaCounts, uint32(len(r.Replicas)))
		for _, rep := range r.Replicas {
			ti, ok := index[rep.Task]
			if !ok {
				return fmt.Errorf("%w: range %d names unknown task %q", ErrInvalid, k, rep.Task)
			}
			if rep.Since > target.Generation {
				return fmt.Errorf("%w: range %d task %q since generation %d is after the assignment's %d", ErrInvalid, k, rep.Task, rep.Since, target.Generation)
			}
			tbl.ReplicaTasks = append(tbl.ReplicaTasks, ti)
			tbl.ReplicaSince = append(tbl.ReplicaSince, target.Generation-rep.Since)
			if target.Leased {
				tbl.ReplicaStates = append(tbl.ReplicaStates, stateToProto[rep.State])
			}
		}
	}
	return nil
}

// MaxDeltaPath bounds how many deltas ApplyDeltaPath applies in one go, and
// how many a watcher buffers while a path arrives: twice the 8 the
// distributor's chain holds.
const MaxDeltaPath = 16

// ApplyDelta builds the assignment d describes from base, whose digest the
// caller holds as baseDigest. It refuses (ErrDeltaBase) a delta computed
// against anything else — another job, generation or digest — and every
// malformed one (ErrInvalid): counts and indexes are checked against base and
// against the delta's own columns before use, so a corrupt or hostile delta
// is an error, never a panic or an unbounded allocation. The result must be a
// valid assignment whose digest is d.digest (ErrDeltaDigest otherwise); it is
// returned with that digest. Unchanged ranges share their replica slices with
// base, which, like every published Assignment, must not be modified.
func ApplyDelta(base *Assignment, baseDigest Digest, d *sharedv1.AssignmentDelta) (*Assignment, Digest, error) {
	return ApplyDeltaPath(base, baseDigest, []*sharedv1.AssignmentDelta{d})
}

// ApplyDeltaPath applies deltas in order, each to the result of the one
// before, and verifies only the end: it is ApplyDelta for a watcher several
// generations behind, which installs one assignment instead of each one in
// between. The first delta must be computed against base (ErrDeltaBase
// otherwise); each later one must continue the one before it — same job,
// based on its generation and on the digest it claims (ErrInvalid
// otherwise). The intermediate results are not digested, so a delta that
// lies about its digest can only make the path fail: the end is checked
// against the last delta's digest, which covers the whole assignment, so
// whatever is returned is exactly the assignment that digest names.
func ApplyDeltaPath(base *Assignment, baseDigest Digest, path []*sharedv1.AssignmentDelta) (*Assignment, Digest, error) {
	var zero Digest
	switch {
	case len(path) == 0 || len(path) > MaxDeltaPath:
		return nil, zero, fmt.Errorf("%w: a path of %d deltas", ErrInvalid, len(path))
	case base == nil:
		return nil, zero, fmt.Errorf("%w: no base assignment", ErrDeltaBase)
	}
	cur, curDigest := base, baseDigest[:]
	for i, d := range path {
		switch {
		case d == nil:
			return nil, zero, fmt.Errorf("%w: nil delta", ErrInvalid)
		case d.GetJobId() != cur.JobID || d.GetBaseGeneration() != cur.Generation || !bytes.Equal(d.GetBaseDigest(), curDigest):
			err := ErrDeltaBase
			if i > 0 {
				// The server's own path does not hold together.
				err = ErrInvalid
			}
			return nil, zero, fmt.Errorf("%w: delta %d is from job %q generation %d, held job %q generation %d", err,
				i, d.GetJobId(), d.GetBaseGeneration(), cur.JobID, cur.Generation)
		case len(d.GetDigest()) != len(zero):
			return nil, zero, fmt.Errorf("%w: delta digest of %d bytes", ErrInvalid, len(d.GetDigest()))
		}
		next, err := buildFromDelta(cur, d)
		if err != nil {
			return nil, zero, err
		}
		cur, curDigest = next, d.GetDigest()
	}
	got := cur.Digest()
	if !bytes.Equal(got[:], curDigest) {
		return nil, zero, fmt.Errorf("%w (generation %d)", ErrDeltaDigest, cur.Generation)
	}
	return cur, got, nil
}

// buildFromDelta builds the assignment d describes from base without
// checking that d was computed against base or that the result has d's
// digest (ApplyDeltaPath does both). It never returns an invalid assignment:
// the added ranges are validated as they are built, a kept range may not name
// a task d removes, and a change of Leased (which changes what states are
// valid) validates everything.
func buildFromDelta(base *Assignment, d *sharedv1.AssignmentDelta) (*Assignment, error) {
	if d.GetGeneration() <= base.Generation {
		return nil, fmt.Errorf("%w: delta to generation %d does not advance %d", ErrInvalid, d.GetGeneration(), base.Generation)
	}
	tasks, ids, err := applyTaskEdits(base.Tasks, d)
	if err != nil {
		return nil, err
	}
	leased := d.GetLeased()
	ranges, err := applyRangeEdits(base.Ranges, d.GetRangeEdits(), ids, tasks, d.GetGeneration(), leased)
	if err != nil {
		return nil, err
	}
	a := &Assignment{
		JobID:       d.GetJobId(),
		Namespace:   d.GetJob().GetNamespace(),
		JobName:     d.GetJob().GetName(),
		Generation:  d.GetGeneration(),
		Leased:      leased,
		PublishID:   d.GetPublishId(),
		MinReplicas: int(d.GetMinReplicas()),
		Tasks:       tasks,
		Ranges:      ranges,
		Stats:       statsFromProto(d.GetStats()),
	}
	if leased != base.Leased {
		if err := a.Validate(); err != nil {
			return nil, err
		}
		return a, nil
	}
	if len(d.GetRemovedTaskIds()) > 0 {
		if err := noRemovedTasks(a.Ranges, tasks); err != nil {
			return nil, err
		}
	}
	return a, nil
}

// noRemovedTasks checks that every replica names a task of tasks. Kept ranges
// were valid in the base, so it only needs running when tasks were removed.
func noRemovedTasks(ranges []RangeAssignment, tasks map[TaskID]Task) error {
	var prev TaskID
	for i, r := range ranges {
		for _, rep := range r.Replicas {
			if rep.Task == prev {
				continue
			}
			if _, ok := tasks[rep.Task]; !ok {
				return fmt.Errorf("%w: range %d names task %q, which the delta removed", ErrInvalid, i, rep.Task)
			}
			prev = rep.Task
		}
	}
	return nil
}

// applyTaskEdits returns base's task table with d's removals and upserts,
// and its ids sorted: the table a delta's replica_tasks index.
func applyTaskEdits(base map[TaskID]Task, d *sharedv1.AssignmentDelta) (map[TaskID]Task, []TaskID, error) {
	removed, upserted := d.GetRemovedTaskIds(), d.GetUpsertedTasks()
	if len(removed) > len(base) || len(upserted) > MaxWireRanges {
		return nil, nil, fmt.Errorf("%w: delta removes %d of %d tasks and upserts %d", ErrInvalid, len(removed), len(base), len(upserted))
	}
	tasks := make(map[TaskID]Task, len(base)+len(upserted)-len(removed))
	for id, t := range base {
		tasks[id] = Task{ID: t.ID, Incarnation: t.Incarnation, Address: t.Address, Zone: t.Zone}
	}
	seen := make(map[TaskID]bool, len(removed)+len(upserted))
	for _, id := range removed {
		if _, ok := tasks[TaskID(id)]; !ok {
			return nil, nil, fmt.Errorf("%w: delta removes task %q, which the base does not have", ErrInvalid, id)
		}
		delete(tasks, TaskID(id))
		seen[TaskID(id)] = true
	}
	for i, t := range upserted {
		id := TaskID(t.GetTaskId())
		if id == "" {
			return nil, nil, fmt.Errorf("%w: upserted task %d has an empty id", ErrInvalid, i)
		}
		if seen[id] {
			return nil, nil, fmt.Errorf("%w: delta names task %q twice", ErrInvalid, id)
		}
		seen[id] = true
		tasks[id] = Task{ID: id, Incarnation: t.GetIncarnation(), Address: t.GetAddress(), Zone: t.GetZone()}
	}
	return tasks, sortedTaskIDs(tasks), nil
}

// checkEditShape checks the edits' counts against base and the added-range
// table before anything is allocated, in uint64 so that no wire value can
// wrap a comparison (an int is 32 bits on some platforms): the result's
// range count, and that the replica counts are each between 1 and the
// number of tasks and add up to exactly the replica columns' length.
func checkEditShape(nbase int, keep, remove, add, counts []uint32, nreps, ntasks int) (size int, err error) {
	n := uint64(len(counts))
	var used, added uint64
	total := uint64(nbase)
	for i := range keep {
		k, r, a := uint64(keep[i]), uint64(remove[i]), uint64(add[i])
		if r == 0 || a == 0 || k > uint64(nbase)-used || r > uint64(nbase)-used-k || a > n-added {
			return 0, fmt.Errorf("%w: edit %d (keep %d, remove %d, add %d) does not fit %d base and %d added ranges", ErrInvalid, i, k, r, a, nbase, n)
		}
		used, added, total = used+k+r, added+a, total-r+a
	}
	if added != n {
		return 0, fmt.Errorf("%w: edits add %d ranges but the table has %d", ErrInvalid, added, n)
	}
	if total > MaxWireRanges {
		return 0, fmt.Errorf("%w: %d ranges exceeds the limit of %d", ErrInvalid, total, MaxWireRanges)
	}
	var sum uint64
	for k, c := range counts {
		if c == 0 || uint64(c) > uint64(ntasks) {
			return 0, fmt.Errorf("%w: added range %d has %d replicas, of %d tasks", ErrInvalid, k, c, ntasks)
		}
		sum += uint64(c)
	}
	if sum != uint64(nreps) {
		return 0, fmt.Errorf("%w: added ranges claim %d replicas but the table has %d", ErrInvalid, sum, nreps)
	}
	return int(total), nil
}

// applyRangeEdits builds the target's ranges from base's and the edits,
// validating each added range like Validate does (tasks is the target's
// table).
func applyRangeEdits(base []RangeAssignment, e *sharedv1.RangeEdits, ids []TaskID, tasks map[TaskID]Task, gen uint64, leased bool) ([]RangeAssignment, error) {
	keep, remove, add := e.GetKeep(), e.GetRemove(), e.GetAdd()
	if len(remove) != len(keep) || len(add) != len(keep) {
		return nil, fmt.Errorf("%w: %d keep, %d remove and %d add counts", ErrInvalid, len(keep), len(remove), len(add))
	}
	tbl := e.GetRanges()
	starts, counts := tbl.GetStartDeltas(), tbl.GetReplicaCounts()
	reps, since, states := tbl.GetReplicaTasks(), tbl.GetReplicaSince(), tbl.GetReplicaStates()
	n := len(starts)
	switch {
	case n > MaxWireRanges:
		return nil, fmt.Errorf("%w: %d added ranges exceeds the limit of %d", ErrInvalid, n, MaxWireRanges)
	case len(counts) != n:
		return nil, fmt.Errorf("%w: %d start deltas but %d replica counts", ErrInvalid, n, len(counts))
	case len(since) != len(reps):
		return nil, fmt.Errorf("%w: %d replica tasks but %d replica since values", ErrInvalid, len(reps), len(since))
	case leased && len(states) != len(reps):
		return nil, fmt.Errorf("%w: leased delta with %d replica tasks but %d replica states", ErrInvalid, len(reps), len(states))
	case !leased && len(states) != 0:
		return nil, fmt.Errorf("%w: replica states in a delta that is not leased", ErrInvalid)
	}
	// Every count is checked before anything is allocated, so the
	// allocations below are bounded by base and by the replica columns
	// the delta actually carries, never by a count it merely claims.
	size, err := checkEditShape(len(base), keep, remove, add, counts, len(reps), len(ids))
	if err != nil {
		return nil, err
	}

	out := make([]RangeAssignment, 0, size)
	backing := make([]Replica, len(reps))
	bi, k, ri := 0, 0, 0
	for i := range keep {
		out = append(out, base[bi:bi+int(keep[i])]...)
		bi += int(keep[i])
		start := base[bi].Start
		bi += int(remove[i])
		end := Size
		if bi < len(base) {
			end = base[bi].Start
		}
		for j := 0; j < int(add[i]); j, k = j+1, k+1 {
			if j == 0 && starts[k] != 0 {
				return nil, fmt.Errorf("%w: edit %d first start delta %d is not 0", ErrInvalid, i, starts[k])
			}
			if j > 0 {
				if starts[k] == 0 || starts[k] >= end-start {
					return nil, fmt.Errorf("%w: edit %d range %d start delta %d out of range", ErrInvalid, i, j, starts[k])
				}
				start += starts[k]
			}
			// The counts add up to len(reps) (checkEditShape).
			cnt := int(counts[k])
			rs := backing[ri : ri+cnt : ri+cnt]
			for x := range rs {
				ti, age := reps[ri], since[ri]
				if uint64(ti) >= uint64(len(ids)) {
					return nil, fmt.Errorf("%w: added range %d replica %d task index %d out of range", ErrInvalid, k, x, ti)
				}
				if age > gen {
					return nil, fmt.Errorf("%w: added range %d replica %d since age %d exceeds generation %d", ErrInvalid, k, x, age, gen)
				}
				rs[x] = Replica{Task: ids[ti], Since: gen - age}
				if leased {
					ws, ok := stateFromProto[states[ri]]
					if !ok || !ws.leased {
						return nil, fmt.Errorf("%w: added replica %d has state %v in a leased delta", ErrInvalid, ri, states[ri])
					}
					rs[x].State = ws.state
				}
				ri++
			}
			if err := checkReplicas(len(out), rs, tasks); err != nil {
				return nil, err
			}
			if err := checkStates(len(out), rs, leased); err != nil {
				return nil, err
			}
			out = append(out, RangeAssignment{Start: start, Replicas: rs})
		}
	}
	out = append(out, base[bi:]...)
	return out, nil
}

func statsToProto(s Stats) *sharedv1.AssignmentStats {
	return &sharedv1.AssignmentStats{
		Imbalance:         s.Imbalance,
		MeasuredImbalance: s.MeasuredImbalance,
		KeyChurn:          s.KeyChurn,
		TotalLoad:         s.TotalLoad,
		RangeCount:        uint32(s.RangeCount),
		TaskCount:         uint32(s.TaskCount),
		Balancer:          s.Balancer,
		Reason:            s.Reason,
	}
}

func statsFromProto(st *sharedv1.AssignmentStats) Stats {
	if st == nil {
		return Stats{}
	}
	return Stats{
		Imbalance:         st.GetImbalance(),
		MeasuredImbalance: st.GetMeasuredImbalance(),
		KeyChurn:          st.GetKeyChurn(),
		TotalLoad:         st.GetTotalLoad(),
		RangeCount:        int(st.GetRangeCount()),
		TaskCount:         int(st.GetTaskCount()),
		Balancer:          st.GetBalancer(),
		Reason:            st.GetReason(),
	}
}
