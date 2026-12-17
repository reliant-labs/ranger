package keyspace

import "slices"

// Facts are what Reconcile needs to know about a task of a LEASED job,
// beyond the two assignments. The control plane answers them from the task's
// row with ages measured by the database's clock (pkg/lease.Facts); the
// simulator and tests answer them directly. See
// docs/design/leased-consistency.md, "Fences and release".
type Facts interface {
	// Dead: no grant the task (any process under its ID) ever received is
	// still valid. Its row is gone or its last heartbeat is older than a
	// lease plus slack.
	Dead(TaskID) bool
	// Released: no grant that could cover a generation below the task's
	// fence is still valid, so a replica the task held before the fence rose
	// is no longer served. Meaningful for a task whose fence was raised when
	// the replica left the active state; implied by Dead.
	Released(TaskID) bool
	// Cleared: no earlier process under the task's ID (a replaced
	// incarnation) can still hold a grant.
	Cleared(TaskID) bool
}

// ReconcileResult is what Reconcile decided.
type ReconcileResult struct {
	// Next is the next assignment (Leased, at the generation passed in).
	Next *Assignment
	// Revoked lists, once each and sorted, the tasks with at least one
	// replica that is newly revoking in Next. Their lease fence must be
	// raised to Next.Generation in the transaction that publishes Next.
	Revoked []TaskID
	// DroppedDead lists, once each and sorted, the tasks Next drops from an
	// active replica because they were judged dead. Death can be undone (a
	// silent task comes back), so the publishing transaction must re-check
	// it under the task's row lock.
	DroppedDead []TaskID
	// Released lists, once each and sorted, the tasks Next drops from a
	// revoking or pending replica because they had released it.
	Released []TaskID
	// Promoted counts the replicas that became active in Next from another
	// state, or were added active.
	Promoted int
	// InFlight reports whether Next has a replica that is not active: a
	// handoff is still in progress.
	InFlight bool
}

// Reconcile turns prev, the latest published assignment of a LEASED job (nil
// before the first), and target, the assignment the balancer wants (every
// replica active; states in it are ignored), into the next generation gen:
// replicas leave through StateRevoking until released, and arrive through
// StatePending until no replica is revoking and they are cleared. The rules,
// per segment of Overlay(prev, target), are those of
// docs/design/leased-consistency.md, "Two-phase moves":
//
//   - a task in target that is active in prev under the same incarnation
//     stays active, keeping its Since;
//   - a task active in prev and absent from target is dropped if dead,
//     otherwise becomes revoking;
//   - a task revoking or pending in prev and absent from target is dropped
//     if released, otherwise becomes (or stays) revoking;
//   - any other task in target (absent from prev, pending, revoking and
//     wanted back, or active under a replaced incarnation) becomes active,
//     with Since = gen, iff no replica of the segment remains revoking and
//     the task is cleared; otherwise it is pending.
//
// Adjacent segments of one target range whose replica lists come out equal
// are merged (Since is the latest of the parts, so it holds for every key;
// a Handle taken on the older part then reports Continuous false — spurious,
// never unsafe).
// Next takes target's identity, task table and stats, plus prev's task
// entries for tasks kept only as revoking. Neither input is modified.
//
// The bound it keeps: a task that may still serve a key (active, or
// revoking or pending and not released) leaves a segment only once released
// or dead, and a task is promoted only when no revoking replica remains, at
// which point every task that may serve is in target, which has at most
// max_replicas replicas per range.
func Reconcile(prev, target *Assignment, gen uint64, facts Facts) ReconcileResult {
	next := &Assignment{
		JobID: target.JobID, Namespace: target.Namespace, JobName: target.JobName,
		Generation: gen, Leased: true, MinReplicas: target.MinReplicas, Stats: target.Stats,
		Tasks: make(map[TaskID]Task, len(target.Tasks)),
	}
	for id, t := range target.Tasks {
		next.Tasks[id] = t
	}
	var (
		res                     = ReconcileResult{Next: next}
		revoked, dead, released = map[TaskID]bool{}, map[TaskID]bool{}, map[TaskID]bool{}
		lastB                   = -1
	)
	replaced := func(id TaskID) bool {
		if prev == nil {
			return false
		}
		pt, inPrev := prev.Tasks[id]
		tt, inTarget := target.Tasks[id]
		return inPrev && inTarget && pt.Incarnation != tt.Incarnation
	}
	Overlay(prev, target, func(seg Segment) {
		var pr []Replica
		if seg.A >= 0 {
			pr = prev.Ranges[seg.A].Replicas
		}
		tr := target.Ranges[seg.B].Replicas
		out := make([]Replica, 0, len(tr)+len(pr))

		// Leavers first: whether any replica remains revoking decides the
		// promotions below.
		var leaving []Replica
		for _, p := range pr {
			if hasReplica(tr, p.Task) {
				continue
			}
			switch {
			case p.State == StateActive && facts.Dead(p.Task):
				dead[p.Task] = true
			case p.State == StateActive:
				revoked[p.Task] = true
				leaving = append(leaving, Replica{Task: p.Task, Since: gen, State: StateRevoking})
			case facts.Released(p.Task):
				released[p.Task] = true
			default:
				if p.State != StateRevoking {
					revoked[p.Task] = true
				}
				leaving = append(leaving, Replica{Task: p.Task, Since: gen, State: StateRevoking})
			}
		}
		for _, t := range tr {
			p, inPrev := findReplica(pr, t.Task)
			switch {
			case inPrev && p.State == StateActive && !replaced(t.Task):
				out = append(out, Replica{Task: t.Task, Since: p.Since, State: StateActive})
			case len(leaving) == 0 && facts.Cleared(t.Task):
				out = append(out, Replica{Task: t.Task, Since: gen, State: StateActive})
				res.Promoted++
			default:
				out = append(out, Replica{Task: t.Task, Since: gen, State: StatePending})
			}
		}
		out = append(out, leaving...)
		for _, r := range out {
			if r.State != StateActive {
				res.InFlight = true
			}
			if _, ok := next.Tasks[r.Task]; !ok {
				next.Tasks[r.Task] = prev.Tasks[r.Task]
			}
		}

		if n := len(next.Ranges); n > 0 && seg.B == lastB && sameReplicas(next.Ranges[n-1].Replicas, out) {
			last := next.Ranges[n-1].Replicas
			for i := range last {
				last[i].Since = max(last[i].Since, out[i].Since)
			}
		} else {
			next.Ranges = append(next.Ranges, RangeAssignment{Start: seg.Range.Start, Replicas: out})
		}
		lastB = seg.B
	})
	res.Revoked, res.DroppedDead, res.Released = sortedIDs(revoked), sortedIDs(dead), sortedIDs(released)
	return res
}

// Target is the view of a LEASED assignment the balancer works from:
// revoking replicas removed and pending ones treated as owners, every state
// active, Leased cleared. Every range keeps a replica (Validate guarantees one
// that is not revoking). nil for nil.
func Target(a *Assignment) *Assignment {
	if a == nil {
		return nil
	}
	t := a.Clone()
	t.Leased = false
	for i := range t.Ranges {
		reps := t.Ranges[i].Replicas[:0]
		for _, r := range t.Ranges[i].Replicas {
			if r.State == StateRevoking {
				continue
			}
			r.State = StateActive
			reps = append(reps, r)
		}
		t.Ranges[i].Replicas = reps
	}
	return t
}

// InFlight reports whether a has a replica that is not active.
func InFlight(a *Assignment) bool {
	if a == nil {
		return false
	}
	for _, s := range a.Ranges {
		for _, r := range s.Replicas {
			if r.State != StateActive {
				return true
			}
		}
	}
	return false
}

// Equivalent reports whether a and b would be indistinguishable to clients
// apart from generation, stats and Since: the same mode, range starts,
// replicas in the same order with the same states, and the same identity
// (incarnation, address, zone) for every task either refers to.
func Equivalent(a, b *Assignment) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Leased != b.Leased || len(a.Ranges) != len(b.Ranges) || len(a.Tasks) != len(b.Tasks) {
		return false
	}
	for i := range a.Ranges {
		if a.Ranges[i].Start != b.Ranges[i].Start || !sameReplicas(a.Ranges[i].Replicas, b.Ranges[i].Replicas) {
			return false
		}
	}
	for id, at := range a.Tasks {
		bt, ok := b.Tasks[id]
		if !ok || at.Incarnation != bt.Incarnation || at.Address != bt.Address || at.Zone != bt.Zone {
			return false
		}
	}
	return true
}

// sameReplicas reports whether a and b name the same tasks in the same order
// with the same states.
func sameReplicas(a, b []Replica) bool {
	return slices.EqualFunc(a, b, func(x, y Replica) bool { return x.Task == y.Task && x.State == y.State })
}

func hasReplica(reps []Replica, id TaskID) bool {
	_, ok := findReplica(reps, id)
	return ok
}

func findReplica(reps []Replica, id TaskID) (Replica, bool) {
	for _, r := range reps {
		if r.Task == id {
			return r, true
		}
	}
	return Replica{}, false
}

func sortedIDs(m map[TaskID]bool) []TaskID {
	if len(m) == 0 {
		return nil
	}
	out := make([]TaskID, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// PinInFlight post-processes a balancer's target for a LEASED job so that
// moves never pile up on one range while the rest of the job keeps
// rebalancing (design fix 17a). prev is the published assignment; target is
// the balancer's proposal (every replica active); current maps each
// eligible task to its current descriptor.
//
// A range of prev is pinned when it has a replica that is not active, or an
// active replica of a task that has a revoking replica anywhere in prev (so
// a slow-to-release task is not revoked again for load, which would push
// its fence snapshot forward). Over a pinned range the result keeps prev's
// non-revoking replicas — as long as every one of them is still eligible;
// otherwise membership repair wins and the target's replicas are used.
// Elsewhere the target stands. Adjacent segments of one target range with
// equal replicas are merged. The result is a target (every replica active, not Leased) whose
// task table is the target's plus current descriptors of pinned tasks. A nil
// prev, or one with nothing in flight, returns target unchanged.
func PinInFlight(prev, target *Assignment, current map[TaskID]Task) *Assignment {
	if prev == nil || target == nil || !InFlight(prev) {
		return target
	}
	revoking := map[TaskID]bool{}
	for _, r := range prev.Ranges {
		for _, rep := range r.Replicas {
			if rep.State == StateRevoking {
				revoking[rep.Task] = true
			}
		}
	}
	pinned := make([]bool, len(prev.Ranges))
	for i, r := range prev.Ranges {
		for _, rep := range r.Replicas {
			if rep.State != StateActive || revoking[rep.Task] {
				pinned[i] = true
				break
			}
		}
	}
	out := &Assignment{JobID: target.JobID, Namespace: target.Namespace, JobName: target.JobName,
		Generation: target.Generation, MinReplicas: target.MinReplicas, Stats: target.Stats, Tasks: make(map[TaskID]Task, len(target.Tasks))}
	for id, t := range target.Tasks {
		out.Tasks[id] = t
	}
	lastB := -1
	Overlay(prev, target, func(seg Segment) {
		reps := target.Ranges[seg.B].Replicas
		if pinned[seg.A] {
			keep := make([]Replica, 0, len(prev.Ranges[seg.A].Replicas))
			ok := true
			for _, rep := range prev.Ranges[seg.A].Replicas {
				if rep.State == StateRevoking {
					continue
				}
				t, eligible := current[rep.Task]
				if !eligible {
					ok = false
					break
				}
				out.Tasks[rep.Task] = t
				keep = append(keep, Replica{Task: rep.Task, Since: rep.Since})
			}
			if ok && len(keep) > 0 {
				reps = keep
			}
		}
		cp := make([]Replica, len(reps))
		for i, r := range reps {
			cp[i] = Replica{Task: r.Task, Since: r.Since}
		}
		// Merge within one target range only, keeping the balancer's own
		// range boundaries elsewhere.
		if n := len(out.Ranges); n > 0 && seg.B == lastB && sameReplicas(out.Ranges[n-1].Replicas, cp) {
			return
		}
		out.Ranges = append(out.Ranges, RangeAssignment{Start: seg.Range.Start, Replicas: cp})
		lastB = seg.B
	})
	return out
}
