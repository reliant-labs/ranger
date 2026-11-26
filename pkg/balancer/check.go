package balancer

import (
	"fmt"
	"math"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// CheckResult verifies the contract every balancer owes its caller, for the
// Result res produced from in:
//
//   - the assignment is valid (covers the key space, no empty ranges, no
//     duplicate replicas);
//   - no range references a task that is not in in.Tasks, and the
//     assignment's Tasks map is exactly the referenced tasks, as given;
//   - every range has between min(MinReplicas, n) and min(MaxReplicas, n)
//     replicas, n being the number of tasks;
//   - a Result that is not Changed is the previous assignment.
//
// Tests and the simulator use it; a third-party balancer can too.
func CheckResult(in Input, res Result) error {
	a := res.Assignment
	if a == nil {
		return fmt.Errorf("balancer: nil assignment")
	}
	if err := a.Validate(); err != nil {
		return err
	}
	eligible := make(map[keyspace.TaskID]keyspace.Task, len(in.Tasks))
	for _, t := range in.Tasks {
		eligible[t.ID] = t
	}
	lo, hi := ReplicaBounds(in)
	used := make(map[keyspace.TaskID]struct{})
	for i, s := range a.Ranges {
		if len(s.Replicas) < lo || len(s.Replicas) > hi {
			return fmt.Errorf("balancer: range %d has %d replicas, want [%d, %d]", i, len(s.Replicas), lo, hi)
		}
		for _, r := range s.Replicas {
			if _, ok := eligible[r.Task]; !ok {
				return fmt.Errorf("balancer: range %d names task %q, which is not eligible", i, r.Task)
			}
			used[r.Task] = struct{}{}
		}
	}
	if len(a.Tasks) != len(used) {
		return fmt.Errorf("balancer: Tasks has %d entries but ranges reference %d tasks", len(a.Tasks), len(used))
	}
	for id, t := range a.Tasks {
		if _, ok := used[id]; !ok {
			return fmt.Errorf("balancer: Tasks lists %q, which no range references", id)
		}
		if !sameTask(t, eligible[id]) {
			return fmt.Errorf("balancer: Tasks[%q] = %+v, differs from the input task %+v", id, t, eligible[id])
		}
	}
	if !res.Changed && in.Previous != nil && !SameAssignment(in.Previous, a) {
		return fmt.Errorf("balancer: Changed is false but the assignment differs from the previous one")
	}
	return nil
}

// sameTask is task equality that treats a NaN capacity as equal to itself
// (a plain != would reject every NaN-capacity task a balancer passed through
// unchanged).
func sameTask(a, b keyspace.Task) bool {
	return a.ID == b.ID && a.Incarnation == b.Incarnation && a.Address == b.Address && a.Zone == b.Zone &&
		math.Float64bits(a.Capacity) == math.Float64bits(b.Capacity)
}
