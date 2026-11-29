package rangertest

import "github.com/reliant-labs/ranger/pkg/keyspace"

// Task returns a keyspace.Task with a deterministic address ("<id>:80") and
// incarnation ("inc-<id>").
func Task(id string) keyspace.Task {
	return keyspace.Task{ID: keyspace.TaskID(id), Incarnation: "inc-" + id, Address: id + ":80"}
}

// Rep returns a replica of task id continuously held since generation since.
func Rep(id string, since uint64) keyspace.Replica {
	return keyspace.Replica{Task: keyspace.TaskID(id), Since: since}
}

// RangeAssignment returns a range starting at start served by replicas.
func RangeAssignment(start uint64, replicas ...keyspace.Replica) keyspace.RangeAssignment {
	return keyspace.RangeAssignment{Start: start, Replicas: replicas}
}

// Assignment builds an assignment at generation gen over the given tasks
// (looked up by ID from every replica; their Task values come from Task) and
// ranges. It does not validate: tests may want invalid ones.
func Assignment(gen uint64, ranges ...keyspace.RangeAssignment) *keyspace.Assignment {
	a := &keyspace.Assignment{
		JobID:      "job-1",
		Namespace:  "test",
		JobName:    "job",
		Generation: gen,
		Tasks:      map[keyspace.TaskID]keyspace.Task{},
		Ranges:     ranges,
	}
	for _, s := range ranges {
		for _, r := range s.Replicas {
			a.Tasks[r.Task] = Task(string(r.Task))
		}
	}
	return a
}

// Even builds an assignment at generation gen that splits the key space
// into len(tasks) equal ranges, task i serving range i, each held since
// generation since.
func Even(gen, since uint64, tasks ...string) *keyspace.Assignment {
	n := uint64(len(tasks))
	ranges := make([]keyspace.RangeAssignment, n)
	for i, id := range tasks {
		ranges[i] = RangeAssignment(uint64(i)*(keyspace.Size/n), Rep(id, since))
	}
	return Assignment(gen, ranges...)
}

// Incarnation is what a published assignment carries for task id of job
// jobID running incarnation inc (keyspace.IncarnationDigest): use it to build
// a LEASED assignment that names a Rangelet's own incarnation, e.g.
// Incarnation("job-1", "a", rl.Incarnation()).
func Incarnation(jobID, id, inc string) string {
	return keyspace.IncarnationDigest(jobID, keyspace.TaskID(id), inc)
}

// Leased returns a copy of a marked as an assignment of a LEASED job, with
// the replica of task id on every range it holds set to state.
func Leased(a *keyspace.Assignment, states map[string]keyspace.ReplicaState) *keyspace.Assignment {
	c := a.Clone()
	c.Leased = true
	for i := range c.Ranges {
		for j, r := range c.Ranges[i].Replicas {
			if st, ok := states[string(r.Task)]; ok {
				c.Ranges[i].Replicas[j].State = st
			}
		}
	}
	return c
}

// RepState returns a replica of task id in the given state, held since
// generation since (for LEASED assignments).
func RepState(id string, since uint64, state keyspace.ReplicaState) keyspace.Replica {
	return keyspace.Replica{Task: keyspace.TaskID(id), Since: since, State: state}
}
