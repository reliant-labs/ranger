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

// Slice returns a slice starting at start served by replicas.
func Slice(start uint64, replicas ...keyspace.Replica) keyspace.Slice {
	return keyspace.Slice{Start: start, Replicas: replicas}
}

// Assignment builds an assignment at generation gen over the given tasks
// (looked up by ID from every replica; their Task values come from Task) and
// slices. It does not validate: tests may want invalid ones.
func Assignment(gen uint64, slices ...keyspace.Slice) *keyspace.Assignment {
	a := &keyspace.Assignment{
		JobID:      "job-1",
		Namespace:  "test",
		JobName:    "job",
		Generation: gen,
		Tasks:      map[keyspace.TaskID]keyspace.Task{},
		Slices:     slices,
	}
	for _, s := range slices {
		for _, r := range s.Replicas {
			a.Tasks[r.Task] = Task(string(r.Task))
		}
	}
	return a
}

// Even builds an assignment at generation gen that splits the key space
// into len(tasks) equal slices, task i serving slice i, each held since
// generation since.
func Even(gen, since uint64, tasks ...string) *keyspace.Assignment {
	n := uint64(len(tasks))
	slices := make([]keyspace.Slice, n)
	for i, id := range tasks {
		slices[i] = Slice(uint64(i)*(keyspace.Size/n), Rep(id, since))
	}
	return Assignment(gen, slices...)
}
