package routing

import (
	"github.com/cespare/xxhash/v2"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Rendezvous is a Picker that chooses among a range's replicas by rendezvous
// (highest-random-weight) hashing of the key, so a key always reaches the
// same replica while the replica set holds, and losing a replica moves only
// the keys it won. Use it when affinity is the point of routing (a session's
// KV cache lives on one replica); UniformRandom spreads one key's requests
// over every replica instead.
//
// It is specified exactly, so routers in other languages (the adapter's
// clients) make the same choice: the winner is the replica with the highest
// RendezvousScore(key, task_id), comparing scores as unsigned 64-bit integers
// and keeping the earliest replica on a tie, within the most preferred state
// class present — ACTIVE, else PENDING, else (only if nothing else is left)
// REVOKING. A Router already hands a Picker only a LEASED range's ACTIVE
// replicas, or its PENDING ones during a handoff, so outside a custom
// caller the class rule is defense in depth: it keeps affinity within the
// ACTIVE class, and a REVOKING replica appearing or disappearing never moves
// a key. Outside LEASED every replica is ACTIVE and this is plain rendezvous
// hashing. One pass, no allocation.
func Rendezvous(k keyspace.Key, replicas []Replica) int {
	// idx[c] is the highest-scoring replica of class c (0 ACTIVE, 1 PENDING,
	// 2 REVOKING); found[c] says there is one.
	var (
		idx    [3]int
		scores [3]uint64
		found  [3]bool
	)
	for i := range replicas {
		c := stateClass(replicas[i].State)
		if s := RendezvousScore(k, string(replicas[i].TaskID)); !found[c] || s > scores[c] {
			idx[c], scores[c], found[c] = i, s, true
		}
	}
	for c := range idx {
		if found[c] {
			return idx[c]
		}
	}
	return 0
}

// RendezvousScore is the rendezvous score of key k on member (a task ID):
// splitmix64's finalizer applied to XXH64(member's UTF-8 bytes, seed 0) XOR
// k. The member with the highest score wins.
func RendezvousScore(k keyspace.Key, member string) uint64 {
	return mix64(xxhash.Sum64String(member) ^ uint64(k))
}

// mix64 is the splitmix64 finalizer: a cheap, well-distributed bijection.
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// stateClass ranks a replica state by routing preference: 0 is best. An
// unknown state ranks with REVOKING, the class to avoid.
func stateClass(s keyspace.ReplicaState) int {
	switch s {
	case keyspace.StateActive:
		return 0
	case keyspace.StatePending:
		return 1
	default:
		return 2
	}
}

// LoadReplicated reports whether range i of a is load-replicated: the job's
// min_replicas is known (a.MinReplicas > 0) and the range has more routable
// replicas (RoutableReplicas) than that. Ranger gives a range more than
// min_replicas replicas only because it was hot, so a Router chooses among a
// load-replicated range's replicas with Config.HotPicker (uniform random by
// default, spreading even one hot key) and among every other range's with
// Config.Picker. a.MinReplicas == 0 (an assignment from an older control
// plane) means unknown: no range is load-replicated.
//
// This is the cross-language rule: the adapter's RoutingTable carries
// min_replicas and its clients count each range's listed replicas the same
// way. It is exported so code distributing routing tables applies it.
func LoadReplicated(a *keyspace.Assignment, i int) bool {
	n := 0
	if a.MinReplicas > 0 {
		n = len(RoutableReplicas(a, i))
	}
	return loadReplicated(a.MinReplicas, n)
}

func loadReplicated(minReplicas, routable int) bool {
	return minReplicas > 0 && routable > minReplicas
}

// RoutableReplicas returns the replicas a route offers for range i of a, in
// assignment order: every replica outside LEASED; in a LEASED assignment the
// ACTIVE ones, or the PENDING ones when none is ACTIVE; never a REVOKING one.
// A valid assignment gives every range at least one. It is the rule a Router
// applies to every range when an assignment arrives, exported so that code
// distributing routing tables (the adapter) applies the same one.
func RoutableReplicas(a *keyspace.Assignment, i int) []Replica {
	return routable(a, a.Ranges[i].Replicas)
}
