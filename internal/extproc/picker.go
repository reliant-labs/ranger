package extproc

import (
	"github.com/cespare/xxhash/v2"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/routing"
)

// mix64 is the splitmix64 finalizer: a cheap, well-distributed bijection.
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// score is the rendezvous (highest-random-weight) score of a key on a
// member: the member with the highest score wins, and removing a member moves
// only the keys it won.
func score(k keyspace.Key, member string) uint64 {
	return mix64(xxhash.Sum64String(member) ^ uint64(k))
}

// rendezvousPicker chooses among a range's replicas by rendezvous hashing of
// the key, so a key always reaches the same replica while the replica set
// holds — affinity, which is the point of routing through Ranger (a session's
// KV cache lives on one replica). routing.UniformRandom would spread one
// key's requests over every replica.
//
// It is also state-aware, as defense in depth. pkg/routing already hands a
// Picker only a LEASED range's ACTIVE replicas, or its PENDING ones during a
// handoff, never a REVOKING one — but Picker is a public seam and this one
// must not depend on that silently. It hashes among the most preferred class
// present: ACTIVE, else PENDING, else (only if nothing else is left)
// REVOKING. Affinity therefore holds within the ACTIVE class, and a REVOKING
// replica appearing or disappearing never moves a key. Outside LEASED every
// replica is ACTIVE and this is plain rendezvous hashing. One pass, no
// allocation.
func rendezvousPicker(k keyspace.Key, replicas []routing.Replica) int {
	// best[c] is the highest-scoring replica of class c (0 ACTIVE, 1 PENDING,
	// 2 REVOKING); found[c] says there is one.
	var (
		idx    [3]int
		scores [3]uint64
		found  [3]bool
	)
	for i := range replicas {
		c := stateClass(replicas[i].State)
		if s := score(k, string(replicas[i].TaskID)); !found[c] || s > scores[c] {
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

// rendezvousMember picks the member of members with the highest score for k.
func rendezvousMember(k keyspace.Key, members []string) string {
	best, bestScore := "", uint64(0)
	for i, m := range members {
		if s := score(k, m); i == 0 || s > bestScore {
			best, bestScore = m, s
		}
	}
	return best
}
