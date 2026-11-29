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
func rendezvousPicker(k keyspace.Key, replicas []routing.Replica) int {
	best, bestScore := 0, uint64(0)
	for i, r := range replicas {
		if s := score(k, string(r.TaskID)); i == 0 || s > bestScore {
			best, bestScore = i, s
		}
	}
	return best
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
