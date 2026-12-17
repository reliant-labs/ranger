package extproc

import (
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/routing"
)

// rendezvousPicker chooses among a range's replicas by rendezvous hashing of
// the key (routing.Rendezvous), so a key always reaches the same replica while
// the replica set holds — affinity, which is the point of routing through
// Ranger (a session's KV cache lives on one replica). routing.UniformRandom
// would spread one key's requests over every replica. It is state-aware as
// defense in depth: see routing.Rendezvous.
var rendezvousPicker routing.Picker = routing.Rendezvous

// score is the rendezvous score of a key on a member.
func score(k keyspace.Key, member string) uint64 { return routing.RendezvousScore(k, member) }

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

// stateClass ranks a replica state by failover preference, the ranking
// routing.Rendezvous uses: 0 is best. An unknown state ranks with REVOKING,
// the class to avoid.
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

// hotPickerEffect says in words what a job's pickers do, for the startup log.
func hotPickerEffect(picker, hotPicker string) string {
	if picker == hotPicker {
		return "every range uses " + picker + " routing"
	}
	if picker == HotPickerRendezvous {
		return "load-replicated ranges are spread per request; others keep key affinity"
	}
	return "load-replicated ranges keep key affinity; others are spread per request"
}
