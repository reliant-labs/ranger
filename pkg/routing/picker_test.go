package routing_test

import (
	"testing"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/routing"
)

// TestRendezvousScoreGolden pins the rendezvous score, which routers in other
// languages reproduce (docs/design/adapter.md, "Routing rule"); every one of
// them must match these vectors.
func TestRendezvousScoreGolden(t *testing.T) {
	tests := []struct {
		key    string
		member string
		want   uint64
	}{
		{"", "a", 0xf6541d4d6d1f5bc2},
		{"user:42", "a", 0xa2c2211cda2564f5},
		{"user:42", "b", 0x347bbf73f9c35872},
		{"user:42", "c", 0x5d472a26f839d7bf},
		{"hello", "backend-0", 0xae33b8646eacbed9},
	}
	for _, tt := range tests {
		got := routing.RendezvousScore(keyspace.HashString(tt.key), tt.member)
		if got != tt.want {
			t.Errorf("RendezvousScore(Hash(%q), %q) = %#x, want %#x", tt.key, tt.member, got, tt.want)
		}
	}
}

// TestRendezvousPicksHighestScoreInBestClass: the highest score wins within
// the most preferred state class present, and the choice depends only on the
// replica set, not its order.
func TestRendezvousPicksHighestScoreInBestClass(t *testing.T) {
	k := keyspace.HashString("user:42") // scores (above): b < c < a
	abc := []routing.Replica{{TaskID: "a"}, {TaskID: "b"}, {TaskID: "c"}}
	for i := range abc {
		abc[i].State = keyspace.StateActive
	}
	if got := abc[routing.Rendezvous(k, abc)].TaskID; got != "a" {
		t.Errorf("picked %s, want a (highest score)", got)
	}
	cba := []routing.Replica{abc[2], abc[1], abc[0]}
	if got := cba[routing.Rendezvous(k, cba)].TaskID; got != "a" {
		t.Errorf("reordered: picked %s, want a", got)
	}
	mixed := []routing.Replica{
		{TaskID: "a", State: keyspace.StateRevoking},
		{TaskID: "b", State: keyspace.StatePending},
		{TaskID: "c", State: keyspace.StatePending},
	}
	if got := mixed[routing.Rendezvous(k, mixed)].TaskID; got != "c" {
		t.Errorf("picked %s, want c (best PENDING; REVOKING only as a last resort)", got)
	}
	if n := testing.AllocsPerRun(100, func() { _ = routing.Rendezvous(k, abc) }); n != 0 {
		t.Errorf("Rendezvous allocates %v per call", n)
	}
}
