package keyspace

import (
	"math/rand"
	"testing"

	"google.golang.org/protobuf/proto"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// v01AcceptsStates is the replica-state check of the v0.1 decoder, copied
// verbatim from pkg/keyspace/proto.go at 8c47cf9 (chore/preview-sdk, the
// published v0.1 SDK). It is the only thing standing between a v0.1 process
// and a LEASED assignment it would serve without a lease, so a LEASED
// assignment must fail it.
func v01AcceptsStates(tbl *sharedv1.RangeTable) bool {
	if st := tbl.GetReplicaStates(); len(st) != 0 {
		if len(st) != len(tbl.GetReplicaTasks()) {
			return false
		}
		for _, v := range st {
			if v != sharedv1.ReplicaState_REPLICA_STATE_UNSPECIFIED && v != sharedv1.ReplicaState_REPLICA_STATE_ACTIVE {
				return false
			}
		}
	}
	return true
}

// TestV01ReaderRefusesEveryLeasedAssignment encodes random LEASED
// assignments — including all-active ones, the case review finding H1 was
// about — through the wire (marshal and unmarshal, as a v0.1 process would
// receive them) and checks the v0.1 decoder's rule refuses every one, while
// EVENTUAL assignments still pass it.
func TestV01ReaderRefusesEveryLeasedAssignment(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 500; i++ {
		a := randomAssignment(rng, uint64(1+rng.Intn(100)))
		for _, leased := range []bool{true, false} {
			a := a.Clone()
			a.Leased = leased
			if leased && i%2 == 1 {
				// Some replicas pending or revoking (one non-revoking stays).
				for ri := range a.Ranges {
					for j := 1; j < len(a.Ranges[ri].Replicas); j++ {
						a.Ranges[ri].Replicas[j].State = ReplicaState(1 + rng.Intn(2))
					}
				}
			}
			p, err := a.ToProto()
			if err != nil {
				t.Fatal(err)
			}
			b, err := proto.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			got := &sharedv1.Assignment{}
			if err := proto.Unmarshal(b, got); err != nil {
				t.Fatal(err)
			}
			if accepts := v01AcceptsStates(got.GetRanges()); accepts == leased {
				t.Fatalf("assignment %d (leased=%v): v0.1 decoder accepts=%v", i, leased, accepts)
			}
			back, err := FromProto(got)
			if err != nil || back.Leased != leased {
				t.Fatalf("assignment %d: v0.2 decode = leased %v, %v; want leased %v", i, back != nil && back.Leased, err, leased)
			}
		}
	}
}
