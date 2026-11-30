package rangelet

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/lease"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// TestOwnsAgreesWithServes checks the Rangelet's precomputed ownership
// (views, lease epochs, the incarnation digest) against the reference rule
// lease.Serves on random assignments, grants and incarnations. The safety
// simulation (internal/leasesim) evaluates its invariant with lease.Serves,
// so this is what ties the simulation to the code that actually runs.
func TestOwnsAgreesWithServes(t *testing.T) {
	s, err := New(Config{
		Config:  rangerclient.Config{Target: "http://127.0.0.1:1", Job: rangerclient.Job{Name: "j"}},
		TaskID:  "me",
		Address: "me:1",
	})
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(1, 2))
	ids := []keyspace.TaskID{"me", "b", "c"}
	for iter := 0; iter < 3000; iter++ {
		job := []string{"job-1", "job-2"}[rng.IntN(2)]
		gen := uint64(1 + rng.IntN(20))
		a := &keyspace.Assignment{JobID: job, Generation: gen, Leased: rng.IntN(4) != 0, Tasks: map[keyspace.TaskID]keyspace.Task{}}
		myInc := s.incarnation
		if rng.IntN(4) == 0 {
			myInc = "someone-else"
		}
		for _, id := range ids {
			inc := "inc-" + string(id)
			if id == "me" {
				inc = myInc
			}
			a.Tasks[id] = keyspace.Task{ID: id, Incarnation: keyspace.IncarnationDigest(job, id, inc)}
		}
		n := 1 + rng.IntN(6)
		for i := 0; i < n; i++ {
			ra := keyspace.RangeAssignment{Start: uint64(i) * (keyspace.Size / uint64(n))}
			perm := rng.Perm(len(ids))
			k := 1 + rng.IntN(len(ids))
			for j, p := range perm[:k] {
				r := keyspace.Replica{Task: ids[p], Since: uint64(rng.IntN(int(gen) + 1))}
				if a.Leased && j > 0 {
					r.State = keyspace.ReplicaState(rng.IntN(3))
				}
				ra.Replicas = append(ra.Replicas, r)
			}
			a.Ranges = append(a.Ranges, ra)
		}
		if err := a.Validate(); err != nil {
			t.Fatalf("iteration %d: generated an invalid assignment: %v", iter, err)
		}
		s.install(nil, a)

		// A grant that is clearly valid or clearly expired (never at the
		// edge, so the two clocks reads cannot straddle it), for either job,
		// at a random fence; or none.
		var g *lease.Grant
		if rng.IntN(5) != 0 {
			now := s.mono()
			validFor := time.Hour
			if rng.IntN(4) == 0 {
				validFor = -time.Hour
			}
			gj := job
			if rng.IntN(6) == 0 {
				gj = "other-job"
			}
			gr := lease.Grant{JobID: gj, MinGeneration: uint64(rng.IntN(25)), Expiry: now + validFor}
			g = &gr
		}
		s.grant.Store(g)

		for probe := 0; probe < 20; probe++ {
			k := keyspace.Key(rng.Uint64() & (keyspace.Size - 1))
			want := lease.Serves(a, "me", keyspace.IncarnationDigest(job, "me", s.incarnation), g, s.mono(), k)
			if got := s.OwnsKey(k); got != want {
				t.Fatalf("iteration %d key %#x: OwnsKey = %v, lease.Serves = %v (leased=%v grant=%+v)", iter, uint64(k), got, want, a.Leased, g)
			}
			if h := s.HandleKey(k); h.Owned() != want || (want && !h.Continuous()) {
				t.Fatalf("iteration %d key %#x: Handle owned=%v continuous=%v, lease.Serves = %v", iter, uint64(k), h.Owned(), h.Continuous(), want)
			}
		}
	}
}
