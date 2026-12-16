package extproc

import (
	"testing"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
	"github.com/reliant-labs/ranger/pkg/routing"
)

func rep(id string, st keyspace.ReplicaState) routing.Replica {
	return routing.Replica{TaskID: keyspace.TaskID(id), Address: id + ":80", State: st}
}

// TestRendezvousPickerStates: the picker hashes only within the most
// preferred state class present, whatever order the replicas arrive in.
func TestRendezvousPickerStates(t *testing.T) {
	const (
		A = keyspace.StateActive
		P = keyspace.StatePending
		R = keyspace.StateRevoking
	)
	cases := []struct {
		name     string
		reps     []routing.Replica
		allowed  map[string]bool // the picked task must be one of these
		oneClass bool            // every key must be spread over all of allowed
	}{
		{"active only", []routing.Replica{rep("a", A), rep("b", A), rep("c", A)}, map[string]bool{"a": true, "b": true, "c": true}, true},
		{"active and revoking", []routing.Replica{rep("old", R), rep("a", A), rep("b", A)}, map[string]bool{"a": true, "b": true}, true},
		{"revoking listed last", []routing.Replica{rep("a", A), rep("b", A), rep("old", R)}, map[string]bool{"a": true, "b": true}, true},
		{"pending only", []routing.Replica{rep("p1", P), rep("p2", P)}, map[string]bool{"p1": true, "p2": true}, true},
		{"pending and revoking", []routing.Replica{rep("old", R), rep("p1", P), rep("p2", P)}, map[string]bool{"p1": true, "p2": true}, true},
		{"active and pending", []routing.Replica{rep("p", P), rep("a", A), rep("b", A)}, map[string]bool{"a": true, "b": true}, true},
		{"one active among all states", []routing.Replica{rep("old", R), rep("p", P), rep("a", A)}, map[string]bool{"a": true}, false},
		{"one pending with revoking", []routing.Replica{rep("old", R), rep("p", P)}, map[string]bool{"p": true}, false},
		{"revoking only (invalid, but never panics)", []routing.Replica{rep("x", R), rep("y", R)}, map[string]bool{"x": true, "y": true}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seen := map[string]bool{}
			for i := range 2000 {
				k := keyspace.Key(uint64(i) * 0x9e3779b97f4a7c15 >> 1)
				idx := rendezvousPicker(k, tc.reps)
				if idx < 0 || idx >= len(tc.reps) {
					t.Fatalf("index %d out of range", idx)
				}
				id := string(tc.reps[idx].TaskID)
				if !tc.allowed[id] {
					t.Fatalf("key %d picked %s (%v), want one of %v", i, id, tc.reps[idx].State, tc.allowed)
				}
				seen[id] = true
			}
			if tc.oneClass && len(seen) != len(tc.allowed) {
				t.Errorf("picked %v, want every one of %v used", seen, tc.allowed)
			}
		})
	}
}

// TestRendezvousPickerAffinityAcrossRevoking: a REVOKING replica appearing or
// disappearing never moves a key between the ACTIVE replicas, and adding a
// preferred class moves keys only onto it.
func TestRendezvousPickerAffinityAcrossRevoking(t *testing.T) {
	active := []routing.Replica{rep("a", keyspace.StateActive), rep("b", keyspace.StateActive), rep("c", keyspace.StateActive)}
	with := []routing.Replica{rep("old", keyspace.StateRevoking), active[0], active[1], active[2]}
	withPending := append([]routing.Replica{rep("p", keyspace.StatePending)}, active...)
	for i := range 2000 {
		k := keyspace.Key(uint64(i) * 0x9e3779b97f4a7c15 >> 1)
		base := active[rendezvousPicker(k, active)].TaskID
		if got := with[rendezvousPicker(k, with)].TaskID; got != base {
			t.Fatalf("key %d moved %s -> %s when a REVOKING replica appeared", i, base, got)
		}
		if got := withPending[rendezvousPicker(k, withPending)].TaskID; got != base {
			t.Fatalf("key %d moved %s -> %s when a PENDING replica appeared beside ACTIVE ones", i, base, got)
		}
	}
}

func TestRendezvousPickerDoesNotAllocate(t *testing.T) {
	reps := []routing.Replica{rep("old", keyspace.StateRevoking), rep("p", keyspace.StatePending), rep("a", keyspace.StateActive), rep("b", keyspace.StateActive)}
	if n := testing.AllocsPerRun(100, func() { _ = rendezvousPicker(12345, reps) }); n != 0 {
		t.Errorf("rendezvousPicker allocates %v per call", n)
	}
}

// fixedRouter returns one Route whose replica list is exactly what a
// misbehaving Router could hand over.
type fixedRouter struct{ rt routing.Route }

func (f fixedRouter) RouteKey(keyspace.Key) (routing.Route, bool) { return f.rt, true }

// TestDecideOrdersAndFiltersReplicaStates: the failover list after the chosen
// endpoint is ACTIVE first, then PENDING, and never REVOKING, even from a
// Router that did not filter.
func TestDecideOrdersAndFiltersReplicaStates(t *testing.T) {
	reps := []routing.Replica{
		{TaskID: "old", Address: "10.0.0.9:80", State: keyspace.StateRevoking},
		{TaskID: "p", Address: "10.0.0.3:80", State: keyspace.StatePending},
		{TaskID: "a", Address: "10.0.0.1:80", State: keyspace.StateActive},
		{TaskID: "b", Address: "10.0.0.2:80", State: keyspace.StateActive},
	}
	rt := routing.Route{TaskID: "a", Address: "10.0.0.1:80", Replicas: reps}
	fx := newProcFixture(t, kvRoutes, nil, nil)
	for _, r := range fx.proc.routes {
		r.job.router = fixedRouter{rt}
	}
	d := fx.proc.decide("multi", hdrs(":path", "/multi/k"), nil, caller{}, false)
	if want := "10.0.0.1:80,10.0.0.2:80,10.0.0.3:80"; d.outcome != outcomeRouted || d.dest != want {
		t.Fatalf("decide = {outcome %d dest %q}, want dest %q (ACTIVE, then PENDING, no REVOKING)", d.outcome, d.dest, want)
	}
}

const leasedRoutes = `
jobs: [{name: test/job}]
routes:
  - name: kv
    job: test/job
    match: {path_prefix: /kv/}
    key: [{path_segment: 1}]
    max_endpoints: 4
`

// leasedAssignment is a LEASED table of two ranges at generation gen:
// [0, half) is mid-handoff (REVOKING old, PENDING new) or, once done, owned
// by new; [half, size) is served by c, plus d being revoked from it.
func leasedAssignment(gen uint64, handoffDone bool) *keyspace.Assignment {
	half := keyspace.Size / 2
	low := rangertest.RangeAssignment(0,
		rangertest.RepState("old", 1, keyspace.StateRevoking), rangertest.RepState("new", gen, keyspace.StatePending))
	if handoffDone {
		low = rangertest.RangeAssignment(0, rangertest.RepState("new", gen, keyspace.StateActive))
	}
	high := rangertest.RangeAssignment(half,
		rangertest.RepState("c", 1, keyspace.StateActive), rangertest.RepState("d", 1, keyspace.StateRevoking))
	a := rangertest.Assignment(gen, low, high)
	a.Leased = true
	ips := map[string]string{"old": "10.0.0.1:80", "new": "10.0.0.2:80", "c": "10.0.0.3:80", "d": "10.0.0.4:80"}
	for id, ip := range ips {
		if tk, ok := a.Tasks[keyspace.TaskID(id)]; ok {
			tk.Address = ip
			a.Tasks[keyspace.TaskID(id)] = tk
		}
	}
	return a
}

// TestLeasedHandoffRouting drives requests through the real routing.Router
// following a LEASED assignment served by the rangertest fake: a range
// mid-handoff goes to its PENDING task and never to the REVOKING one; a
// LEASED_ACTIVE (wire state 4) replica routes normally; and when the handoff
// completes the new owner keeps the keys.
func TestLeasedHandoffRouting(t *testing.T) {
	h := newHarnessWith(t, leasedRoutes, rangertest.WithLeases(time.Minute))
	ctx := testCtx(t)
	low, high := keyIn(t, true), keyIn(t, false)

	h.fake.Publish(leasedAssignment(2, false))
	h.waitReady(t)
	dest := func(key string) string {
		t.Helper()
		st, err := h.client.Process(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Send(headersReq(":path", "/kv/"+key)); err != nil {
			t.Fatal(err)
		}
		resp, err := st.Recv()
		if err != nil {
			t.Fatal(err)
		}
		_ = st.CloseSend()
		return destOf(resp)
	}
	waitDest := func(key, want string) {
		t.Helper()
		if err := h.fake.WaitFor(ctx, func() bool { return dest(key) == want }); err != nil {
			t.Fatalf("destination of %q = %q, want %q", key, dest(key), want)
		}
	}

	// Mid-handoff: the PENDING task alone, old (10.0.0.1) never listed.
	if got := dest(low); got != "10.0.0.2:80" {
		t.Errorf("mid-handoff destination = %q, want the PENDING task 10.0.0.2:80 alone", got)
	}
	// A settled range: the LEASED_ACTIVE task, and not its REVOKING peer d.
	if got := dest(high); got != "10.0.0.3:80" {
		t.Errorf("LEASED_ACTIVE destination = %q, want 10.0.0.3:80 alone (REVOKING 10.0.0.4 excluded)", got)
	}
	for i := range 50 {
		for _, key := range []string{low, high, "k" + string(rune('a'+i%26))} {
			if got := dest(key); got == "10.0.0.1:80" || got == "10.0.0.4:80" {
				t.Fatalf("key %q routed to a REVOKING replica %s", key, got)
			}
		}
	}

	// The handoff completes: the new owner is ACTIVE and keeps the range.
	h.fake.Publish(leasedAssignment(3, true))
	waitDest(low, "10.0.0.2:80")
	if got := dest(high); got != "10.0.0.3:80" {
		t.Errorf("after the handoff the settled range moved to %q", got)
	}
}
