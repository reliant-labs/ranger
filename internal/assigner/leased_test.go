package assigner

import (
	"context"
	"testing"
	"time"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// leasedWorld is a world whose LEASED publishes are recorded with their
// fencing, and whose task rows carry lease state the test scripts.
func leasedWorld() (*world, *[]store.Fencing) {
	w := newWorld()
	var fencings []store.Fencing
	w.m.PublishLeasedAssignmentFunc = func(_ context.Context, _ store.Lease, a *sharedv1.Assignment, _ int, f store.Fencing) (store.AssignmentMeta, error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.pubErr != nil {
			return store.AssignmentMeta{}, w.pubErr
		}
		w.published = append(w.published, a)
		w.latest = a
		fencings = append(fencings, f)
		return store.AssignmentMeta{Generation: a.Generation}, nil
	}
	return w, &fencings
}

func leasedSpec() *jobsv1.JobSpec {
	return &jobsv1.JobSpec{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED, Balancer: "uniform"}
}

// leasedTask is a live task row with no fence snapshots.
func leasedTask(id string, applied, fence uint64) store.Task {
	t := task(id, time.Second)
	t.AppliedGeneration, t.LeaseFence = applied, fence
	t.FenceHeartbeatAge, t.PredecessorHeartbeatAge = -1, -1
	return t
}

func states(a *keyspace.Assignment) map[keyspace.TaskID][]keyspace.ReplicaState {
	out := map[keyspace.TaskID][]keyspace.ReplicaState{}
	for _, r := range a.Ranges {
		for _, rep := range r.Replicas {
			out[rep.Task] = append(out[rep.Task], rep.State)
		}
	}
	return out
}

func allIn(sts []keyspace.ReplicaState, want keyspace.ReplicaState) bool {
	for _, s := range sts {
		if s != want {
			return false
		}
	}
	return len(sts) > 0
}

func TestLeasedBootstrapWaitsOutQuarantine(t *testing.T) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	r.quarantineFrom = r.s.now() // just took the job

	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	first := decodeLast(t, w)
	if !first.Leased {
		t.Fatal("a LEASED job's assignment must be Leased")
	}
	for id, sts := range states(first) {
		if !allIn(sts, keyspace.StatePending) {
			t.Errorf("during quarantine %s is %v, want all PENDING", id, sts)
		}
	}
	if r.handoffIn <= 0 {
		t.Error("the runner must arm a handoff check for the end of its quarantine")
	}

	r.quarantineFrom = r.s.now().Add(-time.Hour)
	if err := r.step(t.Context(), trigHandoff); err != nil {
		t.Fatal(err)
	}
	second := decodeLast(t, w)
	for id, sts := range states(second) {
		if !allIn(sts, keyspace.StateActive) {
			t.Errorf("after quarantine %s is %v, want all ACTIVE", id, sts)
		}
	}
	if second.Stats.Reason != reasonHandoff {
		t.Errorf("reason = %q, want %q", second.Stats.Reason, reasonHandoff)
	}
}

func TestLeasedMoveIsTwoPhase(t *testing.T) {
	w, fencings := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	r.quarantineFrom = r.s.now().Add(-time.Hour)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g1 := decodeLast(t, w)

	// b leaves gracefully (draining): its ranges move to a in two phases.
	b := leasedTask("b", g1.Generation, 0)
	b.State = store.TaskStateDraining
	w.tasks = []store.Task{leasedTask("a", g1.Generation, 0), b}
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g2 := decodeLast(t, w)
	sts := states(g2)
	if !allIn(sts["b"], keyspace.StateRevoking) {
		t.Fatalf("b = %v, want REVOKING", sts["b"])
	}
	f := (*fencings)[len(*fencings)-1]
	if len(f.Revoke) != 1 || f.Revoke[0] != "b" || f.ExpectLatest != g1.Generation {
		t.Errorf("fencing = %+v, want b revoked against generation %d", f, g1.Generation)
	}

	// The store raised b's fence in the publish, snapshotting its last
	// heartbeat; b has not installed g2.
	b = leasedTask("b", g1.Generation, g2.Generation)
	b.State, b.FenceHeartbeatAge = store.TaskStateDraining, time.Second
	w.tasks = []store.Task{leasedTask("a", g1.Generation, 0), b}
	// A load rebalance is skipped while the move is in flight.
	if err := r.step(t.Context(), trigRebalance); err != nil {
		t.Fatal(err)
	}
	if got := decodeLast(t, w); got.Generation != g2.Generation {
		t.Errorf("published generation %d while a handoff was in flight (no fact changed):\n%s\n%s", got.Generation, showA(g2), showA(got))
	}

	// b acknowledges (applied >= fence): the next handoff check promotes.
	b = leasedTask("b", g2.Generation, g2.Generation)
	b.State, b.FenceHeartbeatAge = store.TaskStateDraining, time.Second
	w.tasks = []store.Task{leasedTask("a", g2.Generation, 0), b}
	if err := r.step(t.Context(), trigHandoff); err != nil {
		t.Fatal(err)
	}
	g3 := decodeLast(t, w)
	if _, still := states(g3)["b"]; still {
		t.Errorf("b still in the assignment after acknowledging: %v", states(g3))
	}
	if !allIn(states(g3)["a"], keyspace.StateActive) {
		t.Errorf("a = %v, want all ACTIVE", states(g3)["a"])
	}
	if keyspace.InFlight(g3) {
		t.Error("handoff still in flight")
	}
}

func TestLeasedDeadOwnerDroppedWithRecheck(t *testing.T) {
	w, fencings := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	r.quarantineFrom = r.s.now().Add(-time.Hour)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g1 := decodeLast(t, w)
	b := leasedTask("b", g1.Generation, 0)
	b.HeartbeatAge = testTTL + time.Second // past its TTL and the lease gap
	w.tasks = []store.Task{leasedTask("a", g1.Generation, 0), b}
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g2 := decodeLast(t, w)
	if _, ok := states(g2)["b"]; ok || keyspace.InFlight(g2) {
		t.Errorf("a dead owner is dropped in one step: %v", states(g2))
	}
	if f := (*fencings)[len(*fencings)-1]; len(f.DroppedDead) != 1 || f.DroppedDead[0] != "b" {
		t.Errorf("fencing = %+v, want b re-checked as dead", f)
	}

	// A stale refusal publishes nothing and asks for a quick retry.
	w.pubErr = store.ErrStale
	a := leasedTask("a", g2.Generation, 0)
	a.HeartbeatAge = testTTL + time.Second
	w.tasks = []store.Task{a, leasedTask("c", 0, 0)}
	before := len(w.published)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if n := w.m.CallCount("PublishLeasedAssignment"); n != 3 {
		t.Fatalf("leased publishes attempted = %d, want 3", n)
	}
	if len(w.published) != before || r.handoffIn != staleRetry {
		t.Errorf("stale publish: published %d (want %d), handoffIn %v (want %v)", len(w.published), before, r.handoffIn, staleRetry)
	}
}

func showA(a *keyspace.Assignment) string {
	s := ""
	for _, r := range a.Ranges {
		s += "|"
		for _, rep := range r.Replicas {
			s += string(rep.Task) + "/" + rep.State.String()[:1] + " "
		}
	}
	return s
}
