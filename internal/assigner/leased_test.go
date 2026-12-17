package assigner

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/jobspec"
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
	if first.PublishID == "" {
		t.Error("a LEASED publish must carry a publish_id (design fix 25)")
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

// TestLeasedTombstoneQuarantine (review fix 13): a job recreated under the
// name of a deleted LEASED job stays quarantined while the old job's
// tombstone is live, even when its own (shorter) quarantine has ended.
func TestLeasedTombstoneQuarantine(t *testing.T) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0)}
	w.m.LeaseTombstoneFunc = func(_ context.Context, ns, name string) (time.Duration, error) {
		if ns != "default" || name != "kv" {
			t.Errorf("tombstone looked up for %s/%s", ns, name)
		}
		return time.Hour, nil
	}
	r := newTestRunner(t, w, leasedSpec())
	r.quarantineFrom = r.s.now().Add(-time.Hour) // its own quarantine is over
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	for id, sts := range states(decodeLast(t, w)) {
		if !allIn(sts, keyspace.StatePending) {
			t.Errorf("under a live tombstone %s is %v, want PENDING", id, sts)
		}
	}
	if r.handoffIn < time.Hour {
		t.Errorf("handoff check armed in %v, want at the tombstone's end (> 1h with drift)", r.handoffIn)
	}
	if q, left := r.quarantined(mustSettings(t, r)); !q || left < time.Hour {
		t.Errorf("quarantined = %v, %v", q, left)
	}
}

func mustSettings(t *testing.T, r *runner) jobspec.Settings {
	t.Helper()
	st, err := jobspec.Resolve(r.currentJob().Spec, r.s.deps.Config)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// TestLeasedRegressionStartsOver (review fix 14): after a detected history
// regression the leader republishes every replica PENDING with every fence
// raised, and restarts its quarantine at that publish.
func TestLeasedRegressionStartsOver(t *testing.T) {
	w, fencings := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	r.quarantineFrom = r.s.now().Add(-time.Hour)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g1 := decodeLast(t, w)
	// A task reports a generation far above the stored history. The clock
	// moves on while the start-over publish runs, so a quarantine restarted
	// at detection and one restarted at the commit can be told apart.
	w.tasks = []store.Task{leasedTask("a", g1.Generation+20, 0), leasedTask("b", g1.Generation, 0)}
	clock := r.s.now()
	r.s.now = func() time.Time { return clock }
	publish := w.m.PublishLeasedAssignmentFunc
	w.m.PublishLeasedAssignmentFunc = func(ctx context.Context, l store.Lease, a *sharedv1.Assignment, h int, f store.Fencing) (store.AssignmentMeta, error) {
		clock = clock.Add(time.Minute)
		return publish(ctx, l, a, h, f)
	}
	before := clock.Add(time.Minute)
	if err := r.step(t.Context(), trigPoll); err != nil {
		t.Fatal(err)
	}
	g2 := decodeLast(t, w)
	if g2.Generation <= g1.Generation+20 {
		t.Errorf("republished at %d, want above the reported %d", g2.Generation, g1.Generation+20)
	}
	for id, sts := range states(g2) {
		if !allIn(sts, keyspace.StatePending) {
			t.Errorf("after a regression %s is %v, want PENDING (restored ACTIVE replicas are not trusted)", id, sts)
		}
	}
	if f := (*fencings)[len(*fencings)-1]; !f.FenceAll || f.ExpectLatest != 0 {
		t.Errorf("fencing = %+v, want FenceAll without a CAS", f)
	}
	if r.quarantineFrom.Before(before) {
		t.Errorf("quarantine restarted at %v, want at the start-over publish's commit (%v)", r.quarantineFrom, before)
	}
}

// TestLeasedPinsOnlyInFlightRanges (review fix 17a): a load rebalance while
// a move is in flight still runs; only the in-flight ranges are pinned.
func TestLeasedPinsOnlyInFlightRanges(t *testing.T) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	spec := leasedSpec()
	spec.Balancer = "weighted-move" // gives joiners ranges (uniform only repairs)
	r := newTestRunner(t, w, spec)
	r.quarantineFrom = r.s.now().Add(-time.Hour)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g1 := decodeLast(t, w)
	// b drains: its ranges go REVOKING, a's PENDING. A joiner c arrives
	// while that is in flight.
	b := leasedTask("b", g1.Generation, 0)
	b.State = store.TaskStateDraining
	w.tasks = []store.Task{leasedTask("a", g1.Generation, 0), b}
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g2 := decodeLast(t, w)
	b = leasedTask("b", g1.Generation, g2.Generation)
	b.State, b.FenceHeartbeatAge = store.TaskStateDraining, time.Second
	w.tasks = []store.Task{leasedTask("a", g2.Generation, 0), b, leasedTask("c", 0, 0)}
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g3 := decodeLast(t, w)
	if g3.Generation == g2.Generation {
		t.Fatal("a joiner during a handoff must still be balanced onto settled ranges")
	}
	keyspace.Overlay(g2, g3, func(seg keyspace.Segment) {
		if keyspace.InFlight(&keyspace.Assignment{Leased: true, Ranges: []keyspace.RangeAssignment{g2.Ranges[seg.A]}}) {
			if showA(&keyspace.Assignment{Ranges: []keyspace.RangeAssignment{g2.Ranges[seg.A]}}) !=
				showA(&keyspace.Assignment{Ranges: []keyspace.RangeAssignment{g3.Ranges[seg.B]}}) {
				t.Errorf("an in-flight range changed: %s -> %s", showA(&keyspace.Assignment{Ranges: []keyspace.RangeAssignment{g2.Ranges[seg.A]}}),
					showA(&keyspace.Assignment{Ranges: []keyspace.RangeAssignment{g3.Ranges[seg.B]}}))
			}
		}
	})
	if _, ok := states(g3)["c"]; !ok {
		t.Errorf("the joiner got nothing: %s", showA(g3))
	}
}

// TestLeasedRouterLoadSourcePinsInFlightRanges: a LEASED job with
// load_source "router" rebalances on the load routers reported while a
// handoff is in flight. The step consults the router source (not the
// rangelet one), the in-flight ranges stay exactly as they were, and the
// settled load is what moves.
func TestLeasedRouterLoadSourcePinsInFlightRanges(t *testing.T) {
	t.Run("hot", func(t *testing.T) { routerLoadDuringHandoff(t, 500) })
	// Control: with flat load the same step has nothing to move, so the
	// rebalance above is the router's report at work.
	t.Run("flat", func(t *testing.T) { routerLoadDuringHandoff(t, 1) })
}

func routerLoadDuringHandoff(t *testing.T, settledLoad float64) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0), leasedTask("c", 0, 0)}
	spec := leasedSpec()
	spec.Balancer, spec.LoadSource = "weighted-move", "router"
	spec.RebalanceInterval = durationpb.New(10 * time.Second)
	r := newTestRunner(t, w, spec)
	r.quarantineFrom = r.s.now().Add(-time.Hour)

	// Bootstrap over a, b and c, then c drains: its ranges go REVOKING and
	// move to a and b, so a handoff is in flight.
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g1 := decodeLast(t, w)
	c := leasedTask("c", g1.Generation, 0)
	c.State = store.TaskStateDraining
	w.tasks = []store.Task{leasedTask("a", g1.Generation, 0), leasedTask("b", g1.Generation, 0), c}
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g2 := decodeLast(t, w)
	if !keyspace.InFlight(g2) || !allIn(states(g2)["c"], keyspace.StateRevoking) {
		t.Fatalf("no handoff in flight after c drained: %s", showA(g2))
	}
	c = leasedTask("c", g1.Generation, g2.Generation)
	c.State, c.FenceHeartbeatAge = store.TaskStateDraining, time.Second
	w.tasks = []store.Task{leasedTask("a", g2.Generation, 0), leasedTask("b", g2.Generation, 0), c}

	// Routers report every range of g2: the settled ranges owned by a are
	// very hot, everything else is idle.
	hot := map[int]bool{}
	for i, rg := range g2.Ranges {
		if len(rg.Replicas) == 1 && rg.Replicas[0].Task == "a" && rg.Replicas[0].State == keyspace.StateActive {
			hot[i] = true
		}
	}
	if len(hot) == 0 {
		t.Fatalf("a holds no settled range in %s", showA(g2))
	}
	now := time.Now()
	var routerReports []store.RouterLoadReport
	for _, reporter := range []string{"envoy-0", "envoy-1"} {
		var ranges []*sharedv1.Range
		for i := range g2.Ranges {
			rg := g2.Range(i)
			load := 1.0
			if hot[i] {
				load = settledLoad
			}
			ranges = append(ranges, &sharedv1.Range{Start: rg.Start, End: rg.End, Load: load, Samples: 100})
		}
		routerReports = append(routerReports, store.RouterLoadReport{
			ReporterID: reporter, Incarnation: "inc-" + reporter, Generation: g2.Generation,
			WindowStart: now.Add(-10 * time.Second), WindowEnd: now, ReportedAt: now, Age: time.Second,
			Report: &sharedv1.LoadReport{Generation: g2.Generation, Ranges: ranges},
		})
	}
	w.m.ListRouterLoadReportsFunc = func(context.Context, string, time.Duration) ([]store.RouterLoadReport, error) {
		return routerReports, nil
	}
	// The rangelet source's reports must not be read (the mock errors if so).

	if err := r.step(t.Context(), trigRequested); err != nil {
		t.Fatal(err)
	}
	if n := w.m.Recorder.CallCount("ListRouterLoadReports"); n == 0 {
		t.Error("the router load source was never consulted")
	}
	if n := w.m.Recorder.CallCount("ListLoadReports"); n != 0 {
		t.Errorf("the rangelet load source was consulted %d times for a router-source job", n)
	}
	g3 := decodeLast(t, w)
	if settledLoad == 1 {
		if g3.Generation != g2.Generation {
			t.Errorf("flat load published generation %d:\n%s\n%s", g3.Generation, showA(g2), showA(g3))
		}
		return
	}
	if g3.Generation == g2.Generation {
		t.Fatalf("a load-driven rebalance during a handoff published nothing; hot settled ranges stayed put:\n%s", showA(g2))
	}
	if g3.Stats.Reason != reasonRequested {
		t.Errorf("reason = %q, want %q", g3.Stats.Reason, reasonRequested)
	}
	one := func(a *keyspace.Assignment, i int) string {
		return showA(&keyspace.Assignment{Ranges: []keyspace.RangeAssignment{a.Ranges[i]}})
	}
	movedSettled := false
	keyspace.Overlay(g2, g3, func(seg keyspace.Segment) {
		if seg.A < 0 || seg.B < 0 {
			return
		}
		before, after := one(g2, seg.A), one(g3, seg.B)
		if keyspace.InFlight(&keyspace.Assignment{Leased: true, Ranges: []keyspace.RangeAssignment{g2.Ranges[seg.A]}}) {
			if before != after {
				t.Errorf("an in-flight range changed: %s -> %s", before, after)
			}
		} else if before != after {
			movedSettled = true
		}
	})
	if !movedSettled {
		t.Errorf("the hot settled load did not move:\n%s\n%s", showA(g2), showA(g3))
	}
}

// TestLeasedFlappingTaskIneligible (review fix 17c): a task that restarts
// three times within five gaps is left out of the target.
func TestLeasedFlappingTaskIneligible(t *testing.T) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	r.quarantineFrom = r.s.now().Add(-time.Hour)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	for i := 2; i <= 4; i++ {
		b := leasedTask("b", 0, 0)
		b.Incarnation = fmt.Sprintf("inc-b-%d", i)
		w.tasks = []store.Task{leasedTask("a", 0, 0), b}
		if err := r.step(t.Context(), trigMembership); err != nil {
			t.Fatal(err)
		}
	}
	last := decodeLast(t, w)
	for _, sts := range states(last)["b"] {
		if sts != keyspace.StateRevoking {
			t.Fatalf("a flapping task keeps a replica in the target: %s", showA(last))
		}
	}
}

// TestLeasedSameNumberOtherContentIsRegression (design fix 29): the store's
// latest has the number this leader holds but another publish_id (a
// restore); the poll detects it and the leader starts over above it.
func TestLeasedSameNumberOtherContentIsRegression(t *testing.T) {
	w, fencings := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	r.quarantineFrom = r.s.now().Add(-time.Hour)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	held := decodeLast(t, w)
	// The database is restored to another assignment with the same number.
	w.mu.Lock()
	restored := proto.Clone(w.latest).(*sharedv1.Assignment)
	restored.PublishId = "another-history"
	w.latest = restored
	w.mu.Unlock()
	if err := r.step(t.Context(), trigPoll); err != nil {
		t.Fatal(err)
	}
	next := decodeLast(t, w)
	if next.Generation <= held.Generation {
		t.Fatalf("published %d, want a start-over above the reused %d", next.Generation, held.Generation)
	}
	if f := (*fencings)[len(*fencings)-1]; !f.FenceAll {
		t.Errorf("fencing = %+v, want the start-over's FenceAll", f)
	}
}

// TestLeasedStampsMinReplicas: a LEASED publish carries the job's min_replicas
// through the target, Plan and Reconcile, on the bootstrap and on the two-phase
// move of a departing task.
func TestLeasedStampsMinReplicas(t *testing.T) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	spec := leasedSpec()
	spec.MinReplicas, spec.MaxReplicas = 2, 3
	r := newTestRunner(t, w, spec)
	r.quarantineFrom = r.s.now().Add(-time.Hour)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g1 := decodeLast(t, w)
	if !g1.Leased || g1.MinReplicas != 2 {
		t.Fatalf("bootstrap: leased %v min_replicas %d, want true 2", g1.Leased, g1.MinReplicas)
	}

	b := leasedTask("b", g1.Generation, 0)
	b.State = store.TaskStateDraining
	w.tasks = []store.Task{leasedTask("a", g1.Generation, 0), b}
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if g2 := decodeLast(t, w); g2.Generation <= g1.Generation || g2.MinReplicas != 2 {
		t.Fatalf("handoff: min_replicas %d at generation %d, want 2", g2.MinReplicas, g2.Generation)
	}
}
