package tasks_test

import (
	"context"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	pb "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

// leasedJobStore is jobStore with the job made LEASED.
func leasedJobStore() *store.MockService {
	m := jobStore()
	m.ResolveJobFunc = func(_ context.Context, ns, name string) (store.Job, error) {
		return store.Job{ID: testJobID, Namespace: "default", Name: "web",
			Spec: &jobsv1.JobSpec{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED}}, nil
	}
	return m
}

func TestHeartbeatLeasedRefusesUnawareTasks(t *testing.T) {
	st := leasedJobStore()
	_, err := newSvc(t, st).Heartbeat(adminCtx(t), validHeartbeat())
	assertCode(t, err, connect.CodeFailedPrecondition)
	if st.CallCount("Heartbeat") != 0 {
		t.Error("a heartbeat that ignores leases reached the store of a LEASED job")
	}
}

func TestHeartbeatLeasedGrantsLease(t *testing.T) {
	st := leasedJobStore()
	var gotIn store.HeartbeatInput
	st.HeartbeatFunc = func(_ context.Context, _ string, in store.HeartbeatInput, _ *sharedv1.LoadReport) (store.HeartbeatResult, error) {
		gotIn = in
		return store.HeartbeatResult{Task: store.Task{LeaseFence: 12}, FenceReached: true}, nil
	}
	var events []store.JobEvent
	st.NotifyJobFunc = func(_ context.Context, _ string, ev store.JobEvent) error {
		events = append(events, ev)
		return nil
	}
	req := validHeartbeat()
	req.LeaseAware = true
	resp, err := newSvc(t, st).Heartbeat(adminCtx(t), req)
	if err != nil {
		t.Fatal(err)
	}
	l := resp.GetLease()
	if l.GetValidFor().AsDuration() != 10*time.Second || l.GetMinGeneration() != 12 || l.GetJobId() != testJobID {
		t.Errorf("lease = %v, want 10s (2/3 of the 15s ttl) from fence 12 for %s", l, testJobID)
	}
	if gotIn.LeaseGap != 10500*time.Millisecond {
		t.Errorf("store lease gap = %v, want lease + 500ms", gotIn.LeaseGap)
	}
	if len(events) != 1 || events[0] != store.JobEventHandoff {
		t.Errorf("events = %v, want one handoff wake-up for the acknowledged fence", events)
	}

	// Superseded heartbeats get no lease.
	st.HeartbeatFunc = func(context.Context, string, store.HeartbeatInput, *sharedv1.LoadReport) (store.HeartbeatResult, error) {
		return store.HeartbeatResult{Superseded: true}, nil
	}
	resp, err = newSvc(t, st).Heartbeat(adminCtx(t), req)
	if err != nil || resp.GetLease() != nil || !resp.GetSuperseded() {
		t.Errorf("superseded = %v, %v; want no lease", resp, err)
	}
}

func TestHeartbeatEventualHasNoLease(t *testing.T) {
	st := jobStore()
	req := validHeartbeat()
	req.LeaseAware = true // a lease-aware SDK in an eventual job is fine
	resp, err := newSvc(t, st).Heartbeat(adminCtx(t), req)
	if err != nil || resp.GetLease() != nil {
		t.Errorf("eventual heartbeat = %v, %v; want no lease", resp, err)
	}
	var _ *pb.Lease = resp.GetLease()
}

// TestHeartbeatLeasedRegressedGetsNoLease (review fix 14): a task reporting
// a generation above the stored history (a restored database) is refused a
// lease, and the leader is woken.
func TestHeartbeatLeasedRegressedGetsNoLease(t *testing.T) {
	st := leasedJobStore()
	st.LatestAssignmentMetaFunc = func(context.Context, string) (store.AssignmentMeta, error) {
		return store.AssignmentMeta{Generation: 10}, nil
	}
	st.HeartbeatFunc = func(context.Context, string, store.HeartbeatInput, *sharedv1.LoadReport) (store.HeartbeatResult, error) {
		return store.HeartbeatResult{Task: store.Task{LeaseFence: 3}}, nil
	}
	notified := 0
	st.NotifyJobFunc = func(context.Context, string, store.JobEvent) error { notified++; return nil }
	req := validHeartbeat()
	req.LeaseAware, req.AppliedGeneration = true, 15
	resp, err := newSvc(t, st).Heartbeat(adminCtx(t), req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetLease() != nil {
		t.Errorf("a task holding generation 15 over a stored history ending at 10 got a lease: %v", resp.GetLease())
	}
	if notified == 0 {
		t.Error("the leader was not woken about the regression")
	}
	req.AppliedGeneration = 10
	if resp, _ = newSvc(t, st).Heartbeat(adminCtx(t), req); resp.GetLease() == nil {
		t.Error("a task within the stored history gets its lease")
	}
}

// TestHeartbeatLeasedRequiresStoredPublishID (design fix 25): after a
// restore one generation number can name two assignments, so a lease is
// granted only for the stored assignment of the reported generation.
func TestHeartbeatLeasedRequiresStoredPublishID(t *testing.T) {
	st := leasedJobStore()
	st.LatestAssignmentMetaFunc = func(context.Context, string) (store.AssignmentMeta, error) {
		return store.AssignmentMeta{Generation: 48, PublishID: "new-48"}, nil
	}
	st.AssignmentMetaAtFunc = func(_ context.Context, _ string, gen uint64) (store.AssignmentMeta, error) {
		if gen == 40 {
			return store.AssignmentMeta{Generation: 40, PublishID: "p-40"}, nil
		}
		return store.AssignmentMeta{}, store.ErrNotFound
	}
	st.HeartbeatFunc = func(context.Context, string, store.HeartbeatInput, *sharedv1.LoadReport) (store.HeartbeatResult, error) {
		return store.HeartbeatResult{Task: store.Task{LeaseFence: 48}}, nil
	}
	for _, tc := range []struct {
		name      string
		gen       uint64
		id        string
		wantLease bool
	}{
		{"holds nothing yet", 0, "", true},
		{"the stored latest", 48, "new-48", true},
		{"the old history's gen 48", 48, "old-48", false},
		{"a stored older generation", 40, "p-40", true},
		{"an older generation with another id", 40, "x", false},
		{"a pruned or unknown generation", 30, "p-30", false},
	} {
		req := validHeartbeat()
		req.LeaseAware, req.AppliedGeneration, req.AppliedPublishId = true, tc.gen, tc.id
		resp, err := newSvc(t, st).Heartbeat(adminCtx(t), req)
		if err != nil {
			t.Fatal(err)
		}
		if got := resp.GetLease() != nil; got != tc.wantLease {
			t.Errorf("%s: lease granted = %v, want %v", tc.name, got, tc.wantLease)
		}
	}
}
