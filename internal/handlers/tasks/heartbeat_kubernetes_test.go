package tasks_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/structpb"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	pb "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

// kubeJobStore is jobStore with the job's membership from Kubernetes.
func kubeJobStore(t *testing.T) *store.MockService {
	t.Helper()
	params, err := structpb.NewStruct(map[string]any{"namespace": "shop", "service": "web"})
	if err != nil {
		t.Fatal(err)
	}
	m := jobStore()
	m.ResolveJobFunc = func(context.Context, string, string) (store.Job, error) {
		return store.Job{ID: testJobID, Namespace: "default", Name: "web",
			Spec: &jobsv1.JobSpec{MembershipSource: "kubernetes", MembershipSourceParams: params}}, nil
	}
	return m
}

func TestHeartbeatKubernetesRecordsLoadOnly(t *testing.T) {
	st := kubeJobStore(t)
	var gotTask string
	var gotApplied uint64
	var gotLoad *sharedv1.LoadReport
	st.RecordMemberReportFunc = func(_ context.Context, _ string, taskID string, _ time.Time, applied uint64, load *sharedv1.LoadReport) (bool, error) {
		gotTask, gotApplied, gotLoad = taskID, applied, load
		return true, nil
	}
	req := validHeartbeat()
	req.AppliedGeneration = 0
	resp, err := newSvc(t, st).Heartbeat(adminCtx(t), req)
	if err != nil {
		t.Fatal(err)
	}
	if st.CallCount("Heartbeat") != 0 {
		t.Fatal("a heartbeat changed membership of a kubernetes job")
	}
	if gotTask != "pod-a" || gotApplied != 0 || gotLoad == nil {
		t.Fatalf("member report = %q %d %v", gotTask, gotApplied, gotLoad)
	}
	if resp.GetSuperseded() || resp.GetLease() != nil || resp.GetHeartbeatInterval().AsDuration() <= 0 {
		t.Fatalf("response = %v", resp)
	}
	if st.CallCount("NotifyJob") != 0 {
		t.Fatal("a load-only heartbeat woke the leader")
	}

	// A task that is not a member is answered normally; nothing is stored.
	st.RecordMemberReportFunc = func(context.Context, string, string, time.Time, uint64, *sharedv1.LoadReport) (bool, error) {
		return false, nil
	}
	if _, err := newSvc(t, st).Heartbeat(adminCtx(t), req); err != nil {
		t.Fatalf("non-member heartbeat: %v", err)
	}
}

func TestDeregisterKubernetesIsANoOp(t *testing.T) {
	st := kubeJobStore(t)
	_, err := newSvc(t, st).Deregister(adminCtx(t), &pb.DeregisterRequest{
		Job: &sharedv1.JobRef{Name: "web"}, TaskId: "pod-a", Incarnation: "inc-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if st.CallCount("Deregister") != 0 || st.CallCount("NotifyJob") != 0 {
		t.Fatal("Deregister touched a kubernetes job's membership")
	}
}
