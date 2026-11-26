// GetJobStatus tests: authorization and the status assembled from the store.
package jobs_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/auth"
	"github.com/reliant-labs/forge/pkg/svcerr"
	"github.com/reliant-labs/forge/pkg/testkit"

	pb "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	jobs "github.com/reliant-labs/ranger/internal/handlers/jobs"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/config"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

const statusJobID = "job-1"

func dataplanePrincipal(jobID string) testkit.ClaimsOption {
	return testkit.WithClaims(auth.Claims{
		Role: "dataplane", Roles: []string{"dataplane"}, OrgID: jobID,
		Credential: auth.APIKeyCredential("abcd1234"),
	})
}

func clerkPrincipal(jobID string) testkit.ClaimsOption {
	return testkit.WithClaims(auth.Claims{
		Role: "clerk", Roles: []string{"clerk"}, OrgID: jobID,
		Credential: auth.APIKeyCredential("clerk1234"),
	})
}

func assertCode(t *testing.T, err error, want connect.Code) {
	t.Helper()
	if want == 0 {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}
	if err == nil {
		t.Fatalf("got nil error, want %v", want)
	}
	if got := svcerr.CodeV2(err); got != want {
		t.Fatalf("code = %v, want %v (err: %v)", got, want, err)
	}
}

func statusConfig() *config.Config {
	return &config.Config{Ranger: &config.RangerConfig{
		TaskTtl:           durationpb.New(15 * time.Second),
		HeartbeatInterval: durationpb.New(5 * time.Second),
	}}
}

// statusStore is a store holding one job with a lease, a two-slice assignment
// over three tasks and their reports.
func statusStore() *store.MockService {
	created := time.Unix(1_700_000_000, 0)
	m := &store.MockService{}
	m.ResolveJobFunc = func(_ context.Context, ns, name string) (store.Job, error) {
		if (ns == "" || ns == "default") && name == "web" {
			return store.Job{
				ID: statusJobID, Namespace: "default", Name: "web", Description: "the web tier",
				Spec: &pb.JobSpec{Balancer: "uniform"}, CreatedAt: created, UpdatedAt: created.Add(time.Hour),
			}, nil
		}
		return store.Job{}, store.ErrNotFound
	}
	m.GetLeaseFunc = func(context.Context, string) (store.Lease, error) {
		return store.Lease{JobID: statusJobID, Holder: "replica-a"}, nil
	}
	half := uint64(1) << 62
	m.LatestAssignmentFunc = func(context.Context, string) (*sharedv1.Assignment, store.AssignmentMeta, error) {
		a := &keyspace.Assignment{
			JobID: statusJobID, Generation: 7,
			Tasks: map[keyspace.TaskID]keyspace.Task{"a": {ID: "a"}, "b": {ID: "b"}},
			Slices: []keyspace.Slice{
				{Start: 0, Replicas: []keyspace.Replica{{Task: "a", Since: 7}}},
				{Start: half, Replicas: []keyspace.Replica{{Task: "a", Since: 7}, {Task: "b", Since: 7}}},
			},
		}
		pa, err := a.ToProto()
		if err != nil {
			panic(err)
		}
		pa.Stats = &sharedv1.AssignmentStats{Imbalance: 1.1, SliceCount: 2, TaskCount: 2, Reason: "membership"}
		return pa, store.AssignmentMeta{JobID: statusJobID, Generation: 7, CreatedAt: created.Add(2 * time.Hour)}, nil
	}
	start := time.Unix(1_700_000_100, 0)
	m.ListTasksFunc = func(context.Context, string) ([]store.Task, error) {
		return []store.Task{
			{TaskID: "b", Incarnation: "i2", Address: "b:1", Zone: "z2", Capacity: 2, State: store.TaskStateDraining, HeartbeatAge: 14 * time.Second, LastHeartbeatAt: start},
			{TaskID: "a", Incarnation: "i1", Address: "a:1", Zone: "z1", Capacity: 1, State: store.TaskStateActive, HeartbeatAge: time.Second, LastHeartbeatAt: start},
			{TaskID: "c", Incarnation: "i3", Address: "c:1", Capacity: 1, State: store.TaskStateActive, HeartbeatAge: 15 * time.Second, LastHeartbeatAt: start},
		}, nil
	}
	m.ListLoadReportsFunc = func(context.Context, string, time.Duration) ([]store.LoadReport, error) {
		return []store.LoadReport{
			{TaskID: "a", WindowStart: start, WindowEnd: start.Add(10 * time.Second), Report: &sharedv1.LoadReport{
				Slices: []*sharedv1.SliceLoad{{Start: 0, End: half, Load: 30}, {Start: half, End: 1 << 63, Load: 20}},
			}},
			{TaskID: "b", WindowStart: start, WindowEnd: start, Report: &sharedv1.LoadReport{
				Slices: []*sharedv1.SliceLoad{{Start: 0, End: 1 << 63, Load: 99}},
			}},
		}, nil
	}
	return m
}

func statusSvc(t *testing.T, st *store.MockService, opts ...jobs.TestOption) pbClient {
	t.Helper()
	opts = append([]jobs.TestOption{
		jobs.WithJobsDeps(jobs.Deps{Store: st, Config: statusConfig(), DB: &store.MockDatabase{}}),
	}, opts...)
	_, c := jobs.NewTestJobsServer(t, opts...)
	return c
}

type pbClient interface {
	GetJobStatus(context.Context, *pb.GetJobStatusRequest) (*pb.GetJobStatusResponse, error)
	CreateJob(context.Context, *pb.CreateJobRequest) (*pb.CreateJobResponse, error)
	UpdateJob(context.Context, *pb.UpdateJobRequest) (*pb.UpdateJobResponse, error)
	GetJob(context.Context, *pb.GetJobRequest) (*pb.GetJobResponse, error)
	DeleteJob(context.Context, *pb.DeleteJobRequest) (*pb.DeleteJobResponse, error)
	ListJobs(context.Context, *pb.ListJobsRequest) (*pb.ListJobsResponse, error)
}

func statusReq() *pb.GetJobStatusRequest {
	return &pb.GetJobStatusRequest{Job: &sharedv1.JobRef{Name: "web"}}
}

func TestGetJobStatus_Auth(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		opts []jobs.TestOption
		want connect.Code
	}{
		{"admin", nil, 0},
		{"dataplane for this job", []jobs.TestOption{jobs.WithPrincipal(dataplanePrincipal(statusJobID))}, 0},
		{"dataplane for every job", []jobs.TestOption{jobs.WithPrincipal(dataplanePrincipal(""))}, 0},
		{"dataplane for another job", []jobs.TestOption{jobs.WithPrincipal(dataplanePrincipal("job-2"))}, connect.CodePermissionDenied},
		{"clerk for this job", []jobs.TestOption{jobs.WithPrincipal(clerkPrincipal(statusJobID))}, 0},
		{"clerk for every job", []jobs.TestOption{jobs.WithPrincipal(clerkPrincipal(""))}, 0},
		{"clerk for another job", []jobs.TestOption{jobs.WithPrincipal(clerkPrincipal("job-2"))}, connect.CodePermissionDenied},
		{"token without admin role", []jobs.TestOption{jobs.WithPrincipal(testkit.WithRoles("viewer"))}, connect.CodePermissionDenied},
		{"anonymous", []jobs.TestOption{jobs.WithoutPrincipal()}, connect.CodeUnauthenticated},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := statusStore()
			_, err := statusSvc(t, st, tc.opts...).GetJobStatus(t.Context(), statusReq())
			assertCode(t, err, tc.want)
			if tc.want != 0 && st.CallCount("ListTasks") != 0 {
				t.Errorf("a refused caller read the job's tasks")
			}
		})
	}
}

func TestGetJobStatus_Assembles(t *testing.T) {
	t.Parallel()
	resp, err := statusSvc(t, statusStore()).GetJobStatus(t.Context(), statusReq())
	if err != nil {
		t.Fatal(err)
	}
	created := time.Unix(1_700_000_000, 0)

	j := resp.GetJob()
	if j.GetId() != statusJobID || j.GetNamespace() != "default" || j.GetName() != "web" || j.GetDescription() != "the web tier" ||
		j.GetSpec().GetBalancer() != "uniform" || !j.GetCreatedAt().AsTime().Equal(created) || !j.GetUpdatedAt().AsTime().Equal(created.Add(time.Hour)) {
		t.Errorf("job = %v", j)
	}
	if resp.GetLeader() != "replica-a" {
		t.Errorf("leader = %q, want replica-a", resp.GetLeader())
	}
	if resp.GetGeneration() != 7 || !resp.GetGenerationCreatedAt().AsTime().Equal(created.Add(2*time.Hour)) {
		t.Errorf("generation = %d at %v", resp.GetGeneration(), resp.GetGenerationCreatedAt().AsTime())
	}
	if s := resp.GetStats(); s.GetImbalance() != 1.1 || s.GetReason() != "membership" {
		t.Errorf("stats = %v", s)
	}

	byID := map[string]*pb.TaskStatus{}
	var order []string
	for _, ts := range resp.GetTasks() {
		byID[ts.GetTaskId()] = ts
		order = append(order, ts.GetTaskId())
	}
	if len(order) != 3 || order[0] != "a" || order[1] != "b" || order[2] != "c" {
		t.Fatalf("task order = %v, want [a b c]", order)
	}
	tests := []struct {
		id        string
		live      bool
		draining  bool
		slices    uint32
		load      float64
		zone      string
		capacity  float64
		address   string
		inc       string
		hasHBTime bool
	}{
		{"a", true, false, 2, 5, "z1", 1, "a:1", "i1", true}, // 50 load over 10s
		{"b", true, true, 1, 0, "z2", 2, "b:1", "i2", true},  // zero window: rate 0
		{"c", false, false, 0, 0, "", 1, "c:1", "i3", true},  // heartbeat age == ttl: not live; no report
	}
	for _, tc := range tests {
		ts := byID[tc.id]
		if ts.GetLive() != tc.live || ts.GetDraining() != tc.draining || ts.GetSliceCount() != tc.slices || ts.GetLoad() != tc.load ||
			ts.GetZone() != tc.zone || ts.GetCapacity() != tc.capacity || ts.GetAddress() != tc.address || ts.GetIncarnation() != tc.inc ||
			(ts.GetLastHeartbeatAt() != nil) != tc.hasHBTime {
			t.Errorf("task %s = %v", tc.id, ts)
		}
	}
	if got, want := byID["a"].GetLastHeartbeatAt().AsTime(), time.Unix(1_700_000_100, 0); !got.Equal(want) {
		t.Errorf("last_heartbeat_at = %v, want %v", got, want)
	}
}

func TestGetJobStatus_JobTaskTTLOverridesServerDefault(t *testing.T) {
	t.Parallel()
	st := statusStore()
	base := st.ResolveJobFunc
	st.ResolveJobFunc = func(ctx context.Context, ns, name string) (store.Job, error) {
		j, err := base(ctx, ns, name)
		j.Spec = &pb.JobSpec{TaskTtl: durationpb.New(30 * time.Second)}
		return j, err
	}
	resp, err := statusSvc(t, st).GetJobStatus(t.Context(), statusReq())
	if err != nil {
		t.Fatal(err)
	}
	for _, ts := range resp.GetTasks() {
		if !ts.GetLive() {
			t.Errorf("task %s not live under a 30s task_ttl (age < 30s)", ts.GetTaskId())
		}
	}
}

func TestGetJobStatus_Unled_NoAssignment(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		setup func(*store.MockService)
	}{
		{"no lease ever", func(m *store.MockService) {
			m.GetLeaseFunc = func(context.Context, string) (store.Lease, error) { return store.Lease{}, store.ErrNotFound }
		}},
		{"expired lease", func(m *store.MockService) {
			m.GetLeaseFunc = func(context.Context, string) (store.Lease, error) {
				return store.Lease{Holder: "replica-a", Expired: true}, nil
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := statusStore()
			tc.setup(st)
			st.LatestAssignmentFunc = func(context.Context, string) (*sharedv1.Assignment, store.AssignmentMeta, error) {
				return nil, store.AssignmentMeta{}, store.ErrNotFound
			}
			resp, err := statusSvc(t, st).GetJobStatus(t.Context(), statusReq())
			if err != nil {
				t.Fatal(err)
			}
			if resp.GetLeader() != "" || resp.GetGeneration() != 0 || resp.GetGenerationCreatedAt() != nil || resp.GetStats() != nil {
				t.Errorf("response = %v, want no leader, generation, stats", resp)
			}
			for _, ts := range resp.GetTasks() {
				if ts.GetSliceCount() != 0 {
					t.Errorf("task %s slice_count = %d without an assignment", ts.GetTaskId(), ts.GetSliceCount())
				}
			}
		})
	}
}

func TestGetJobStatus_Errors(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	tests := []struct {
		name  string
		req   *pb.GetJobStatusRequest
		setup func(*store.MockService)
		want  connect.Code
	}{
		{"no job", &pb.GetJobStatusRequest{}, nil, connect.CodeInvalidArgument},
		{"unknown job", &pb.GetJobStatusRequest{Job: &sharedv1.JobRef{Name: "nope"}}, nil, connect.CodeNotFound},
		{"lease failure", statusReq(), func(m *store.MockService) {
			m.GetLeaseFunc = func(context.Context, string) (store.Lease, error) { return store.Lease{}, boom }
		}, connect.CodeInternal},
		{"assignment failure", statusReq(), func(m *store.MockService) {
			m.LatestAssignmentFunc = func(context.Context, string) (*sharedv1.Assignment, store.AssignmentMeta, error) {
				return nil, store.AssignmentMeta{}, boom
			}
		}, connect.CodeInternal},
		{"tasks failure", statusReq(), func(m *store.MockService) {
			m.ListTasksFunc = func(context.Context, string) ([]store.Task, error) { return nil, boom }
		}, connect.CodeInternal},
		{"load reports failure", statusReq(), func(m *store.MockService) {
			m.ListLoadReportsFunc = func(context.Context, string, time.Duration) ([]store.LoadReport, error) { return nil, boom }
		}, connect.CodeInternal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := statusStore()
			if tc.setup != nil {
				tc.setup(st)
			}
			_, err := statusSvc(t, st).GetJobStatus(t.Context(), tc.req)
			assertCode(t, err, tc.want)
		})
	}
}

func TestGetJobStatus_IncarnationsAreAdminOnly(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		opts    []jobs.TestOption
		wantInc bool
	}{
		{"admin", nil, true},
		{"dataplane", []jobs.TestOption{jobs.WithPrincipal(dataplanePrincipal(statusJobID))}, false},
		{"unscoped dataplane", []jobs.TestOption{jobs.WithPrincipal(dataplanePrincipal(""))}, false},
		{"clerk", []jobs.TestOption{jobs.WithPrincipal(clerkPrincipal(statusJobID))}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp, err := statusSvc(t, statusStore(), tc.opts...).GetJobStatus(t.Context(), statusReq())
			if err != nil {
				t.Fatal(err)
			}
			if len(resp.GetTasks()) != 3 {
				t.Fatalf("tasks = %d, want 3", len(resp.GetTasks()))
			}
			for _, ts := range resp.GetTasks() {
				if got := ts.GetIncarnation() != ""; got != tc.wantInc {
					t.Errorf("task %s incarnation = %q, visible=%v want %v", ts.GetTaskId(), ts.GetIncarnation(), got, tc.wantInc)
				}
				if ts.GetAddress() == "" {
					t.Errorf("task %s lost its address", ts.GetTaskId())
				}
			}
		})
	}
}

// TestGetJobStatus_SliceCountsLargeAssignment checks the per-task counts on
// an assignment where every task holds a different, known number of slices.
func TestGetJobStatus_SliceCountsLargeAssignment(t *testing.T) {
	t.Parallel()
	const nTasks, nSlices = 300, 6000
	a := &keyspace.Assignment{
		JobID: statusJobID, Generation: 3,
		Tasks: make(map[keyspace.TaskID]keyspace.Task, nTasks),
	}
	want := make(map[string]uint32, nTasks)
	tid := func(i int) keyspace.TaskID { return keyspace.TaskID(fmt.Sprintf("t%03d", i)) }
	for i := 0; i < nTasks; i++ {
		a.Tasks[tid(i)] = keyspace.Task{ID: tid(i)}
	}
	step := keyspace.Size / nSlices
	for i := 0; i < nSlices; i++ {
		// Slice i is held by task i%nTasks, and every 7th slice also by the
		// next task: tasks end up with unequal counts.
		reps := []keyspace.Replica{{Task: tid(i % nTasks), Since: 3}}
		want[string(tid(i%nTasks))]++
		if i%7 == 0 {
			next := tid((i + 1) % nTasks)
			reps = append(reps, keyspace.Replica{Task: next, Since: 3})
			want[string(next)]++
		}
		a.Slices = append(a.Slices, keyspace.Slice{Start: uint64(i) * step, Replicas: reps})
	}
	pa, err := a.ToProto()
	if err != nil {
		t.Fatal(err)
	}
	st := statusStore()
	st.LatestAssignmentFunc = func(context.Context, string) (*sharedv1.Assignment, store.AssignmentMeta, error) {
		return pa, store.AssignmentMeta{JobID: statusJobID, Generation: 3}, nil
	}
	st.ListTasksFunc = func(context.Context, string) ([]store.Task, error) {
		out := make([]store.Task, 0, nTasks+1)
		for i := 0; i < nTasks; i++ {
			out = append(out, store.Task{TaskID: string(tid(i)), HeartbeatAge: time.Second})
		}
		return append(out, store.Task{TaskID: "unassigned"}), nil
	}
	st.ListLoadReportsFunc = func(context.Context, string, time.Duration) ([]store.LoadReport, error) { return nil, nil }
	resp, err := statusSvc(t, st).GetJobStatus(t.Context(), statusReq())
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetTasks()) != nTasks+1 {
		t.Fatalf("tasks = %d, want %d", len(resp.GetTasks()), nTasks+1)
	}
	for _, ts := range resp.GetTasks() {
		if got := ts.GetSliceCount(); got != want[ts.GetTaskId()] {
			t.Errorf("task %s slice_count = %d, want %d", ts.GetTaskId(), got, want[ts.GetTaskId()])
		}
	}
}
