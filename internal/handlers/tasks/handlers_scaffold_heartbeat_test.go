// Heartbeat tests: authorization, validation, membership notification and the
// response a task reads its schedule from.
package tasks_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/reliant-labs/forge/pkg/auth"
	"github.com/reliant-labs/forge/pkg/svcerr"
	"github.com/reliant-labs/forge/pkg/testkit"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	pb "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	tasks "github.com/reliant-labs/ranger/internal/handlers/tasks"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

const testJobID = "job-1"

// testConfig pins the server-wide timing knobs the handler reads.
func testConfig() *config.Config {
	return &config.Config{Ranger: &config.RangerConfig{
		TaskTtl:           durationpb.New(15 * time.Second),
		HeartbeatInterval: durationpb.New(5 * time.Second),
	}}
}

// jobStore is a store whose only job is testJobID, named web in the default
// namespace.
func jobStore() *store.MockService {
	m := &store.MockService{}
	m.ResolveJobFunc = func(_ context.Context, ns, name string) (store.Job, error) {
		if (ns == "" || ns == "default") && name == "web" {
			return store.Job{ID: testJobID, Namespace: "default", Name: "web", Spec: &jobsv1.JobSpec{}}, nil
		}
		return store.Job{}, store.ErrNotFound
	}
	m.NotifyJobFunc = func(context.Context, string, store.JobEvent) error { return nil }
	m.LatestAssignmentMetaFunc = func(context.Context, string) (store.AssignmentMeta, error) {
		return store.AssignmentMeta{}, store.ErrNotFound
	}
	m.HeartbeatFunc = func(context.Context, string, store.HeartbeatInput, *sharedv1.LoadReport) (store.HeartbeatResult, error) {
		return store.HeartbeatResult{}, nil
	}
	return m
}

func newSvc(t *testing.T, st *store.MockService) *tasks.Service {
	t.Helper()
	return tasks.NewTestTasks(t, tasks.WithTasksDeps(tasks.Deps{Store: st, Config: testConfig()}))
}

func adminCtx(t *testing.T) context.Context { return tasks.AuthedContext(t) }

func dataplaneCtx(t *testing.T, jobID string) context.Context {
	return tasks.AuthedContext(t, testkit.WithClaims(auth.Claims{
		Role: "dataplane", Roles: []string{"dataplane"}, OrgID: jobID,
		Credential: auth.APIKeyCredential("abcd1234"),
	}))
}

func routingCtx(t *testing.T, jobID string) context.Context {
	return tasks.AuthedContext(t, testkit.WithClaims(auth.Claims{
		Role: "routing", Roles: []string{"routing"}, OrgID: jobID,
		Credential: auth.APIKeyCredential("routing1234"),
	}))
}

func viewerCtx(t *testing.T) context.Context {
	return tasks.AuthedContext(t, testkit.WithRoles("viewer"))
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

func validHeartbeat() *pb.HeartbeatRequest {
	return &pb.HeartbeatRequest{
		Job:         &sharedv1.JobRef{Name: "web"},
		TaskId:      "pod-a",
		Incarnation: "inc-1",
		Address:     "10.0.0.1:9000",
		Capacity:    2,
		Zone:        "z1",
		State:       pb.TaskState_TASK_STATE_DRAINING,
		Load:        validLoad(),
	}
}

// validLoad is a well-formed load report: a one-second window over the whole
// key space, in two ranges.
func validLoad() *sharedv1.LoadReport {
	now := time.Now()
	return &sharedv1.LoadReport{
		Generation:  3,
		WindowStart: timestamppb.New(now.Add(-time.Second)),
		WindowEnd:   timestamppb.New(now),
		Ranges: []*sharedv1.Range{
			{Start: 0, End: 1 << 62, Load: 10},
			{Start: 1 << 62, End: keyspace.Size, Load: 5},
		},
	}
}

// labels builds n labels whose keys are keyLen bytes and values valLen bytes.
func labels(n, keyLen, valLen int) map[string]string {
	m := make(map[string]string, n)
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("%0*d", keyLen, i)
		m[k[len(k)-keyLen:]] = strings.Repeat("v", valLen)
	}
	return m
}

func TestHeartbeat_Auth(t *testing.T) {
	t.Parallel()
	anon := context.Background()
	tests := []struct {
		name string
		ctx  func(*testing.T) context.Context
		job  string
		want connect.Code
	}{
		{"admin", adminCtx, "web", 0},
		{"dataplane for this job", func(t *testing.T) context.Context { return dataplaneCtx(t, testJobID) }, "web", 0},
		{"dataplane for every job", func(t *testing.T) context.Context { return dataplaneCtx(t, "") }, "web", 0},
		{"dataplane for another job", func(t *testing.T) context.Context { return dataplaneCtx(t, "job-2") }, "web", connect.CodePermissionDenied},
		{"routing for this job", func(t *testing.T) context.Context { return routingCtx(t, testJobID) }, "web", connect.CodePermissionDenied},
		{"routing for every job", func(t *testing.T) context.Context { return routingCtx(t, "") }, "web", connect.CodePermissionDenied},
		{"routing for another job, unknown name", func(t *testing.T) context.Context { return routingCtx(t, "job-2") }, "nope", connect.CodePermissionDenied},
		{"dataplane for another job, unknown name", func(t *testing.T) context.Context { return dataplaneCtx(t, "job-2") }, "nope", connect.CodePermissionDenied},
		{"admin, unknown job", adminCtx, "nope", connect.CodeNotFound},
		{"token without admin role", viewerCtx, "web", connect.CodePermissionDenied},
		{"anonymous", func(*testing.T) context.Context { return anon }, "web", connect.CodeUnauthenticated},
		{"empty job name", adminCtx, "", connect.CodeInvalidArgument},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			req := validHeartbeat()
			req.Job.Name = tc.job
			_, err := newSvc(t, st).Heartbeat(tc.ctx(t), req)
			assertCode(t, err, tc.want)
			if tc.want != 0 && st.CallCount("Heartbeat") != 0 {
				t.Errorf("a refused caller reached Store.Heartbeat")
			}
		})
	}
}

func TestHeartbeat_Validation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*pb.HeartbeatRequest)
		want   connect.Code
	}{
		{"valid", func(*pb.HeartbeatRequest) {}, 0},
		{"unspecified state", func(r *pb.HeartbeatRequest) { r.State = pb.TaskState_TASK_STATE_UNSPECIFIED }, 0},
		{"zero capacity", func(r *pb.HeartbeatRequest) { r.Capacity = 0 }, 0},
		{"max length task_id", func(r *pb.HeartbeatRequest) { r.TaskId = strings.Repeat("a", 253) }, 0},
		{"empty task_id", func(r *pb.HeartbeatRequest) { r.TaskId = "" }, connect.CodeInvalidArgument},
		{"long task_id", func(r *pb.HeartbeatRequest) { r.TaskId = strings.Repeat("a", 254) }, connect.CodeInvalidArgument},
		{"empty incarnation", func(r *pb.HeartbeatRequest) { r.Incarnation = "" }, connect.CodeInvalidArgument},
		{"long incarnation", func(r *pb.HeartbeatRequest) { r.Incarnation = strings.Repeat("a", 129) }, connect.CodeInvalidArgument},
		{"empty address", func(r *pb.HeartbeatRequest) { r.Address = "" }, connect.CodeInvalidArgument},
		{"long address", func(r *pb.HeartbeatRequest) { r.Address = strings.Repeat("a", 256) }, connect.CodeInvalidArgument},
		{"negative capacity", func(r *pb.HeartbeatRequest) { r.Capacity = -1 }, connect.CodeInvalidArgument},
		{"NaN capacity", func(r *pb.HeartbeatRequest) { r.Capacity = math.NaN() }, connect.CodeInvalidArgument},
		{"infinite capacity", func(r *pb.HeartbeatRequest) { r.Capacity = math.Inf(1) }, connect.CodeInvalidArgument},
		{"unknown state", func(r *pb.HeartbeatRequest) { r.State = 99 }, connect.CodeInvalidArgument},
		{"max length zone", func(r *pb.HeartbeatRequest) { r.Zone = strings.Repeat("z", 63) }, 0},
		{"long zone", func(r *pb.HeartbeatRequest) { r.Zone = strings.Repeat("z", 64) }, connect.CodeInvalidArgument},
		{"64 labels", func(r *pb.HeartbeatRequest) { r.Labels = labels(64, 63, 256) }, 0},
		{"65 labels", func(r *pb.HeartbeatRequest) { r.Labels = labels(65, 3, 1) }, connect.CodeInvalidArgument},
		{"max length label key", func(r *pb.HeartbeatRequest) { r.Labels = labels(1, 63, 1) }, 0},
		{"long label key", func(r *pb.HeartbeatRequest) { r.Labels = labels(1, 64, 1) }, connect.CodeInvalidArgument},
		{"empty label key", func(r *pb.HeartbeatRequest) { r.Labels = map[string]string{"": "v"} }, connect.CodeInvalidArgument},
		{"max length label value", func(r *pb.HeartbeatRequest) { r.Labels = labels(1, 1, 256) }, 0},
		{"long label value", func(r *pb.HeartbeatRequest) { r.Labels = labels(1, 1, 257) }, connect.CodeInvalidArgument},
		{"started_at now", func(r *pb.HeartbeatRequest) { r.StartedAt = timestamppb.Now() }, 0},
		{"started_at just inside the skew", func(r *pb.HeartbeatRequest) {
			r.StartedAt = timestamppb.New(time.Now().Add(4 * time.Minute))
		}, 0},
		{"started_at beyond the skew", func(r *pb.HeartbeatRequest) {
			r.StartedAt = timestamppb.New(time.Now().Add(6 * time.Minute))
		}, connect.CodeInvalidArgument},
		{"started_at out of range", func(r *pb.HeartbeatRequest) {
			r.StartedAt = &timestamppb.Timestamp{Seconds: 1 << 60}
		}, connect.CodeInvalidArgument},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			st.HeartbeatFunc = func(context.Context, string, store.HeartbeatInput, *sharedv1.LoadReport) (store.HeartbeatResult, error) {
				return store.HeartbeatResult{}, nil
			}
			req := validHeartbeat()
			tc.mutate(req)
			_, err := newSvc(t, st).Heartbeat(adminCtx(t), req)
			assertCode(t, err, tc.want)
			if tc.want != 0 && st.CallCount("Heartbeat") != 0 {
				t.Errorf("an invalid heartbeat reached the store")
			}
		})
	}
}

func TestHeartbeat_PassesInputToStore(t *testing.T) {
	t.Parallel()
	st := jobStore()
	var gotJob string
	var gotIn store.HeartbeatInput
	var gotLoad *sharedv1.LoadReport
	st.HeartbeatFunc = func(_ context.Context, job string, in store.HeartbeatInput, l *sharedv1.LoadReport) (store.HeartbeatResult, error) {
		gotJob, gotIn, gotLoad = job, in, l
		return store.HeartbeatResult{}, nil
	}
	req := validHeartbeat()
	req.Labels = map[string]string{"k": "v"}
	req.AppliedGeneration = 7
	if _, err := newSvc(t, st).Heartbeat(adminCtx(t), req); err != nil {
		t.Fatal(err)
	}
	want := store.HeartbeatInput{
		TaskID: "pod-a", Incarnation: "inc-1", Address: "10.0.0.1:9000", Capacity: 2, Zone: "z1",
		Labels: map[string]string{"k": "v"}, State: store.TaskStateDraining, AppliedGeneration: 7,
	}
	if gotJob != testJobID || gotIn.TaskID != want.TaskID || gotIn.Incarnation != want.Incarnation ||
		gotIn.Address != want.Address || gotIn.Capacity != want.Capacity || gotIn.Zone != want.Zone ||
		gotIn.State != want.State || gotIn.AppliedGeneration != want.AppliedGeneration || gotIn.Labels["k"] != "v" {
		t.Errorf("Store.Heartbeat(%q, %+v), want job %q input %+v", gotJob, gotIn, testJobID, want)
	}
	if gotLoad != req.Load {
		t.Errorf("load report not forwarded: got %v", gotLoad)
	}
}

func TestHeartbeat_NotifiesOnMembershipChange(t *testing.T) {
	t.Parallel()
	ttl := 15 * time.Second
	tests := []struct {
		name       string
		res        store.HeartbeatResult
		wantNotify bool
	}{
		{"plain refresh", store.HeartbeatResult{PreviousHeartbeatAge: time.Second}, false},
		{"just under ttl", store.HeartbeatResult{PreviousHeartbeatAge: ttl - time.Nanosecond}, false},
		{"joined", store.HeartbeatResult{Joined: true, Changed: true}, true},
		{"changed", store.HeartbeatResult{Changed: true, PreviousHeartbeatAge: time.Second}, true},
		{"back from the dead", store.HeartbeatResult{PreviousHeartbeatAge: ttl}, true},
		{"long dead", store.HeartbeatResult{PreviousHeartbeatAge: time.Hour}, true},
		{"joined without change, age zero", store.HeartbeatResult{Joined: true}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			st.HeartbeatFunc = func(context.Context, string, store.HeartbeatInput, *sharedv1.LoadReport) (store.HeartbeatResult, error) {
				return tc.res, nil
			}
			if _, err := newSvc(t, st).Heartbeat(adminCtx(t), validHeartbeat()); err != nil {
				t.Fatal(err)
			}
			got := st.CallCount("NotifyJob")
			if (got == 1) != tc.wantNotify || got > 1 {
				t.Errorf("NotifyJob called %d times, want notify=%v", got, tc.wantNotify)
			}
		})
	}
}

func TestHeartbeat_NotifyEventIsMembership(t *testing.T) {
	t.Parallel()
	st := jobStore()
	st.HeartbeatFunc = func(context.Context, string, store.HeartbeatInput, *sharedv1.LoadReport) (store.HeartbeatResult, error) {
		return store.HeartbeatResult{Changed: true, Joined: true}, nil
	}
	var gotJob string
	var gotEvent store.JobEvent
	st.NotifyJobFunc = func(_ context.Context, job string, ev store.JobEvent) error {
		gotJob, gotEvent = job, ev
		return nil
	}
	if _, err := newSvc(t, st).Heartbeat(adminCtx(t), validHeartbeat()); err != nil {
		t.Fatal(err)
	}
	if gotJob != testJobID || gotEvent != store.JobEventMembership {
		t.Errorf("NotifyJob(%q, %q), want (%q, %q)", gotJob, gotEvent, testJobID, store.JobEventMembership)
	}
}

func TestHeartbeat_NotifyFailureIsNotReturned(t *testing.T) {
	t.Parallel()
	st := jobStore()
	st.HeartbeatFunc = func(context.Context, string, store.HeartbeatInput, *sharedv1.LoadReport) (store.HeartbeatResult, error) {
		return store.HeartbeatResult{Changed: true}, nil
	}
	st.NotifyJobFunc = func(context.Context, string, store.JobEvent) error { return errors.New("pg down") }
	if _, err := newSvc(t, st).Heartbeat(adminCtx(t), validHeartbeat()); err != nil {
		t.Fatalf("Heartbeat = %v, want nil: the leader's poll is the backstop", err)
	}
	if st.CallCount("NotifyJob") != 1 {
		t.Errorf("NotifyJob not attempted")
	}
}

func TestHeartbeat_StoreErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		setup func(*store.MockService)
		want  connect.Code
	}{
		{"heartbeat invalid", func(s *store.MockService) {
			s.HeartbeatFunc = func(context.Context, string, store.HeartbeatInput, *sharedv1.LoadReport) (store.HeartbeatResult, error) {
				return store.HeartbeatResult{}, store.ErrInvalid
			}
		}, connect.CodeInvalidArgument},
		{"heartbeat storage failure", func(s *store.MockService) {
			s.HeartbeatFunc = func(context.Context, string, store.HeartbeatInput, *sharedv1.LoadReport) (store.HeartbeatResult, error) {
				return store.HeartbeatResult{}, errors.New("boom")
			}
		}, connect.CodeInternal},
		{"latest assignment meta failure", func(s *store.MockService) {
			s.LatestAssignmentMetaFunc = func(context.Context, string) (store.AssignmentMeta, error) {
				return store.AssignmentMeta{}, errors.New("boom")
			}
		}, connect.CodeInternal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			tc.setup(st)
			_, err := newSvc(t, st).Heartbeat(adminCtx(t), validHeartbeat())
			assertCode(t, err, tc.want)
		})
	}
}

func TestHeartbeat_Response(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		spec         *jobsv1.JobSpec
		wantInterval time.Duration
		wantTTL      time.Duration
	}{
		{"server defaults", &jobsv1.JobSpec{}, 5 * time.Second, 15 * time.Second},
		{"job task_ttl override clamps the interval", &jobsv1.JobSpec{TaskTtl: durationpb.New(12 * time.Second)}, 4 * time.Second, 12 * time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			base := st.ResolveJobFunc
			st.ResolveJobFunc = func(ctx context.Context, ns, name string) (store.Job, error) {
				j, err := base(ctx, ns, name)
				j.Spec = tc.spec
				return j, err
			}
			st.HeartbeatFunc = func(context.Context, string, store.HeartbeatInput, *sharedv1.LoadReport) (store.HeartbeatResult, error) {
				return store.HeartbeatResult{}, nil
			}
			st.LatestAssignmentMetaFunc = func(_ context.Context, job string) (store.AssignmentMeta, error) {
				if job != testJobID {
					t.Errorf("LatestAssignmentMeta(%q)", job)
				}
				return store.AssignmentMeta{Generation: 42}, nil
			}
			resp, err := newSvc(t, st).Heartbeat(adminCtx(t), validHeartbeat())
			if err != nil {
				t.Fatal(err)
			}
			if got := resp.GetHeartbeatInterval().AsDuration(); got != tc.wantInterval {
				t.Errorf("heartbeat_interval = %v, want %v", got, tc.wantInterval)
			}
			if got := resp.GetTaskTtl().AsDuration(); got != tc.wantTTL {
				t.Errorf("task_ttl = %v, want %v", got, tc.wantTTL)
			}
			if resp.GetLatestGeneration() != 42 {
				t.Errorf("latest_generation = %d, want 42", resp.GetLatestGeneration())
			}
		})
	}
}

func TestHeartbeat_LoadValidation(t *testing.T) {
	t.Parallel()
	ranges := func(n int) []*sharedv1.Range {
		out := make([]*sharedv1.Range, n)
		for i := range out {
			out[i] = &sharedv1.Range{Start: uint64(i), End: uint64(i) + 1, Load: 1}
		}
		return out
	}
	tests := []struct {
		name        string
		rangeCount  int // the job's current range count
		metaMissing bool
		mutate      func(*sharedv1.LoadReport)
		want        connect.Code
	}{
		{"valid", 10, false, func(*sharedv1.LoadReport) {}, 0},
		{"no ranges", 10, false, func(l *sharedv1.LoadReport) { l.Ranges = nil }, 0},
		{"zero load", 10, false, func(l *sharedv1.LoadReport) { l.Ranges[0].Load = 0 }, 0},
		{"huge but finite load", 10, false, func(l *sharedv1.LoadReport) { l.Ranges[0].Load = math.MaxFloat64 }, 0},
		{"end at the key space end", 10, false, func(l *sharedv1.LoadReport) { l.Ranges[1].End = keyspace.Size }, 0},
		{"+Inf load", 10, false, func(l *sharedv1.LoadReport) { l.Ranges[0].Load = math.Inf(1) }, connect.CodeInvalidArgument},
		{"-Inf load", 10, false, func(l *sharedv1.LoadReport) { l.Ranges[0].Load = math.Inf(-1) }, connect.CodeInvalidArgument},
		{"NaN load", 10, false, func(l *sharedv1.LoadReport) { l.Ranges[0].Load = math.NaN() }, connect.CodeInvalidArgument},
		{"negative load", 10, false, func(l *sharedv1.LoadReport) { l.Ranges[0].Load = -1 }, connect.CodeInvalidArgument},
		{"start equals end", 10, false, func(l *sharedv1.LoadReport) { l.Ranges[0].End = l.Ranges[0].Start }, connect.CodeInvalidArgument},
		{"start above end", 10, false, func(l *sharedv1.LoadReport) { l.Ranges[1].Start = l.Ranges[1].End + 1 }, connect.CodeInvalidArgument},
		{"end beyond 2^63", 10, false, func(l *sharedv1.LoadReport) { l.Ranges[1].End = keyspace.Size + 1 }, connect.CodeInvalidArgument},
		{"missing window_start", 10, false, func(l *sharedv1.LoadReport) { l.WindowStart = nil }, connect.CodeInvalidArgument},
		{"missing window_end", 10, false, func(l *sharedv1.LoadReport) { l.WindowEnd = nil }, connect.CodeInvalidArgument},
		{"empty window", 10, false, func(l *sharedv1.LoadReport) { l.WindowEnd = l.WindowStart }, connect.CodeInvalidArgument},
		{"inverted window", 10, false, func(l *sharedv1.LoadReport) {
			l.WindowStart, l.WindowEnd = l.WindowEnd, l.WindowStart
		}, connect.CodeInvalidArgument},
		{"window below the floor", 10, false, func(l *sharedv1.LoadReport) {
			l.WindowStart = timestamppb.New(l.WindowEnd.AsTime().Add(-50 * time.Millisecond))
		}, connect.CodeInvalidArgument},
		{"window at the floor", 10, false, func(l *sharedv1.LoadReport) {
			l.WindowStart = timestamppb.New(l.WindowEnd.AsTime().Add(-100 * time.Millisecond))
		}, 0},
		{"window_end far in the future", 10, false, func(l *sharedv1.LoadReport) {
			l.WindowStart = timestamppb.New(time.Now().Add(time.Hour))
			l.WindowEnd = timestamppb.New(time.Now().Add(time.Hour + time.Second))
		}, connect.CodeInvalidArgument},
		{"window out of range", 10, false, func(l *sharedv1.LoadReport) {
			l.WindowEnd = &timestamppb.Timestamp{Seconds: 1 << 60}
		}, connect.CodeInvalidArgument},
		{"ranges at the floor cap", 10, false, func(l *sharedv1.LoadReport) { l.Ranges = ranges(1024) }, 0},
		{"ranges above the floor cap", 10, false, func(l *sharedv1.LoadReport) { l.Ranges = ranges(1025) }, connect.CodeInvalidArgument},
		{"ranges at 4x the range count", 2000, false, func(l *sharedv1.LoadReport) { l.Ranges = ranges(8000) }, 0},
		{"ranges above 4x the range count", 2000, false, func(l *sharedv1.LoadReport) { l.Ranges = ranges(8001) }, connect.CodeInvalidArgument},
		{"ranges at the absolute cap", 1_000_000, false, func(l *sharedv1.LoadReport) { l.Ranges = ranges(100_000) }, 0},
		{"ranges above the absolute cap", 1_000_000, false, func(l *sharedv1.LoadReport) { l.Ranges = ranges(100_001) }, connect.CodeInvalidArgument},
		{"no assignment yet uses the floor", 0, true, func(l *sharedv1.LoadReport) { l.Ranges = ranges(1025) }, connect.CodeInvalidArgument},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			if !tc.metaMissing {
				st.LatestAssignmentMetaFunc = func(context.Context, string) (store.AssignmentMeta, error) {
					return store.AssignmentMeta{Generation: 3, RangeCount: tc.rangeCount}, nil
				}
			}
			req := validHeartbeat()
			tc.mutate(req.Load)
			_, err := newSvc(t, st).Heartbeat(adminCtx(t), req)
			assertCode(t, err, tc.want)
			if tc.want != 0 && st.CallCount("Heartbeat") != 0 {
				t.Errorf("an invalid load report reached the store")
			}
		})
	}
}

func TestHeartbeat_NoLoadIsFine(t *testing.T) {
	t.Parallel()
	req := validHeartbeat()
	req.Load = nil
	if _, err := newSvc(t, jobStore()).Heartbeat(adminCtx(t), req); err != nil {
		t.Fatal(err)
	}
}

func TestHeartbeat_PassesStartedAtAndStaleAfter(t *testing.T) {
	t.Parallel()
	st := jobStore()
	var got store.HeartbeatInput
	st.HeartbeatFunc = func(_ context.Context, _ string, in store.HeartbeatInput, _ *sharedv1.LoadReport) (store.HeartbeatResult, error) {
		got = in
		return store.HeartbeatResult{}, nil
	}
	base := st.ResolveJobFunc
	st.ResolveJobFunc = func(ctx context.Context, ns, name string) (store.Job, error) {
		j, err := base(ctx, ns, name)
		j.Spec = &jobsv1.JobSpec{TaskTtl: durationpb.New(12 * time.Second)}
		return j, err
	}
	started := time.Now().Add(-time.Hour).Truncate(time.Microsecond)
	req := validHeartbeat()
	req.StartedAt = timestamppb.New(started)
	if _, err := newSvc(t, st).Heartbeat(adminCtx(t), req); err != nil {
		t.Fatal(err)
	}
	if !got.StartedAt.Equal(started) {
		t.Errorf("StartedAt = %v, want %v", got.StartedAt, started)
	}
	if got.StaleAfter != 12*time.Second {
		t.Errorf("StaleAfter = %v, want the job's task_ttl 12s", got.StaleAfter)
	}

	req.StartedAt = nil
	if _, err := newSvc(t, st).Heartbeat(adminCtx(t), req); err != nil {
		t.Fatal(err)
	}
	if !got.StartedAt.IsZero() {
		t.Errorf("StartedAt = %v without started_at on the request, want zero", got.StartedAt)
	}
}

func TestHeartbeat_Superseded(t *testing.T) {
	t.Parallel()
	st := jobStore()
	st.LatestAssignmentMetaFunc = func(context.Context, string) (store.AssignmentMeta, error) {
		return store.AssignmentMeta{Generation: 9}, nil
	}
	st.HeartbeatFunc = func(context.Context, string, store.HeartbeatInput, *sharedv1.LoadReport) (store.HeartbeatResult, error) {
		return store.HeartbeatResult{Superseded: true}, nil
	}
	resp, err := newSvc(t, st).Heartbeat(adminCtx(t), validHeartbeat())
	if err != nil {
		t.Fatal(err)
	}
	if !resp.GetSuperseded() {
		t.Errorf("superseded = false, want true")
	}
	if resp.GetHeartbeatInterval().AsDuration() != 5*time.Second || resp.GetTaskTtl().AsDuration() != 15*time.Second || resp.GetLatestGeneration() != 9 {
		t.Errorf("response = %v, want the schedule and latest_generation 9 alongside superseded", resp)
	}
	if n := st.CallCount("NotifyJob"); n != 0 {
		t.Errorf("NotifyJob called %d times for a superseded heartbeat, want 0", n)
	}
}

// fakeTaskStore is a Heartbeat that orders two incarnations of one task id
// by started_at, as the real store does, so two heartbeaters sharing a task
// can be driven through the handler.
type fakeTaskStore struct {
	mu      sync.Mutex
	stored  string
	startAt time.Time
}

func (f *fakeTaskStore) heartbeat(_ context.Context, _ string, in store.HeartbeatInput, _ *sharedv1.LoadReport) (store.HeartbeatResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case f.stored == "":
		f.stored, f.startAt = in.Incarnation, in.StartedAt
		return store.HeartbeatResult{Joined: true, Changed: true}, nil
	case f.stored == in.Incarnation:
		return store.HeartbeatResult{}, nil
	case in.StartedAt.After(f.startAt):
		f.stored, f.startAt = in.Incarnation, in.StartedAt
		return store.HeartbeatResult{Changed: true, IncarnationChanged: true}, nil
	default:
		return store.HeartbeatResult{Superseded: true}, nil
	}
}

func TestHeartbeat_TwoHeartbeatersOneTaskID(t *testing.T) {
	t.Parallel()
	st := jobStore()
	fake := &fakeTaskStore{}
	st.HeartbeatFunc = fake.heartbeat
	svc := newSvc(t, st)

	older, newer := time.Now().Add(-time.Hour), time.Now().Add(-time.Minute)
	beat := func(inc string, started time.Time) *pb.HeartbeatResponse {
		t.Helper()
		req := validHeartbeat()
		req.Incarnation, req.StartedAt = inc, timestamppb.New(started)
		resp, err := svc.Heartbeat(adminCtx(t), req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	if beat("old", older).GetSuperseded() {
		t.Fatal("the first incarnation was superseded")
	}
	if beat("new", newer).GetSuperseded() {
		t.Fatal("the newer incarnation was superseded")
	}
	for i := 0; i < 3; i++ {
		if !beat("old", older).GetSuperseded() {
			t.Fatalf("round %d: the older incarnation was not told it is superseded", i)
		}
		if beat("new", newer).GetSuperseded() {
			t.Fatalf("round %d: the newer incarnation was superseded", i)
		}
	}
	// Join and takeover each woke the leader; the refused beats did not.
	if n := st.CallCount("NotifyJob"); n != 2 {
		t.Errorf("NotifyJob called %d times, want 2 (the join and the takeover)", n)
	}
}

func TestHeartbeat_AppliedGenerationAboveLatestWakesLeader(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		latest     uint64
		missing    bool
		applied    uint64
		wantNotify bool
	}{
		{"applied equals latest", 5, false, 5, false},
		{"applied behind latest", 5, false, 3, false},
		{"applied ahead of latest: history regressed", 5, false, 9, true},
		{"nothing published, task holds a generation: job recreated", 0, true, 4, true},
		{"nothing published, nothing applied", 0, true, 0, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			st.LatestAssignmentMetaFunc = func(context.Context, string) (store.AssignmentMeta, error) {
				if tc.missing {
					return store.AssignmentMeta{}, store.ErrNotFound
				}
				return store.AssignmentMeta{Generation: tc.latest}, nil
			}
			var ev store.JobEvent
			st.NotifyJobFunc = func(_ context.Context, _ string, e store.JobEvent) error { ev = e; return nil }
			req := validHeartbeat()
			req.AppliedGeneration = tc.applied
			resp, err := newSvc(t, st).Heartbeat(adminCtx(t), req)
			if err != nil {
				t.Fatal(err)
			}
			if got := st.CallCount("NotifyJob"); (got == 1) != tc.wantNotify || got > 1 {
				t.Errorf("NotifyJob called %d times, want notify=%v", got, tc.wantNotify)
			} else if tc.wantNotify && ev != store.JobEventMembership {
				t.Errorf("event = %q, want membership", ev)
			}
			if resp.GetLatestGeneration() != tc.latest {
				t.Errorf("latest_generation = %d, want %d", resp.GetLatestGeneration(), tc.latest)
			}
		})
	}
}
