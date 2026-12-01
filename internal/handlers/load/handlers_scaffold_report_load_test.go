// ReportLoad tests: authorization (only admin and proxy keys), validation
// (shared with Heartbeat), the store call and the response a router reads its
// schedule from.
package load_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/reliant-labs/forge/pkg/auth"
	"github.com/reliant-labs/forge/pkg/svcerr"
	"github.com/reliant-labs/forge/pkg/testkit"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	pb "github.com/reliant-labs/ranger/gen/services/load/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	load "github.com/reliant-labs/ranger/internal/handlers/load"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

const testJobID = "job-1"

func testConfig() *config.Config {
	return &config.Config{Ranger: &config.RangerConfig{
		TaskTtl:           durationpb.New(15 * time.Second),
		HeartbeatInterval: durationpb.New(5 * time.Second),
	}}
}

// jobStore is a store whose only job is testJobID, named web, on the router
// load source, at generation 7.
func jobStore() *store.MockService {
	m := &store.MockService{}
	m.ResolveJobFunc = func(_ context.Context, ns, name string) (store.Job, error) {
		if (ns == "" || ns == "default") && name == "web" {
			return store.Job{ID: testJobID, Namespace: "default", Name: "web", Spec: &jobsv1.JobSpec{LoadSource: "router"}}, nil
		}
		return store.Job{}, store.ErrNotFound
	}
	m.LatestAssignmentMetaFunc = func(context.Context, string) (store.AssignmentMeta, error) {
		return store.AssignmentMeta{Generation: 7}, nil
	}
	m.ReportRouterLoadFunc = func(context.Context, string, store.RouterLoadInput, *sharedv1.LoadReport) error { return nil }
	return m
}

func newSvc(t *testing.T, st *store.MockService) *load.Service {
	t.Helper()
	return load.NewTestLoad(t, load.WithLoadDeps(load.Deps{Store: st, Config: testConfig()}))
}

func keyCtx(t *testing.T, role, jobID string) context.Context {
	return load.AuthedContext(t, testkit.WithClaims(auth.Claims{
		Role: role, Roles: []string{role}, OrgID: jobID,
		Credential: auth.APIKeyCredential("abcd1234"),
	}))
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

func validReport() *pb.ReportLoadRequest {
	return &pb.ReportLoadRequest{
		Job:         &sharedv1.JobRef{Name: "web"},
		ReporterId:  "envoy-0",
		Incarnation: "inc-1",
		Load:        validLoad(),
	}
}

func TestReportLoad_Auth(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		ctx  func(*testing.T) context.Context
		job  string
		want connect.Code
	}{
		{"admin", func(t *testing.T) context.Context { return load.AuthedContext(t) }, "web", 0},
		{"proxy for this job", func(t *testing.T) context.Context { return keyCtx(t, "proxy", testJobID) }, "web", 0},
		{"proxy for every job", func(t *testing.T) context.Context { return keyCtx(t, "proxy", "") }, "web", 0},
		{"proxy for another job", func(t *testing.T) context.Context { return keyCtx(t, "proxy", "job-2") }, "web", connect.CodePermissionDenied},
		{"proxy for another job, unknown name", func(t *testing.T) context.Context { return keyCtx(t, "proxy", "job-2") }, "nope", connect.CodePermissionDenied},
		{"routing for this job", func(t *testing.T) context.Context { return keyCtx(t, "routing", testJobID) }, "web", connect.CodePermissionDenied},
		{"routing for every job", func(t *testing.T) context.Context { return keyCtx(t, "routing", "") }, "web", connect.CodePermissionDenied},
		{"dataplane for this job", func(t *testing.T) context.Context { return keyCtx(t, "dataplane", testJobID) }, "web", connect.CodePermissionDenied},
		{"dataplane for every job", func(t *testing.T) context.Context { return keyCtx(t, "dataplane", "") }, "web", connect.CodePermissionDenied},
		{"admin, unknown job", func(t *testing.T) context.Context { return load.AuthedContext(t) }, "nope", connect.CodeNotFound},
		{"token without admin role", func(t *testing.T) context.Context { return load.AuthedContext(t, testkit.WithRoles("viewer")) }, "web", connect.CodePermissionDenied},
		{"anonymous", func(*testing.T) context.Context { return context.Background() }, "web", connect.CodeUnauthenticated},
		{"empty job name", func(t *testing.T) context.Context { return load.AuthedContext(t) }, "", connect.CodeInvalidArgument},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			req := validReport()
			req.Job.Name = tc.job
			_, err := newSvc(t, st).ReportLoad(tc.ctx(t), req)
			assertCode(t, err, tc.want)
			if tc.want != 0 && st.CallCount("ReportRouterLoad") != 0 {
				t.Errorf("a refused caller reached Store.ReportRouterLoad")
			}
		})
	}
}

func TestReportLoad_Validation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*pb.ReportLoadRequest)
		want   connect.Code
	}{
		{"valid", func(*pb.ReportLoadRequest) {}, 0},
		{"max length reporter_id", func(r *pb.ReportLoadRequest) { r.ReporterId = strings.Repeat("a", 253) }, 0},
		{"empty reporter_id", func(r *pb.ReportLoadRequest) { r.ReporterId = "" }, connect.CodeInvalidArgument},
		{"long reporter_id", func(r *pb.ReportLoadRequest) { r.ReporterId = strings.Repeat("a", 254) }, connect.CodeInvalidArgument},
		{"empty incarnation", func(r *pb.ReportLoadRequest) { r.Incarnation = "" }, connect.CodeInvalidArgument},
		{"long incarnation", func(r *pb.ReportLoadRequest) { r.Incarnation = strings.Repeat("a", 129) }, connect.CodeInvalidArgument},
		{"no load", func(r *pb.ReportLoadRequest) { r.Load = nil }, connect.CodeInvalidArgument},
		{"no window_start", func(r *pb.ReportLoadRequest) { r.Load.WindowStart = nil }, connect.CodeInvalidArgument},
		{"window_start out of range", func(r *pb.ReportLoadRequest) {
			r.Load.WindowStart = &timestamppb.Timestamp{Seconds: 1 << 60}
		}, connect.CodeInvalidArgument},
		{"empty window", func(r *pb.ReportLoadRequest) { r.Load.WindowEnd = r.Load.WindowStart }, connect.CodeInvalidArgument},
		{"window below the floor", func(r *pb.ReportLoadRequest) {
			r.Load.WindowStart = timestamppb.New(r.Load.WindowEnd.AsTime().Add(-50 * time.Millisecond))
		}, connect.CodeInvalidArgument},
		{"window at the floor", func(r *pb.ReportLoadRequest) {
			r.Load.WindowStart = timestamppb.New(r.Load.WindowEnd.AsTime().Add(-100 * time.Millisecond))
		}, 0},
		{"window_end far in the future", func(r *pb.ReportLoadRequest) {
			r.Load.WindowStart = timestamppb.New(time.Now().Add(time.Hour))
			r.Load.WindowEnd = timestamppb.New(time.Now().Add(time.Hour + time.Second))
		}, connect.CodeInvalidArgument},
		{"window_end a little ahead", func(r *pb.ReportLoadRequest) {
			r.Load.WindowStart = timestamppb.New(time.Now().Add(30 * time.Second))
			r.Load.WindowEnd = timestamppb.New(time.Now().Add(31 * time.Second))
		}, 0},
		{"NaN load", func(r *pb.ReportLoadRequest) { r.Load.Ranges[0].Load = math.NaN() }, connect.CodeInvalidArgument},
		{"infinite load", func(r *pb.ReportLoadRequest) { r.Load.Ranges[0].Load = math.Inf(1) }, connect.CodeInvalidArgument},
		{"negative load", func(r *pb.ReportLoadRequest) { r.Load.Ranges[0].Load = -1 }, connect.CodeInvalidArgument},
		{"inverted range", func(r *pb.ReportLoadRequest) { r.Load.Ranges[0].Start, r.Load.Ranges[0].End = 5, 5 }, connect.CodeInvalidArgument},
		{"range beyond the key space", func(r *pb.ReportLoadRequest) { r.Load.Ranges[1].End = keyspace.Size + 1 }, connect.CodeInvalidArgument},
		{"too many ranges", func(r *pb.ReportLoadRequest) {
			r.Load.Ranges = make([]*sharedv1.Range, 1025)
			for i := range r.Load.Ranges {
				r.Load.Ranges[i] = &sharedv1.Range{Start: uint64(i), End: uint64(i) + 1}
			}
		}, connect.CodeInvalidArgument},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			req := validReport()
			tc.mutate(req)
			_, err := newSvc(t, st).ReportLoad(load.AuthedContext(t), req)
			assertCode(t, err, tc.want)
			if tc.want != 0 && st.CallCount("ReportRouterLoad") != 0 {
				t.Errorf("an invalid report reached the store")
			}
		})
	}
}

func TestReportLoad_RangeCapFollowsTheAssignment(t *testing.T) {
	t.Parallel()
	st := jobStore()
	st.LatestAssignmentMetaFunc = func(context.Context, string) (store.AssignmentMeta, error) {
		return store.AssignmentMeta{Generation: 7, RangeCount: 1000}, nil
	}
	req := validReport()
	req.Load.Ranges = make([]*sharedv1.Range, 4000)
	for i := range req.Load.Ranges {
		req.Load.Ranges[i] = &sharedv1.Range{Start: uint64(i), End: uint64(i) + 1}
	}
	if _, err := newSvc(t, st).ReportLoad(load.AuthedContext(t), req); err != nil {
		t.Fatalf("4 x range count ranges must be accepted: %v", err)
	}
	req.Load.Ranges = append(req.Load.Ranges, &sharedv1.Range{Start: 5000, End: 5001})
	_, err := newSvc(t, st).ReportLoad(load.AuthedContext(t), req)
	assertCode(t, err, connect.CodeInvalidArgument)
}

func TestReportLoad_PassesInputToStoreAndAnswers(t *testing.T) {
	t.Parallel()
	st := jobStore()
	var gotJob string
	var gotIn store.RouterLoadInput
	var gotLoad *sharedv1.LoadReport
	st.ReportRouterLoadFunc = func(_ context.Context, job string, in store.RouterLoadInput, l *sharedv1.LoadReport) error {
		gotJob, gotIn, gotLoad = job, in, l
		return nil
	}
	req := validReport()
	resp, err := newSvc(t, st).ReportLoad(keyCtx(t, "proxy", testJobID), req)
	if err != nil {
		t.Fatal(err)
	}
	if gotJob != testJobID || gotIn.ReporterID != "envoy-0" || gotIn.Incarnation != "inc-1" || gotLoad != req.Load {
		t.Errorf("Store.ReportRouterLoad(%q, %+v, %v)", gotJob, gotIn, gotLoad)
	}
	if got := resp.GetReportInterval().AsDuration(); got != 5*time.Second {
		t.Errorf("report_interval = %v, want the heartbeat interval 5s", got)
	}
	if resp.GetLatestGeneration() != 7 {
		t.Errorf("latest_generation = %d, want 7", resp.GetLatestGeneration())
	}
}

func TestReportLoad_NoAssignmentYet(t *testing.T) {
	t.Parallel()
	st := jobStore()
	st.LatestAssignmentMetaFunc = func(context.Context, string) (store.AssignmentMeta, error) {
		return store.AssignmentMeta{}, store.ErrNotFound
	}
	resp, err := newSvc(t, st).ReportLoad(load.AuthedContext(t), validReport())
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetLatestGeneration() != 0 {
		t.Errorf("latest_generation = %d, want 0", resp.GetLatestGeneration())
	}
}

func TestReportLoad_StoreErrors(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		err  error
		want connect.Code
	}{
		"too many reporters": {store.ErrResourceExhausted, connect.CodeResourceExhausted},
		"job deleted":        {store.ErrNotFound, connect.CodeNotFound},
		"invalid":            {store.ErrInvalid, connect.CodeInvalidArgument},
		"database down":      {errors.New("connection refused"), connect.CodeInternal},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			st.ReportRouterLoadFunc = func(context.Context, string, store.RouterLoadInput, *sharedv1.LoadReport) error { return tc.err }
			_, err := newSvc(t, st).ReportLoad(load.AuthedContext(t), validReport())
			assertCode(t, err, tc.want)
		})
	}
}

func TestReportLoad_IgnoredUnlessTheJobUsesTheRouterSource(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		source string
		stored bool
	}{
		"router":         {"router", true},
		"default source": {"", false},
		"rangelet":       {"rangelet", false},
		"prometheus":     {"prometheus", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			st.ResolveJobFunc = func(context.Context, string, string) (store.Job, error) {
				return store.Job{ID: testJobID, Namespace: "default", Name: "web", Spec: &jobsv1.JobSpec{LoadSource: tc.source}}, nil
			}
			resp, err := newSvc(t, st).ReportLoad(load.AuthedContext(t), validReport())
			if err != nil {
				t.Fatal(err)
			}
			if got := st.CallCount("ReportRouterLoad") == 1; got != tc.stored {
				t.Errorf("stored = %v, want %v", got, tc.stored)
			}
			if resp.GetReportInterval().AsDuration() != 5*time.Second || resp.GetLatestGeneration() != 7 {
				t.Errorf("response = %v, want the interval and latest generation either way", resp)
			}
		})
	}
}

func TestReportLoad_IgnoredReportsAreStillValidated(t *testing.T) {
	t.Parallel()
	st := jobStore()
	st.ResolveJobFunc = func(context.Context, string, string) (store.Job, error) {
		return store.Job{ID: testJobID, Namespace: "default", Name: "web", Spec: &jobsv1.JobSpec{}}, nil
	}
	req := validReport()
	req.Load.Ranges[0].Load = math.NaN()
	_, err := newSvc(t, st).ReportLoad(load.AuthedContext(t), req)
	assertCode(t, err, connect.CodeInvalidArgument)
}
