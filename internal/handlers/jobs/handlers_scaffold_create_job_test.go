// Job CRUD authorization and spec validation. The lifecycle against a real
// database lives in handlers_crud_test.go.
package jobs_test

import (
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/reliant-labs/forge/pkg/testkit"

	pb "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	jobs "github.com/reliant-labs/ranger/internal/handlers/jobs"
)

func mustStruct(t *testing.T, m map[string]any) *structpb.Struct {
	t.Helper()
	s, err := structpb.NewStruct(m)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// invalidSpecs are specs jobspec.Validate refuses.
func invalidSpecs(t *testing.T) []struct {
	name string
	spec *pb.JobSpec
} {
	return []struct {
		name string
		spec *pb.JobSpec
	}{
		{"unknown balancer", &pb.JobSpec{Balancer: "no-such-balancer"}},
		{"min replicas above max", &pb.JobSpec{MinReplicas: 3, MaxReplicas: 2}},
		{"lease_duration on an eventual job", &pb.JobSpec{LeaseDuration: durationpb.New(5 * time.Second)}},
		{"leased with a lease past the ttl", &pb.JobSpec{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED, LeaseDuration: durationpb.New(15 * time.Second)}},
		{"unknown load source", &pb.JobSpec{LoadSource: "no-such-source"}},
		{"unknown balancer param", &pb.JobSpec{BalancerParams: mustStruct(t, map[string]any{"no_such_param": 1})}},
		{"negative task ttl", &pb.JobSpec{TaskTtl: durationpb.New(-time.Second)}},
	}
}

func createReq(name string, spec *pb.JobSpec) *pb.CreateJobRequest {
	return &pb.CreateJobRequest{Name: name, Spec: spec}
}

func TestCreateJob_AdminOnly(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		opts []jobs.TestOption
		want connect.Code
	}{
		{"dataplane for a job", []jobs.TestOption{jobs.WithPrincipal(dataplanePrincipal("job-1"))}, connect.CodePermissionDenied},
		{"dataplane for every job", []jobs.TestOption{jobs.WithPrincipal(dataplanePrincipal(""))}, connect.CodePermissionDenied},
		{"token without admin role", []jobs.TestOption{jobs.WithPrincipal(testkit.WithRoles("viewer"))}, connect.CodePermissionDenied},
		{"anonymous", []jobs.TestOption{jobs.WithoutPrincipal()}, connect.CodeUnauthenticated},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := statusSvc(t, statusStore(), tc.opts...)
			ctx := t.Context()
			_, err := c.CreateJob(ctx, createReq("web", &pb.JobSpec{}))
			assertCode(t, err, tc.want)
			_, err = c.UpdateJob(ctx, &pb.UpdateJobRequest{Job: &pb.Job{Id: "x", Name: "web"}})
			assertCode(t, err, tc.want)
			_, err = c.GetJob(ctx, &pb.GetJobRequest{Id: "x"})
			assertCode(t, err, tc.want)
			_, err = c.DeleteJob(ctx, &pb.DeleteJobRequest{Id: "x"})
			assertCode(t, err, tc.want)
			_, err = c.ListJobs(ctx, &pb.ListJobsRequest{})
			assertCode(t, err, tc.want)
		})
	}
}

func TestCreateJob_RejectsInvalidSpec(t *testing.T) {
	t.Parallel()
	for _, tc := range invalidSpecs(t) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// The mock database fails any call: a refused spec must never
			// reach it.
			_, err := statusSvc(t, statusStore()).CreateJob(t.Context(), createReq("web", tc.spec))
			assertCode(t, err, connect.CodeInvalidArgument)
		})
	}
}

// TestUpdateJob_ValidatesSpecWhenWritten covers the masks that write the spec;
// the mask that does not is covered against a real database below.
func TestUpdateJob_ValidatesSpecWhenWritten(t *testing.T) {
	t.Parallel()
	bad := &pb.Job{Id: "x", Name: "web", Spec: &pb.JobSpec{Balancer: "no-such-balancer"}}
	tests := []struct {
		name string
		mask []string
		want connect.Code
	}{
		{"no mask is a full replace", nil, connect.CodeInvalidArgument},
		{"star mask", []string{"*"}, connect.CodeInvalidArgument},
		{"spec in mask", []string{"description", "spec"}, connect.CodeInvalidArgument},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := &pb.UpdateJobRequest{Job: bad}
			if tc.mask != nil {
				req.UpdateMask = &fieldmaskpb.FieldMask{Paths: tc.mask}
			}
			_, err := statusSvc(t, statusStore()).UpdateJob(t.Context(), req)
			assertCode(t, err, tc.want)
		})
	}
}

// TestUpdateJob_RefusesNestedSpecPaths: the spec is one column, so a mask path
// inside it ("spec.task_ttl") is refused whatever the spec holds. The mock
// database fails any call, so nothing reaches it.
func TestUpdateJob_RefusesNestedSpecPaths(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		spec *pb.JobSpec
		mask []string
	}{
		{"invalid spec", &pb.JobSpec{TaskTtl: durationpb.New(-time.Second)}, []string{"spec.task_ttl"}},
		{"valid spec", &pb.JobSpec{TaskTtl: durationpb.New(20 * time.Second)}, []string{"spec.task_ttl"}},
		{"nested next to a valid path", &pb.JobSpec{}, []string{"description", "spec.balancer"}},
		{"nested next to spec", &pb.JobSpec{}, []string{"spec", "spec.balancer"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := &pb.UpdateJobRequest{
				Job:        &pb.Job{Id: "x", Name: "web", Spec: tc.spec},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: tc.mask},
			}
			_, err := statusSvc(t, statusStore()).UpdateJob(t.Context(), req)
			assertCode(t, err, connect.CodeInvalidArgument)
		})
	}
}

func TestJobCRUD_NormalizesNamespaceAndAcceptsValidSpec(t *testing.T) {
	t.Parallel()
	db := jobs.NewMigratedTestDB(t)
	_, c := jobs.NewTestJobsServer(t, jobs.WithDB(db), jobs.WithJobsDeps(jobs.Deps{Store: statusStore(), DB: db}))
	spec := &pb.JobSpec{
		Balancer: "weighted-move", MinReplicas: 1, MaxReplicas: 2,
		RebalanceInterval: durationpb.New(30 * time.Second), TaskTtl: durationpb.New(20 * time.Second),
	}
	created, err := c.CreateJob(t.Context(), &pb.CreateJobRequest{Name: "web", Description: "d", Spec: spec})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	if got := created.GetJob().GetNamespace(); got != "default" {
		t.Errorf("namespace = %q, want default (normalized from empty)", got)
	}
	if created.GetJob().GetSpec().GetMaxReplicas() != 2 {
		t.Errorf("spec not stored: %v", created.GetJob().GetSpec())
	}

	// Updating the description alone does not validate (or write) the spec;
	// rewriting the spec is checked.
	upd := created.GetJob()
	upd.Namespace = ""
	upd.Description = "renamed"
	upd.Spec = &pb.JobSpec{Balancer: "nope"}
	got, err := c.UpdateJob(t.Context(), &pb.UpdateJobRequest{Job: upd, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}}})
	if err != nil {
		t.Fatalf("UpdateJob: %v", err)
	}
	if got.GetJob().GetDescription() != "renamed" {
		t.Errorf("description = %q", got.GetJob().GetDescription())
	}
	if got.GetJob().GetSpec().GetBalancer() != "weighted-move" {
		t.Errorf("a description-only update changed the spec: %v", got.GetJob().GetSpec())
	}
	_, err = c.UpdateJob(t.Context(), &pb.UpdateJobRequest{Job: upd, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"spec"}}})
	assertCode(t, err, connect.CodeInvalidArgument)
}
