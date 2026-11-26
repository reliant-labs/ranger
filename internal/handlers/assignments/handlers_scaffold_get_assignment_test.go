// Shared test fixtures for the assignments service, plus GetAssignment tests.
package assignments_test

import (
	"context"
	"errors"
	"testing"

	connect "connectrpc.com/connect/v2"

	"github.com/reliant-labs/forge/pkg/auth"
	"github.com/reliant-labs/forge/pkg/svcerr"
	"github.com/reliant-labs/forge/pkg/testkit"

	pb "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/distributor"
	assignments "github.com/reliant-labs/ranger/internal/handlers/assignments"
	"github.com/reliant-labs/ranger/internal/store"
)

const testJobID = "job-1"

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
	return m
}

func ref() *sharedv1.JobRef { return &sharedv1.JobRef{Name: "web"} }

func dataplanePrincipal(jobID string) testkit.ClaimsOption {
	return testkit.WithClaims(auth.Claims{
		Role: "dataplane", Roles: []string{"dataplane"}, OrgID: jobID,
		Credential: auth.APIKeyCredential("abcd1234"),
	})
}

func routingPrincipal(jobID string) testkit.ClaimsOption {
	return testkit.WithClaims(auth.Claims{
		Role: "routing", Roles: []string{"routing"}, OrgID: jobID,
		Credential: auth.APIKeyCredential("routing5678"),
	})
}

// principals are the callers every auth matrix runs. wantRead is the code a
// data-plane RPC for testJobID must answer; wantAdmin the code of an
// admin-only one.
var principals = []struct {
	name      string
	opts      []assignments.TestOption
	wantRead  connect.Code
	wantAdmin connect.Code
}{
	{"admin", nil, 0, 0},
	{"dataplane for this job", []assignments.TestOption{assignments.WithPrincipal(dataplanePrincipal(testJobID))}, 0, connect.CodePermissionDenied},
	{"dataplane for every job", []assignments.TestOption{assignments.WithPrincipal(dataplanePrincipal(""))}, 0, connect.CodePermissionDenied},
	{"dataplane for another job", []assignments.TestOption{assignments.WithPrincipal(dataplanePrincipal("job-2"))}, connect.CodePermissionDenied, connect.CodePermissionDenied},
	{"routing for this job", []assignments.TestOption{assignments.WithPrincipal(routingPrincipal(testJobID))}, 0, connect.CodePermissionDenied},
	{"routing for every job", []assignments.TestOption{assignments.WithPrincipal(routingPrincipal(""))}, 0, connect.CodePermissionDenied},
	{"routing for another job", []assignments.TestOption{assignments.WithPrincipal(routingPrincipal("job-2"))}, connect.CodePermissionDenied, connect.CodePermissionDenied},
	{"token without admin role", []assignments.TestOption{assignments.WithPrincipal(testkit.WithRoles("viewer"))}, connect.CodePermissionDenied, connect.CodePermissionDenied},
	{"anonymous", []assignments.TestOption{assignments.WithoutPrincipal()}, connect.CodeUnauthenticated, connect.CodeUnauthenticated},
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

// newClient serves the assignments service over HTTP with st and dist behind
// it and the given principal options.
func newClient(t *testing.T, st store.Service, dist distributor.Service, opts ...assignments.TestOption) interface {
	GetAssignment(context.Context, *pb.GetAssignmentRequest) (*pb.GetAssignmentResponse, error)
	ListGenerations(context.Context, *pb.ListGenerationsRequest) (*pb.ListGenerationsResponse, error)
	RequestRebalance(context.Context, *pb.RequestRebalanceRequest) (*pb.RequestRebalanceResponse, error)
} {
	t.Helper()
	opts = append([]assignments.TestOption{assignments.WithAssignmentsDeps(assignments.Deps{Store: st, Distributor: dist})}, opts...)
	_, c := assignments.NewTestAssignmentsServer(t, opts...)
	return c
}

func TestGetAssignment_Auth(t *testing.T) {
	t.Parallel()
	for _, p := range principals {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			dist := &distributor.MockService{LatestFunc: func(context.Context, string) (*sharedv1.Assignment, error) {
				return &sharedv1.Assignment{JobId: testJobID, Generation: 4}, nil
			}}
			resp, err := newClient(t, jobStore(), dist, p.opts...).GetAssignment(t.Context(), &pb.GetAssignmentRequest{Job: ref()})
			assertCode(t, err, p.wantRead)
			if p.wantRead == 0 && resp.GetAssignment().GetGeneration() != 4 {
				t.Errorf("generation = %d, want 4", resp.GetAssignment().GetGeneration())
			}
			if p.wantRead != 0 && dist.CallCount("Latest") != 0 {
				t.Errorf("a refused caller reached the distributor")
			}
		})
	}
}

func TestGetAssignment_Errors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		job  *sharedv1.JobRef
		err  error
		want connect.Code
	}{
		{"no job", nil, nil, connect.CodeInvalidArgument},
		{"empty name", &sharedv1.JobRef{}, nil, connect.CodeInvalidArgument},
		{"unknown job", &sharedv1.JobRef{Name: "nope"}, nil, connect.CodeNotFound},
		{"no assignment yet", ref(), store.ErrNotFound, connect.CodeNotFound},
		{"storage failure", ref(), errors.New("boom"), connect.CodeInternal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dist := &distributor.MockService{LatestFunc: func(context.Context, string) (*sharedv1.Assignment, error) { return nil, tc.err }}
			_, err := newClient(t, jobStore(), dist).GetAssignment(t.Context(), &pb.GetAssignmentRequest{Job: tc.job})
			assertCode(t, err, tc.want)
		})
	}
}

func TestGetAssignment_ResolvesJobIDAndNamespace(t *testing.T) {
	t.Parallel()
	st := jobStore()
	dist := &distributor.MockService{LatestFunc: func(_ context.Context, id string) (*sharedv1.Assignment, error) {
		if id != testJobID {
			t.Errorf("Latest(%q), want %q", id, testJobID)
		}
		return &sharedv1.Assignment{JobId: id, Generation: 1}, nil
	}}
	c := newClient(t, st, dist)
	for _, ns := range []string{"", "default"} {
		if _, err := c.GetAssignment(t.Context(), &pb.GetAssignmentRequest{Job: &sharedv1.JobRef{Namespace: ns, Name: "web"}}); err != nil {
			t.Fatalf("namespace %q: %v", ns, err)
		}
	}
}
