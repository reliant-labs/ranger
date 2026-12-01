package access_test

import (
	"context"
	"testing"

	connect "connectrpc.com/connect/v2"

	"github.com/reliant-labs/forge/pkg/auth"
	"github.com/reliant-labs/forge/pkg/svcerr"
	"github.com/reliant-labs/forge/pkg/testkit"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/middleware"
	"github.com/reliant-labs/ranger/internal/store"
)

const jobID = "job-1"

func jobStore() *store.MockService {
	m := &store.MockService{}
	m.ResolveJobFunc = func(_ context.Context, ns, name string) (store.Job, error) {
		if (ns == "" || ns == "default") && name == "web" {
			return store.Job{ID: jobID, Namespace: "default", Name: "web"}, nil
		}
		return store.Job{}, store.ErrNotFound
	}
	return m
}

func ctxFor(t *testing.T, role, scope string) context.Context {
	t.Helper()
	return testkit.AuthedContext(t, middleware.ContextWithClaims, testkit.WithClaims(auth.Claims{
		Role: role, Roles: []string{role}, OrgID: scope,
		Credential: auth.APIKeyCredential("abcd1234"),
	}))
}

// TestJobAndTaskJob pins the two checks: Job is the READ check (routing keys
// pass), TaskJob the act-as-a-task check (routing keys never do), and a scoped key learns
// nothing about jobs that are not its own.
func TestJobAndTaskJob(t *testing.T) {
	t.Parallel()
	const (
		ok      = connect.Code(0)
		denied  = connect.CodePermissionDenied
		missing = connect.CodeNotFound
	)
	tests := []struct {
		name          string
		role, scope   string
		job           string
		wantJob       connect.Code
		wantTaskJob   connect.Code
		anonymousOnly bool
	}{
		{"admin", "admin", "", "web", ok, ok, false},
		{"admin, unknown job", "admin", "", "nope", missing, missing, false},
		{"dataplane for this job", "dataplane", jobID, "web", ok, ok, false},
		{"dataplane for every job", "dataplane", "", "web", ok, ok, false},
		{"dataplane for another job", "dataplane", "job-2", "web", denied, denied, false},
		{"dataplane for another job, unknown name", "dataplane", "job-2", "nope", denied, denied, false},
		{"routing for this job", "routing", jobID, "web", ok, denied, false},
		{"routing for every job", "routing", "", "web", ok, denied, false},
		{"routing for another job", "routing", "job-2", "web", denied, denied, false},
		{"routing for another job, unknown name", "routing", "job-2", "nope", denied, denied, false},
		{"routing for every job, unknown name", "routing", "", "nope", missing, denied, false},
		{"viewer token", "viewer", "", "web", denied, denied, false},
		{"anonymous", "", "", "web", connect.CodeUnauthenticated, connect.CodeUnauthenticated, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			if !tc.anonymousOnly {
				ctx = ctxFor(t, tc.role, tc.scope)
			}
			ref := &sharedv1.JobRef{Name: tc.job}
			for _, c := range []struct {
				name string
				call func() (store.Job, store.Principal, error)
				want connect.Code
			}{
				{"Job", func() (store.Job, store.Principal, error) { return access.Job(ctx, jobStore(), ref) }, tc.wantJob},
				{"TaskJob", func() (store.Job, store.Principal, error) { return access.TaskJob(ctx, jobStore(), ref) }, tc.wantTaskJob},
			} {
				j, _, err := c.call()
				if c.want == ok {
					if err != nil || j.ID != jobID {
						t.Errorf("%s = %v, %v; want job %s", c.name, j.ID, err, jobID)
					}
					continue
				}
				if err == nil {
					t.Errorf("%s: nil error, want %v", c.name, c.want)
				} else if got := svcerr.CodeV2(err); got != c.want {
					t.Errorf("%s: code = %v, want %v (%v)", c.name, got, c.want, err)
				}
			}
		})
	}
}

// TestTaskJobRefusesRouterBeforeLookup: a routing key is refused without the store
// being asked, so the refusal is the same whether or not the job exists.
func TestTaskJobRefusesRouterBeforeLookup(t *testing.T) {
	t.Parallel()
	st := jobStore()
	_, _, err := access.TaskJob(ctxFor(t, "routing", jobID), st, &sharedv1.JobRef{Name: "web"})
	if got := svcerr.CodeV2(err); got != connect.CodePermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied (%v)", got, err)
	}
	if n := st.CallCount("ResolveJob"); n != 0 {
		t.Errorf("ResolveJob called %d times for a routing", n)
	}
}
