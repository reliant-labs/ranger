// Conditional job writes (UpdateJobRequest/DeleteJobRequest.expected_labels),
// full-replace label preservation, label-key validation and the admin-only
// labels of GetJobStatus (docs/design/operator.md, "Revisions after review").
package jobs_test

import (
	"context"
	"database/sql"
	"maps"
	"strings"
	"sync"
	"testing"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/reliant-labs/forge/pkg/auth"
	"github.com/reliant-labs/forge/pkg/orm"
	"github.com/reliant-labs/forge/pkg/testkit"

	pb "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	jobs "github.com/reliant-labs/ranger/internal/handlers/jobs"
	"github.com/reliant-labs/ranger/internal/store"
)

const (
	ownerKey = "ranger.reliantlabs.io/owner-uid"
	otherKey = "team"
)

func labelsMask() *fieldmaskpb.FieldMask { return &fieldmaskpb.FieldMask{Paths: []string{"labels"}} }

// newLabeledJob returns a client over a real database holding one job with
// the given labels, and the job's id.
func newLabeledJob(t *testing.T, labels map[string]string) (pbClient, orm.Context, string) {
	t.Helper()
	db := jobs.NewMigratedTestDB(t)
	_, c := jobs.NewTestJobsServer(t, jobs.WithDB(db), jobs.WithRequestValidation(),
		jobs.WithJobsDeps(jobs.Deps{Store: statusStore(), DB: db}))
	created, err := c.CreateJob(t.Context(), &pb.CreateJobRequest{Name: "web", Spec: &pb.JobSpec{}, Labels: labels})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	return c, db, created.GetJob().GetId()
}

func storedLabels(t *testing.T, c pbClient, id string) map[string]string {
	t.Helper()
	got, err := c.GetJob(t.Context(), &pb.GetJobRequest{Id: id})
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	return got.GetJob().GetLabels()
}

func TestUpdateJob_ExpectedLabels(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		stored   map[string]string
		expected map[string]string
		want     connect.Code
		mention  string // the refused label, named in the message
	}{
		{"met", map[string]string{ownerKey: "uid-1"}, map[string]string{ownerKey: "uid-1"}, 0, ""},
		{"no precondition", map[string]string{ownerKey: "uid-1"}, nil, 0, ""},
		{"value differs", map[string]string{ownerKey: "uid-2"}, map[string]string{ownerKey: "uid-1"}, connect.CodeFailedPrecondition, ownerKey},
		{"label absent but expected present", nil, map[string]string{ownerKey: "uid-1"}, connect.CodeFailedPrecondition, ownerKey},
		{"empty value means absent: absent", map[string]string{otherKey: "x"}, map[string]string{ownerKey: ""}, 0, ""},
		{"empty value means absent: present", map[string]string{ownerKey: "uid-1"}, map[string]string{ownerKey: ""}, connect.CodeFailedPrecondition, ownerKey},
		{"empty value means absent: present with an empty value", map[string]string{ownerKey: ""}, map[string]string{ownerKey: ""}, connect.CodeFailedPrecondition, ownerKey},
		{"one of two unmet", map[string]string{ownerKey: "uid-1"}, map[string]string{ownerKey: "uid-1", otherKey: "infra"}, connect.CodeFailedPrecondition, otherKey},
		{"all met", map[string]string{ownerKey: "uid-1", otherKey: "infra"}, map[string]string{ownerKey: "uid-1", otherKey: "infra"}, 0, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, _, id := newLabeledJob(t, tc.stored)
			for _, mask := range []*fieldmaskpb.FieldMask{{Paths: []string{"description"}}, nil} {
				before, _ := c.GetJob(t.Context(), &pb.GetJobRequest{Id: id})
				_, err := c.UpdateJob(t.Context(), &pb.UpdateJobRequest{
					Job:            &pb.Job{Id: id, Name: "web", Description: "changed", Spec: &pb.JobSpec{}},
					UpdateMask:     mask,
					ExpectedLabels: tc.expected,
				})
				assertCode(t, err, tc.want)
				after, _ := c.GetJob(t.Context(), &pb.GetJobRequest{Id: id})
				changed := after.GetJob().GetDescription() != before.GetJob().GetDescription()
				if tc.want != 0 {
					if changed {
						t.Errorf("a refused update wrote the job")
					}
					if !strings.Contains(err.Error(), tc.mention) {
						t.Errorf("error %q does not name the label %q", err, tc.mention)
					}
				}
				// Undo for the next mask variant.
				if changed {
					if _, err := c.UpdateJob(t.Context(), &pb.UpdateJobRequest{Job: &pb.Job{Id: id, Name: "web", Description: "", Spec: &pb.JobSpec{}}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}}}); err != nil {
						t.Fatal(err)
					}
				}
			}
		})
	}
}

// TestUpdateJob_ExpectedLabelsWaitForTheRowLock proves the check and the
// write are one transaction under the row lock: another transaction holds
// the row and changes the owner; an update that expects the OLD owner must
// wait for it and then be refused, not read the old owner and write over the
// new one.
func TestUpdateJob_ExpectedLabelsWaitForTheRowLock(t *testing.T) {
	t.Parallel()
	c, db, id := newLabeledJob(t, map[string]string{ownerKey: "uid-1"})
	raw := db.(*orm.Client).DB()

	holder, err := raw.BeginTx(t.Context(), &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = holder.Rollback() })
	if _, err := holder.ExecContext(t.Context(), `UPDATE jobs SET labels = '{"ranger.reliantlabs.io/owner-uid":"uid-2"}' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	var updateErr, deleteErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, updateErr = c.UpdateJob(t.Context(), &pb.UpdateJobRequest{
			Job:        &pb.Job{Id: id, Name: "web", Description: "stale write", Spec: &pb.JobSpec{}},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}}, ExpectedLabels: map[string]string{ownerKey: "uid-1"},
		})
	}()
	go func() {
		defer wg.Done()
		_, deleteErr = c.DeleteJob(t.Context(), &pb.DeleteJobRequest{Id: id, ExpectedLabels: map[string]string{ownerKey: "uid-1"}})
	}()
	// Release the row only once both writers are provably waiting on it.
	testkit.Eventually(t, "both writers to block on the row lock", func() bool {
		var waiting int
		err := raw.QueryRowContext(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()`).Scan(&waiting)
		return err == nil && waiting >= 2
	})
	if err := holder.Commit(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	assertCode(t, updateErr, connect.CodeFailedPrecondition)
	assertCode(t, deleteErr, connect.CodeFailedPrecondition)
	got, err := c.GetJob(t.Context(), &pb.GetJobRequest{Id: id})
	if err != nil {
		t.Fatalf("the job was deleted by a stale DeleteJob: %v", err)
	}
	if got.GetJob().GetDescription() != "" || got.GetJob().GetLabels()[ownerKey] != "uid-2" {
		t.Errorf("job = %v: a stale writer changed it", got.GetJob())
	}
}

func TestDeleteJob_ExpectedLabels(t *testing.T) {
	t.Parallel()
	c, _, id := newLabeledJob(t, map[string]string{ownerKey: "uid-1"})
	for _, expected := range []map[string]string{{ownerKey: "uid-2"}, {ownerKey: ""}, {otherKey: "x"}} {
		_, err := c.DeleteJob(t.Context(), &pb.DeleteJobRequest{Id: id, ExpectedLabels: expected})
		assertCode(t, err, connect.CodeFailedPrecondition)
		if _, err := c.GetJob(t.Context(), &pb.GetJobRequest{Id: id}); err != nil {
			t.Fatalf("a refused DeleteJob(%v) deleted the job: %v", expected, err)
		}
	}
	if _, err := c.DeleteJob(t.Context(), &pb.DeleteJobRequest{Id: id, ExpectedLabels: map[string]string{ownerKey: "uid-1"}}); err != nil {
		t.Fatalf("DeleteJob with a met precondition: %v", err)
	}
	if _, err := c.GetJob(t.Context(), &pb.GetJobRequest{Id: id}); connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("GetJob after delete = %v, want not_found", err)
	}
	// A job that does not exist is NotFound, with or without a precondition.
	_, err := c.DeleteJob(t.Context(), &pb.DeleteJobRequest{Id: "nope", ExpectedLabels: map[string]string{ownerKey: "uid-1"}})
	assertCode(t, err, connect.CodeNotFound)
	_, err = c.UpdateJob(t.Context(), &pb.UpdateJobRequest{Job: &pb.Job{Id: "nope", Name: "web"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}}, ExpectedLabels: map[string]string{ownerKey: "uid-1"}})
	assertCode(t, err, connect.CodeNotFound)
}

// TestUpdateJob_LabelsOnlyChangeWhenTheMaskNamesThem (L7): an old client that
// does not know `labels` sends a full replace; it must not erase the
// operator's ownership marker.
func TestUpdateJob_LabelsOnlyChangeWhenTheMaskNamesThem(t *testing.T) {
	t.Parallel()
	want := map[string]string{ownerKey: "uid-1", otherKey: "infra"}
	for name, mask := range map[string]*fieldmaskpb.FieldMask{
		"no mask":       nil,
		"star":          {Paths: []string{"*"}},
		"empty paths":   {},
		"other columns": {Paths: []string{"description"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c, _, id := newLabeledJob(t, want)
			upd, err := c.UpdateJob(t.Context(), &pb.UpdateJobRequest{
				// What an old client sends: the whole job as it knows it, no labels.
				Job:        &pb.Job{Id: id, Name: "web", Description: "from an old client", Spec: &pb.JobSpec{}},
				UpdateMask: mask,
			})
			if err != nil {
				t.Fatal(err)
			}
			if upd.GetJob().GetDescription() != "from an old client" {
				t.Errorf("the update did not apply: %v", upd.GetJob())
			}
			if got := storedLabels(t, c, id); !maps.Equal(got, want) {
				t.Errorf("labels after a %s update = %v, want them kept: %v", name, got, want)
			}
			if got := upd.GetJob().GetLabels(); !maps.Equal(got, want) {
				t.Errorf("response labels = %v, want %v", got, want)
			}
		})
	}
	t.Run("a full replace ignores labels in the body", func(t *testing.T) {
		t.Parallel()
		c, _, id := newLabeledJob(t, want)
		if _, err := c.UpdateJob(t.Context(), &pb.UpdateJobRequest{Job: &pb.Job{Id: id, Name: "web", Spec: &pb.JobSpec{}, Labels: map[string]string{"x": "y"}}}); err != nil {
			t.Fatal(err)
		}
		if got := storedLabels(t, c, id); !maps.Equal(got, want) {
			t.Errorf("labels = %v, want %v", got, want)
		}
	})
	t.Run("a mask naming labels replaces them", func(t *testing.T) {
		t.Parallel()
		c, _, id := newLabeledJob(t, want)
		if _, err := c.UpdateJob(t.Context(), &pb.UpdateJobRequest{Job: &pb.Job{Id: id, Name: "web", Labels: map[string]string{"x": "y"}}, UpdateMask: labelsMask()}); err != nil {
			t.Fatal(err)
		}
		if got := storedLabels(t, c, id); !maps.Equal(got, map[string]string{"x": "y"}) {
			t.Errorf("labels = %v", got)
		}
	})
}

// --- L3: label keys and values exactly as Kubernetes' ---

func TestLabelValidationAgreesWithKubernetes(t *testing.T) {
	t.Parallel()
	dns := func(n int) string { return strings.Repeat("a", n) }
	keys := []string{
		"a", "A", "a-b_c.d", "-a", "a-", "_a", "a_", ".a", "a.", "", "/", "a/", "/a", "a/b", "a/b/c",
		"example.com/name", "Example.com/name", "example.com/Name", "ex_ample.com/name", "example..com/name",
		"-example.com/name", "example-.com/name", "1.2.3/name", "ranger.reliantlabs.io/owner-uid",
		dns(63), dns(64), dns(253) + "/n", dns(254) + "/n", dns(63) + "." + dns(63) + "." + dns(63) + "." + dns(61) + "/n",
		"a/" + dns(63), "a/" + dns(64), "a b", "a\nb", "a/b\n", "é", "a/é", "a:b", "a=b",
	}
	for _, k := range keys {
		want := len(validation.IsQualifiedName(k)) == 0
		if got := jobs.ValidLabelKey(k); got != want {
			t.Errorf("ValidLabelKey(%q) = %v, apimachinery IsQualifiedName says %v (%v)", k, got, want, validation.IsQualifiedName(k))
		}
	}
	values := []string{
		"", "a", "A", "a-b_c.d", "-a", "a-", "_a", "a_", ".a", "a.", "a b", "a/b", dns(63), dns(64), "a\n", "é", "0b1f2d1e-aaaa-bbbb-cccc-1234567890ab",
	}
	for _, v := range values {
		want := len(validation.IsValidLabelValue(v)) == 0
		if got := jobs.ValidLabelValue(v); got != want {
			t.Errorf("ValidLabelValue(%q) = %v, apimachinery IsValidLabelValue says %v", v, got, want)
		}
	}
	// The hand-written regexps, rather than a loop over a table, must not
	// drift on random-ish input either.
	alphabet := []byte("aZ0-_./ ")
	var gen func(prefix string, depth int)
	gen = func(prefix string, depth int) {
		if len(validation.IsQualifiedName(prefix)) == 0 != jobs.ValidLabelKey(prefix) {
			t.Errorf("ValidLabelKey(%q) disagrees with apimachinery", prefix)
		}
		if depth == 0 {
			return
		}
		for _, c := range alphabet {
			gen(prefix+string(c), depth-1)
		}
	}
	gen("", 4)
}

func TestJobLabels_KeysAreValidatedAsKubernetesQualifiedNames(t *testing.T) {
	t.Parallel()
	// Passes the protovalidate pattern (whose key limit is 317 characters)
	// but its prefix is longer than a DNS subdomain's 253.
	key := strings.Repeat("a", 254) + "/name"
	if len(validation.IsQualifiedName(key)) == 0 {
		t.Fatal("test key is a valid Kubernetes name")
	}
	t.Run("create", func(t *testing.T) {
		t.Parallel()
		c := statusSvc(t, statusStore(), jobs.WithRequestValidation())
		_, err := c.CreateJob(t.Context(), &pb.CreateJobRequest{Name: "web", Spec: &pb.JobSpec{}, Labels: map[string]string{key: "v"}})
		assertCode(t, err, connect.CodeInvalidArgument)
	})
	t.Run("update", func(t *testing.T) {
		t.Parallel()
		c := statusSvc(t, statusStore(), jobs.WithRequestValidation())
		_, err := c.UpdateJob(t.Context(), &pb.UpdateJobRequest{Job: &pb.Job{Id: "x", Name: "web", Labels: map[string]string{key: "v"}}, UpdateMask: labelsMask()})
		assertCode(t, err, connect.CodeInvalidArgument)
	})
	t.Run("expected_labels keys too", func(t *testing.T) {
		t.Parallel()
		c := statusSvc(t, statusStore(), jobs.WithRequestValidation())
		_, err := c.DeleteJob(t.Context(), &pb.DeleteJobRequest{Id: "x", ExpectedLabels: map[string]string{key: "v"}})
		assertCode(t, err, connect.CodeInvalidArgument)
	})
}

// --- L4: labels in GetJobStatus are for admins ---

func TestGetJobStatus_LabelsAreAdminOnly(t *testing.T) {
	t.Parallel()
	labeled := func() *store.MockService {
		st := statusStore()
		resolve := st.ResolveJobFunc
		st.ResolveJobFunc = func(ctx context.Context, ns, name string) (store.Job, error) {
			j, err := resolve(ctx, ns, name)
			j.Labels = map[string]string{ownerKey: "uid-1"}
			return j, err
		}
		return st
	}
	tests := []struct {
		name string
		opts []jobs.TestOption
		want bool
	}{
		{"admin", nil, true},
		{"dataplane", []jobs.TestOption{jobs.WithPrincipal(dataplanePrincipal(statusJobID))}, false},
		{"routing", []jobs.TestOption{jobs.WithPrincipal(routingPrincipal(statusJobID))}, false},
		{"proxy", []jobs.TestOption{jobs.WithPrincipal(proxyPrincipalFor(statusJobID))}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp, err := statusSvc(t, labeled(), tc.opts...).GetJobStatus(t.Context(), &pb.GetJobStatusRequest{Job: &sharedv1.JobRef{Name: "web"}})
			if err != nil {
				t.Fatal(err)
			}
			got := resp.GetJob().GetLabels()[ownerKey]
			if tc.want && got != "uid-1" || !tc.want && len(resp.GetJob().GetLabels()) != 0 {
				t.Errorf("labels for %s = %v, admin-only is %v", tc.name, resp.GetJob().GetLabels(), tc.want)
			}
		})
	}
}

func proxyPrincipalFor(jobID string) testkit.ClaimsOption {
	return testkit.WithClaims(auth.Claims{
		Role: "proxy", Roles: []string{"proxy"}, OrgID: jobID,
		Credential: auth.APIKeyCredential("proxy1234"),
	})
}
