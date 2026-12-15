// Job labels: validation at the API edge, and the round trip through the real
// CRUD stack and database (docs/design/operator.md, Decision 3).
package jobs_test

import (
	"fmt"
	"maps"
	"strings"
	"testing"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/reliant-labs/forge/pkg/orm"

	pb "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	jobs "github.com/reliant-labs/ranger/internal/handlers/jobs"
)

func manyLabels(n int) map[string]string {
	m := make(map[string]string, n)
	for i := range n {
		m[fmt.Sprintf("k%d", i)] = "v"
	}
	return m
}

// invalidLabels are label maps buf.validate refuses: the Kubernetes syntax
// and the 32-pair bound.
func invalidLabels() []struct {
	name   string
	labels map[string]string
} {
	return []struct {
		name   string
		labels map[string]string
	}{
		{"33 labels", manyLabels(33)},
		{"empty key", map[string]string{"": "v"}},
		{"key with a space", map[string]string{"a b": "v"}},
		{"key name over 63 characters", map[string]string{strings.Repeat("a", 64): "v"}},
		{"key ending in a dash", map[string]string{"a-": "v"}},
		{"uppercase DNS prefix", map[string]string{"Example.com/name": "v"}},
		{"two slashes", map[string]string{"a/b/c": "v"}},
		{"empty name after the prefix", map[string]string{"example.com/": "v"}},
		{"value over 63 characters", map[string]string{"k": strings.Repeat("v", 64)}},
		{"value with a space", map[string]string{"k": "a b"}},
		{"value ending in a dash", map[string]string{"k": "v-"}},
	}
}

func validLabels() map[string]string {
	return map[string]string{
		"ranger.reliantlabs.io/owner-uid": "0b1f2d1e-aaaa-bbbb-cccc-1234567890ab",
		"team":                            "infra",
		"empty-value":                     "",
		"a.b_c-d":                         "X.y_z",
	}
}

// TestJobLabels_ValidatedAtTheAPI runs through the real protovalidate
// interceptor with a database that fails every call, so a refused label never
// reaches storage.
func TestJobLabels_ValidatedAtTheAPI(t *testing.T) {
	t.Parallel()
	for _, tc := range invalidLabels() {
		t.Run("create/"+tc.name, func(t *testing.T) {
			t.Parallel()
			c := statusSvc(t, statusStore(), jobs.WithRequestValidation())
			_, err := c.CreateJob(t.Context(), &pb.CreateJobRequest{Name: "web", Spec: &pb.JobSpec{}, Labels: tc.labels})
			assertCode(t, err, connect.CodeInvalidArgument)
		})
		t.Run("update/"+tc.name, func(t *testing.T) {
			t.Parallel()
			c := statusSvc(t, statusStore(), jobs.WithRequestValidation())
			_, err := c.UpdateJob(t.Context(), &pb.UpdateJobRequest{
				Job:        &pb.Job{Id: "x", Name: "web", Labels: tc.labels},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}},
			})
			assertCode(t, err, connect.CodeInvalidArgument)
		})
	}
}

func TestUpdateJob_RefusesNestedLabelPaths(t *testing.T) {
	t.Parallel()
	for _, mask := range [][]string{{"labels.team"}, {"description", "labels.team"}, {"labels", "labels.team"}, {"spec.task_ttl"}} {
		t.Run(strings.Join(mask, ","), func(t *testing.T) {
			t.Parallel()
			// The mock database fails any call: nothing may reach it.
			_, err := statusSvc(t, statusStore()).UpdateJob(t.Context(), &pb.UpdateJobRequest{
				Job:        &pb.Job{Id: "x", Name: "web", Labels: map[string]string{"team": "a"}, Spec: &pb.JobSpec{}},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: mask},
			})
			assertCode(t, err, connect.CodeInvalidArgument)
			if !strings.Contains(err.Error(), "send the whole") {
				t.Errorf("error does not say what to send instead: %v", err)
			}
		})
	}
}

// rawLabels reads a job's labels column as stored.
func rawLabels(t *testing.T, db orm.Context, id string) string {
	t.Helper()
	client, ok := db.(*orm.Client)
	if !ok {
		t.Fatal("test database is not an *orm.Client")
	}
	var raw string
	if err := client.DB().QueryRowContext(t.Context(), `SELECT labels::text FROM jobs WHERE id = $1`, id).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestJobLabels_RoundTrip(t *testing.T) {
	t.Parallel()
	db := jobs.NewMigratedTestDB(t)
	_, c := jobs.NewTestJobsServer(t, jobs.WithDB(db), jobs.WithRequestValidation(),
		jobs.WithJobsDeps(jobs.Deps{Store: statusStore(), DB: db}))
	ctx := t.Context()

	want := validLabels()
	created, err := c.CreateJob(ctx, &pb.CreateJobRequest{Name: "labeled", Spec: &pb.JobSpec{}, Labels: want})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	id := created.GetJob().GetId()
	if !maps.Equal(created.GetJob().GetLabels(), want) {
		t.Errorf("created labels = %v, want %v", created.GetJob().GetLabels(), want)
	}
	got, err := c.GetJob(ctx, &pb.GetJobRequest{Id: id})
	if err != nil || !maps.Equal(got.GetJob().GetLabels(), want) {
		t.Fatalf("GetJob labels = %v, %v; want %v", got.GetJob().GetLabels(), err, want)
	}
	list, err := c.ListJobs(ctx, &pb.ListJobsRequest{})
	if err != nil || len(list.GetJobs()) != 1 || !maps.Equal(list.GetJobs()[0].GetLabels(), want) {
		t.Fatalf("ListJobs = %v, %v", list, err)
	}

	// A job created without labels stores {} (the column's CHECK refuses
	// 'null') and reads back with none.
	bare, err := c.CreateJob(ctx, &pb.CreateJobRequest{Name: "bare", Spec: &pb.JobSpec{}})
	if err != nil {
		t.Fatalf("CreateJob without labels: %v", err)
	}
	if raw := rawLabels(t, db, bare.GetJob().GetId()); raw != "{}" {
		t.Errorf("stored labels = %s, want {}", raw)
	}
	if n := len(bare.GetJob().GetLabels()); n != 0 {
		t.Errorf("bare job labels = %v", bare.GetJob().GetLabels())
	}

	// Mask "labels" replaces the whole map and touches nothing else.
	replace := &pb.Job{Id: id, Name: "labeled", Description: "ignored: not in the mask", Labels: map[string]string{"team": "platform"}}
	upd, err := c.UpdateJob(ctx, &pb.UpdateJobRequest{Job: replace, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}}})
	if err != nil {
		t.Fatalf("UpdateJob labels: %v", err)
	}
	if !maps.Equal(upd.GetJob().GetLabels(), map[string]string{"team": "platform"}) || upd.GetJob().GetDescription() != "" {
		t.Errorf("after replace: labels = %v, description = %q", upd.GetJob().GetLabels(), upd.GetJob().GetDescription())
	}

	// A mask that does not name labels leaves them alone.
	if _, err := c.UpdateJob(ctx, &pb.UpdateJobRequest{
		Job:        &pb.Job{Id: id, Name: "labeled", Description: "d", Labels: map[string]string{"other": "x"}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}},
	}); err != nil {
		t.Fatalf("UpdateJob description: %v", err)
	}
	if raw := rawLabels(t, db, id); raw != `{"team": "platform"}` {
		t.Errorf("a description-only update changed labels: %s", raw)
	}

	// An empty map in the mask clears the labels: stored {}, never null.
	if _, err := c.UpdateJob(ctx, &pb.UpdateJobRequest{
		Job: &pb.Job{Id: id, Name: "labeled"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}},
	}); err != nil {
		t.Fatalf("UpdateJob clearing labels: %v", err)
	}
	if raw := rawLabels(t, db, id); raw != "{}" {
		t.Errorf("cleared labels stored as %s, want {}", raw)
	}
	reread, err := c.GetJob(ctx, &pb.GetJobRequest{Id: id})
	if err != nil || len(reread.GetJob().GetLabels()) != 0 {
		t.Errorf("GetJob after clearing = %v, %v", reread, err)
	}
}
