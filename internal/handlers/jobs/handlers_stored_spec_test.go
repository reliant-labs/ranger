package jobs_test

import (
	"testing"

	pb "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/internal/handlers/jobs"
)

// An older release reads a stored spec strictly: one field it does not know
// fails ListJobs for every job. So a spec that does not use a newer setting is
// stored without it, and a rollback stays possible.
func TestStoredSpecOmitsUnsetMinTasks(t *testing.T) {
	t.Parallel()
	db := jobs.NewMigratedTestDB(t)
	_, c := jobs.NewTestJobsServer(t, jobs.WithDB(db), jobs.WithJobsDeps(jobs.Deps{Store: statusStore(), DB: db}))

	stored := func(id string) (count, timeout bool) {
		t.Helper()
		if err := db.QueryRow(t.Context(), `SELECT jsonb_exists(spec, 'min_tasks'), jsonb_exists(spec, 'min_tasks_timeout')
			FROM jobs WHERE id = $1`, id).Scan(&count, &timeout); err != nil {
			t.Fatal(err)
		}
		return count, timeout
	}

	plain, err := c.CreateJob(t.Context(), &pb.CreateJobRequest{Name: "plain", Spec: &pb.JobSpec{}})
	if err != nil {
		t.Fatal(err)
	}
	if count, timeout := stored(plain.GetJob().GetId()); count || timeout {
		t.Errorf("created without min_tasks: min_tasks stored %v, min_tasks_timeout %v; want neither", count, timeout)
	}

	held, err := c.CreateJob(t.Context(), &pb.CreateJobRequest{Name: "held", Spec: &pb.JobSpec{MinTasks: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if count, _ := stored(held.GetJob().GetId()); !count || held.GetJob().GetSpec().GetMinTasks() != 2 {
		t.Errorf("min_tasks 2 was not stored")
	}

	// Turning it off again leaves the row readable by an older release.
	job := held.GetJob()
	job.Spec.MinTasks = 0
	if _, err := c.UpdateJob(t.Context(), &pb.UpdateJobRequest{Job: job}); err != nil {
		t.Fatal(err)
	}
	if count, timeout := stored(job.GetId()); count || timeout {
		t.Errorf("updated to no min_tasks: min_tasks stored %v, min_tasks_timeout %v; want neither", count, timeout)
	}
}
