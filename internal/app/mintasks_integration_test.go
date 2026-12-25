package app_test

// min_tasks against the real control plane: the job's first assignment waits
// for the tasks it names, and at the latest for its timeout.

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/testkit"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

func TestMinTasksEndToEnd(t *testing.T) {
	testkit.Slow(t, "boots Postgres and a control-plane replica and waits out a min_tasks timeout")
	ctx := t.Context()
	dsn, st := migratedDSN(t)
	// No membership poll: at a deadline, only the leader's own timer can
	// publish.
	rep := startReplica(t, dsn, "replica-a", func(c *config.Config) {
		c.GetRanger().MembershipPollInterval = durationpb.New(time.Hour)
	})
	admin, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "admin", Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	jobs, _ := clients(rep.url, admin.Key)

	create := func(name string, timeout time.Duration) string {
		t.Helper()
		created, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: name, Spec: &jobsv1.JobSpec{
			MinTasks:        2,
			MinTasksTimeout: durationpb.New(timeout),
			// Nothing else may look at the job again during a wait.
			RebalanceInterval: durationpb.New(time.Hour),
			TaskTtl:           durationpb.New(time.Hour),
		}})
		if err != nil {
			t.Fatalf("CreateJob %s: %v", name, err)
		}
		return created.GetJob().GetId()
	}
	start := func(job, taskID string) {
		t.Helper()
		sl, err := rangelet.New(rangelet.Config{
			Config: rangerclient.Config{
				Target: rep.url, APIKey: admin.Key, Job: rangerclient.Job{Name: job},
				Logger: testkit.DiscardLogger(),
			},
			TaskID: taskID, Address: taskID + ":9000",
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := sl.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sl.Close(context.WithoutCancel(ctx)) })
	}
	// first waits for the job's first assignment and returns its tasks.
	first := func(jobID string) []string {
		t.Helper()
		var tasks []string
		eventually(t, "the first assignment", func() bool {
			pa, meta, err := st.LatestAssignment(ctx, jobID)
			if errors.Is(err, store.ErrNotFound) {
				return false
			}
			if err != nil {
				t.Fatal(err)
			}
			a, err := keyspace.FromProto(pa)
			if err != nil {
				t.Fatal(err)
			}
			if meta.Generation != 1 {
				t.Fatalf("generation = %d, want 1", meta.Generation)
			}
			tasks = taskIDs(a)
			return true
		})
		return tasks
	}

	// Two tasks 600ms apart are both in the first assignment.
	pair := create("pair", time.Minute)
	start("pair", "task-0")
	// forge:lint-disable-next-line forge-test-fixed-sleep: the gap between the two starts is the case under test
	<-time.After(600 * time.Millisecond)
	if _, _, err := st.LatestAssignment(ctx, pair); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("assigned before the second task started: %v", err)
	}
	start("pair", "task-1")
	if got := first(pair); !slices.Equal(got, []string{"task-0", "task-1"}) {
		t.Errorf("first assignment tasks = %v, want both", got)
	}

	// A job whose second task never starts says it is waiting, then publishes
	// over the one it has.
	solo := create("solo", 3*time.Second)
	start("solo", "task-0")
	var held *jobsv1.AwaitingTasks
	eventually(t, "the status to show the wait", func() bool {
		resp, err := jobs.GetJobStatus(ctx, &jobsv1.GetJobStatusRequest{Job: &sharedv1.JobRef{Name: "solo"}})
		if err != nil {
			t.Fatal(err)
		}
		held = resp.GetLeaderStatus().GetAwaitingTasks()
		return held != nil
	})
	if held.GetMinTasks() != 2 || held.GetEligibleTasks() != 1 || held.GetPublishBy() == nil {
		t.Errorf("awaiting_tasks = %v, want 1 of 2 and a time", held)
	}
	if got := first(solo); !slices.Equal(got, []string{"task-0"}) {
		t.Errorf("first assignment tasks = %v, want task-0", got)
	}
}
