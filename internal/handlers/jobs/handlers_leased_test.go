package jobs_test

import (
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/handlers/jobs"
)

// TestLeasedJobFixedFields: a LEASED job stores its resolved lease_duration
// at creation, and neither its consistency nor its lease length can change.
func TestLeasedJobFixedFields(t *testing.T) {
	db := crudTestDB(t)
	svc := jobs.NewTestJobs(t, jobs.WithDB(db))
	ctx := crudTestCtx()

	leased := sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED
	created, err := svc.CreateJob(ctx, &pb.CreateJobRequest{Name: "kv", Spec: &pb.JobSpec{Consistency: leased}})
	if err != nil {
		t.Fatal(err)
	}
	job := created.GetJob()
	if got := job.GetSpec().GetLeaseDuration().AsDuration(); got != 10*time.Second {
		t.Fatalf("stored lease_duration = %v, want the resolved default 10s written at creation", got)
	}
	if got := job.GetSpec().GetTaskTtl().AsDuration(); got != 15*time.Second {
		t.Fatalf("stored task_ttl = %v, want the resolved default 15s written at creation (review fix 16)", got)
	}

	update := func(mut func(*pb.JobSpec)) error {
		j := proto.Clone(job).(*pb.Job)
		mut(j.Spec)
		_, err := svc.UpdateJob(ctx, &pb.UpdateJobRequest{Job: j})
		return err
	}
	for _, tc := range []struct {
		name string
		mut  func(*pb.JobSpec)
		want connect.Code
	}{
		{"consistency to eventual", func(s *pb.JobSpec) {
			s.Consistency = sharedv1.ConsistencyMode_CONSISTENCY_MODE_EVENTUAL
			s.LeaseDuration = nil
		}, connect.CodeFailedPrecondition},
		{"longer lease", func(s *pb.JobSpec) {
			s.TaskTtl = durationpb.New(30 * time.Second)
			s.LeaseDuration = durationpb.New(20 * time.Second)
		}, connect.CodeFailedPrecondition},
		{"unchanged lease, longer ttl", func(s *pb.JobSpec) { s.TaskTtl = durationpb.New(30 * time.Second) }, 0},
		{"lease omitted keeps the stored one", func(s *pb.JobSpec) {
			s.TaskTtl = durationpb.New(30 * time.Second)
			s.LeaseDuration = nil
		}, 0},
	} {
		err := update(tc.mut)
		if got := svcerr.CodeV2(err); (tc.want == 0 && err != nil) || (tc.want != 0 && got != tc.want) {
			t.Errorf("%s: err = %v (code %v), want code %v", tc.name, err, got, tc.want)
		}
	}
	got, err := svc.GetJob(ctx, &pb.GetJobRequest{Id: job.GetId()})
	if err != nil {
		t.Fatal(err)
	}
	if d := got.GetJob().GetSpec().GetLeaseDuration().AsDuration(); d != 10*time.Second {
		t.Errorf("lease_duration after updates = %v, want 10s", d)
	}

	// An eventual job cannot become leased.
	ev, err := svc.CreateJob(ctx, &pb.CreateJobRequest{Name: "ev", Spec: &pb.JobSpec{}})
	if err != nil {
		t.Fatal(err)
	}
	j := proto.Clone(ev.GetJob()).(*pb.Job)
	j.Spec = &pb.JobSpec{Consistency: leased}
	if _, err := svc.UpdateJob(ctx, &pb.UpdateJobRequest{Job: j}); svcerr.CodeV2(err) != connect.CodeFailedPrecondition {
		t.Errorf("eventual to leased = %v, want FailedPrecondition", err)
	}
}
