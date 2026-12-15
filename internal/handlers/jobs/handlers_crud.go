// Job CRUD. Each method delegates to github.com/reliant-labs/forge/pkg/crud
// (error mapping, cursor pagination, page-size clamping, ordering, total
// counts, update masks); the per-entity wiring is regenerated in
// handlers_crud_ops_gen.go.
//
// pkg/crud never reads the caller. The interceptor has already turned away
// anyone without a valid credential, and every method here then checks its
// caller with internal/handlers/access before touching a row: job CRUD is
// admin only (SECURITY.md, Roles). Each method's `Auth:` line says so.
package jobs

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/crud"
	"github.com/reliant-labs/forge/pkg/orm"
	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/loadsource"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
)

// validateSpec refuses a spec the assigner could not run, at write time.
func (s *Service) validateSpec(spec *pb.JobSpec) (jobspec.Settings, error) {
	cfg := s.deps.Config.GetRanger()
	st, err := jobspec.Validate(spec, cfg, loadsource.Env{
		PrometheusURL:          cfg.GetPrometheusUrl(),
		PrometheusAllowedHosts: cfg.GetPrometheusAllowedHosts(),
		MaxReportAge:           cfg.GetLoadReportMaxAge().AsDuration(),
	})
	return st, svcerr.Wrap(err)
}

// fixLease writes a LEASED spec's resolved lease_duration and task_ttl into
// it, so the stored job keeps the lease length it was created with even if
// the server's defaults change later (the control plane judges expiry by the
// current value, and grants already handed out must not outlive it), and so
// the stored spec resolves from itself alone (design fix 16).
func fixLease(spec *pb.JobSpec, st jobspec.Settings) {
	if !st.Leased {
		return
	}
	if spec.GetLeaseDuration() == nil {
		spec.LeaseDuration = durationpb.New(st.LeaseDuration)
	}
	if spec.GetTaskTtl() == nil {
		spec.TaskTtl = durationpb.New(st.TaskTTL)
	}
}

// checkFixedFields refuses an update that changes what v0.2 fixes at
// creation: the consistency mode and, for a LEASED job, the lease duration
// (a spec that omits it keeps the stored one). next is the new spec, already
// validated as st.
func (s *Service) checkFixedFields(ctx context.Context, id string, next *pb.JobSpec, st jobspec.Settings) error {
	// Read through the same CRUD path the update writes through.
	got, err := crud.Get(s.crudGetJobOp())(ctx, &pb.GetJobRequest{Id: id})
	if errors.Is(err, svcerr.ErrNotFound) {
		return nil // the update itself reports the missing job
	}
	if err != nil {
		return err
	}
	cur := got.GetJob().GetSpec()
	old, err := jobspec.Resolve(cur, s.deps.Config.GetRanger())
	if err != nil {
		// The stored spec no longer resolves (server defaults moved): judge
		// by what it says, not what it resolves to.
		old = jobspec.Settings{Leased: cur.GetConsistency() == sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED,
			LeaseDuration: cur.GetLeaseDuration().AsDuration()}
	}
	if old.Leased != st.Leased {
		return svcerr.Wrap(svcerr.FailedPrecondition("consistency is fixed when a job is created; create a new job to change it"))
	}
	if !st.Leased {
		return nil
	}
	if next.GetTaskTtl() == nil {
		// task_ttl may change (it is not safety-relevant), but an update that
		// omits it keeps the stored one rather than the server default.
		next.TaskTtl = durationpb.New(old.TaskTTL)
	}
	if next.GetLeaseDuration() == nil {
		next.LeaseDuration = durationpb.New(old.LeaseDuration)
		return s.revalidate(next)
	}
	if st.LeaseDuration != old.LeaseDuration {
		return svcerr.Wrap(svcerr.FailedPrecondition(fmt.Sprintf(
			"lease_duration is fixed when a LEASED job is created (%s); shortening it would let leases already granted outlive what Ranger assumes", old.LeaseDuration)))
	}
	return s.revalidate(next)
}

// touchesSpec reports whether an update mask writes the spec (an empty mask
// or "*" replaces the whole job).
func touchesSpec(paths []string) bool {
	return len(paths) == 0 || slices.Contains(paths, "*") || slices.Contains(paths, "spec")
}

// nestedColumns are the columns that hold a structure stored whole: the spec
// and the labels are each one JSON column, written entirely or not at all.
var nestedColumns = []string{"spec", "labels"}

// refuseNestedPaths rejects an update mask that names a field inside the
// spec ("spec.task_ttl") or a single label ("labels.team"). crud.Update
// matches mask paths against whole columns, so it would refuse these too;
// doing it here keeps spec validation from depending on that, and says what
// to send instead: the column, whole.
func refuseNestedPaths(paths []string) error {
	for _, p := range paths {
		for _, col := range nestedColumns {
			if strings.HasPrefix(p, col+".") {
				return svcerr.Wrap(svcerr.InvalidArgument(fmt.Sprintf(
					"update_mask path %q is not supported: %s is one column, so name %q and send the whole %s", p, col, col, col)))
			}
		}
	}
	return nil
}

// CreateJob delegates CRUD create to pkg/crud.
// Auth: admin only. The namespace is normalized and the spec validated first.
func (s *Service) CreateJob(
	ctx context.Context,
	req *pb.CreateJobRequest,
) (*pb.CreateJobResponse, error) {
	if _, err := access.Admin(ctx); err != nil {
		return nil, err
	}
	req.Namespace = store.NormalizeNamespace(req.Namespace)
	if err := checkLabels("labels", req.Labels); err != nil {
		return nil, err
	}
	st, err := s.validateSpec(req.Spec)
	if err != nil {
		return nil, err
	}
	if st.Leased {
		if req.Spec == nil {
			req.Spec = &pb.JobSpec{}
		}
		fixLease(req.Spec, st)
	}
	resp, err := crud.Create(s.crudCreateJobOp())(ctx, req)
	metrics.RecordCreated(ctx, "Job", err)
	return resp, err
}

// GetJob delegates CRUD get to pkg/crud.
// Auth: admin only.
func (s *Service) GetJob(
	ctx context.Context,
	req *pb.GetJobRequest,
) (*pb.GetJobResponse, error) {
	if _, err := access.Admin(ctx); err != nil {
		return nil, err
	}
	return crud.Get(s.crudGetJobOp())(ctx, req)
}

// fullReplaceColumns are the columns a full-replace UpdateJob (no mask, or
// "*") writes: everything but labels, which only a mask naming "labels"
// changes, so that a client that predates labels cannot erase the operator's
// ownership marker by sending the job back as it knows it.
var fullReplaceColumns = []string{"namespace", "name", "description", "spec"}

// maskNamesLabels reports whether an update mask writes the labels column.
func maskNamesLabels(paths []string) bool { return slices.Contains(paths, "labels") }

// isFullReplace reports whether an update mask means "replace the job".
func isFullReplace(paths []string) bool {
	return len(paths) == 0 || slices.Contains(paths, "*")
}

// UpdateJob delegates CRUD update to pkg/crud.
// Auth: admin only. AIP-134: req.UpdateMask is honored; op.ReadOnly columns are refused in it.
// The namespace is normalized and, when the spec is written, validated first.
// The mask path "labels" replaces the whole label map (an empty map clears
// it); a path inside it ("labels.team") is refused, like one inside the spec.
// A full replace (empty mask or "*") writes the other columns and keeps the
// stored labels.
// expected_labels is a precondition checked and written in one transaction
// under the row lock (lockAndCheckLabels).
func (s *Service) UpdateJob(
	ctx context.Context,
	req *pb.UpdateJobRequest,
) (*pb.UpdateJobResponse, error) {
	if _, err := access.Admin(ctx); err != nil {
		return nil, err
	}
	if req.Job == nil {
		return crud.Update(s.crudUpdateJobOp())(ctx, req) // the generic "job is required"
	}
	req.Job.Namespace = store.NormalizeNamespace(req.Job.Namespace)
	paths := req.GetUpdateMask().GetPaths()
	if err := refuseNestedPaths(paths); err != nil {
		return nil, err
	}
	if err := checkLabels("labels", req.Job.Labels); err != nil {
		return nil, err
	}
	if err := checkLabels("expected_labels", req.ExpectedLabels); err != nil {
		return nil, err
	}
	if touchesSpec(paths) {
		if err := s.prepareSpecUpdate(ctx, req.Job); err != nil {
			return nil, err
		}
	}
	op := s.crudUpdateJobOp()
	if isFullReplace(paths) {
		cols := fullReplaceColumns
		if maskNamesLabels(paths) {
			cols = append(slices.Clone(cols), "labels")
		}
		op.Mask = func(*pb.UpdateJobRequest) []string { return cols }
	}
	write := func(ctx context.Context) (*pb.UpdateJobResponse, error) { return crud.Update(op)(ctx, req) }
	if len(req.ExpectedLabels) == 0 {
		return write(ctx)
	}
	var resp *pb.UpdateJobResponse
	err := s.deps.DB.RunTx(ctx, orm.ReadCommitted, func(ctx context.Context) error {
		if err := s.lockAndCheckLabels(ctx, req.Job.Id, req.ExpectedLabels); err != nil {
			return err
		}
		var err error
		resp, err = write(ctx)
		return err
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// revalidate re-checks a spec after checkFixedFields filled in stored
// values, which may conflict with what the update set (a task_ttl too short
// for the kept lease_duration).
func (s *Service) revalidate(spec *pb.JobSpec) error {
	_, err := s.validateSpec(spec)
	return err
}

// prepareSpecUpdate validates the spec an update writes and refuses changes
// to what is fixed at creation (checkFixedFields), filling a LEASED spec's
// omitted lease_duration from the stored one.
func (s *Service) prepareSpecUpdate(ctx context.Context, job *pb.Job) error {
	st, err := s.validateSpec(job.Spec)
	if err != nil {
		return err
	}
	if job.Spec == nil && st.Leased {
		job.Spec = &pb.JobSpec{}
	}
	return s.checkFixedFields(ctx, job.Id, job.Spec, st)
}

// DeleteJob delegates CRUD delete to pkg/crud.
// Auth: admin only. expected_labels is a precondition checked and applied in
// one transaction under the row lock (lockAndCheckLabels).
func (s *Service) DeleteJob(
	ctx context.Context,
	req *pb.DeleteJobRequest,
) (*pb.DeleteJobResponse, error) {
	if _, err := access.Admin(ctx); err != nil {
		return nil, err
	}
	if err := checkLabels("expected_labels", req.ExpectedLabels); err != nil {
		return nil, err
	}
	if len(req.ExpectedLabels) == 0 {
		return crud.Delete(s.crudDeleteJobOp())(ctx, req)
	}
	var resp *pb.DeleteJobResponse
	err := s.deps.DB.RunTx(ctx, orm.ReadCommitted, func(ctx context.Context) error {
		if err := s.lockAndCheckLabels(ctx, req.Id, req.ExpectedLabels); err != nil {
			return err
		}
		var err error
		resp, err = crud.Delete(s.crudDeleteJobOp())(ctx, req)
		return err
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// ListJobs delegates CRUD list to pkg/crud.
// Auth: admin only.
func (s *Service) ListJobs(
	ctx context.Context,
	req *pb.ListJobsRequest,
) (*pb.ListJobsResponse, error) {
	if _, err := access.Admin(ctx); err != nil {
		return nil, err
	}
	return crud.List(s.crudListJobsOp())(ctx, req)
}
