// yours: scaffolded once, never touched again — forge will not overwrite this file
// Each method delegates to github.com/reliant-labs/forge/pkg/crud (error mapping, cursor
// pagination, page-size clamping, ordering, total counts, update masks); the per-entity wiring is
// regenerated in handlers_crud_ops_gen.go.
// pkg/crud never reads the caller on its own. The interceptor already turned away anyone without a
// valid token (unless the rpc declares auth_required: false; pkg/middleware/procedures_gen.go).
// For a table whose migration declares `forge:owner=`, the generated op asks your
// crud.OwnerResolver (Deps.Owners) who the caller is and scopes every read and write to their
// rows. For every other table, WHO MAY DO WHAT and WHICH ROWS THEY MAY SEE are yours: import
// "github.com/reliant-labs/ranger/pkg/middleware", resolve the caller with
// middleware.GetUser(ctx), and wrap the op's Filters in a WHERE on those claims. See `forge skill
// load auth`.
// EACH METHOD'S `Auth:` LINE says which case it is, read from its rpc's auth_required and its
// table's forge:owner declaration:
// AUTHENTICATED, UNSCOPED — only a valid token reaches it, and nothing in its body reads who that
// is yet: the paragraph above is the to-do.
// Customize an RPC by replacing its delegation here; CRUD RPCs added later are appended by `forge
// generate`, and your content is never modified.
package jobs

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/crud"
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

// refuseNestedSpecPaths rejects an update mask that names a field inside the
// spec ("spec.task_ttl"). crud.Update matches mask paths against whole
// columns, so it would refuse these too; doing it here keeps spec validation
// from depending on that, and says what to send instead. The spec is one JSON
// column: update it whole.
func refuseNestedSpecPaths(paths []string) error {
	for _, p := range paths {
		if strings.HasPrefix(p, "spec.") {
			return svcerr.Wrap(svcerr.InvalidArgument(fmt.Sprintf(
				"update_mask path %q is not supported: the spec is one column, so name %q and send the whole spec", p, "spec")))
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

// UpdateJob delegates CRUD update to pkg/crud.
// Auth: admin only. AIP-134: req.UpdateMask is honored (empty or "*" = full replace); op.ReadOnly columns are refused in it and kept on a full replace.
// The namespace is normalized and, when the spec is written, validated first.
func (s *Service) UpdateJob(
	ctx context.Context,
	req *pb.UpdateJobRequest,
) (*pb.UpdateJobResponse, error) {
	if _, err := access.Admin(ctx); err != nil {
		return nil, err
	}
	if req.Job != nil {
		req.Job.Namespace = store.NormalizeNamespace(req.Job.Namespace)
		if err := refuseNestedSpecPaths(req.GetUpdateMask().GetPaths()); err != nil {
			return nil, err
		}
		if touchesSpec(req.GetUpdateMask().GetPaths()) {
			if err := s.prepareSpecUpdate(ctx, req.Job); err != nil {
				return nil, err
			}
		}
	}
	return crud.Update(s.crudUpdateJobOp())(ctx, req)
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
// Auth: admin only.
func (s *Service) DeleteJob(
	ctx context.Context,
	req *pb.DeleteJobRequest,
) (*pb.DeleteJobResponse, error) {
	if _, err := access.Admin(ctx); err != nil {
		return nil, err
	}
	return crud.Delete(s.crudDeleteJobOp())(ctx, req)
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
