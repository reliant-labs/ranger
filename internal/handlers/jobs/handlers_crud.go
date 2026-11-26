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
	"fmt"
	"slices"
	"strings"

	"github.com/reliant-labs/forge/pkg/crud"
	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/loadsource"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
)

// validateSpec refuses a spec the assigner could not run, at write time.
func (s *Service) validateSpec(spec *pb.JobSpec) error {
	cfg := s.deps.Config.GetRanger()
	_, err := jobspec.Validate(spec, cfg, loadsource.Env{
		PrometheusURL:          cfg.GetPrometheusUrl(),
		PrometheusAllowedHosts: cfg.GetPrometheusAllowedHosts(),
		MaxReportAge:           cfg.GetLoadReportMaxAge().AsDuration(),
	})
	return svcerr.Wrap(err)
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
	if err := s.validateSpec(req.Spec); err != nil {
		return nil, err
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
			if err := s.validateSpec(req.Job.Spec); err != nil {
				return nil, err
			}
		}
	}
	return crud.Update(s.crudUpdateJobOp())(ctx, req)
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
