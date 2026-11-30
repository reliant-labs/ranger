// Package access is the authorization step every Ranger RPC shares: who is
// calling, and whether they may act on the job they named.
package access

import (
	"context"
	"errors"

	"github.com/reliant-labs/forge/pkg/svcerr"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

// maxRefLen bounds a job reference's parts; the job schema caps names at 63.
const maxRefLen = 253

// Admin authenticates the caller and requires the admin role.
func Admin(ctx context.Context) (store.Principal, error) {
	p, err := store.PrincipalFromContext(ctx)
	if err != nil {
		return store.Principal{}, svcerr.Wrap(err)
	}
	if p.Role != store.RoleAdmin {
		return store.Principal{}, svcerr.Wrap(svcerr.PermissionDenied("admin role required"))
	}
	return p, nil
}

// Job authenticates the caller, resolves ref to a job and requires that the
// caller may READ it (store.Principal.CanAccessJob): an admin, or a
// data-plane or routing key valid for the job. A job-scoped key learns nothing
// about other jobs: naming one that does not exist is refused exactly as
// naming one that exists but is not its own.
func Job(ctx context.Context, st store.Service, ref *sharedv1.JobRef) (store.Job, store.Principal, error) {
	p, err := store.PrincipalFromContext(ctx)
	if err != nil {
		return store.Job{}, store.Principal{}, svcerr.Wrap(err)
	}
	return resolve(ctx, st, p, ref, store.Principal.CanAccessJob)
}

// TaskJob is Job for the RPCs that act as a task of the job (Heartbeat,
// Deregister): it requires store.Principal.CanActAsTask, so an admin or a
// data-plane key valid for the job passes and a routing key never does. A
// caller without the role is refused before the job is looked up.
func TaskJob(ctx context.Context, st store.Service, ref *sharedv1.JobRef) (store.Job, store.Principal, error) {
	p, err := store.PrincipalFromContext(ctx)
	if err != nil {
		return store.Job{}, store.Principal{}, svcerr.Wrap(err)
	}
	if p.Role != store.RoleAdmin && p.Role != store.RoleDataplane {
		return store.Job{}, p, svcerr.Wrap(svcerr.PermissionDenied("a data-plane or admin key is required to act as a task"))
	}
	return resolve(ctx, st, p, ref, store.Principal.CanActAsTask)
}

// ReportJob is Job for the RPCs that report the load a router sent
// (LoadService.ReportLoad): it requires store.Principal.CanReportLoad, so an
// admin or a proxy key valid for the job passes and a routing or data-plane
// key never does. A caller without the role is refused before the job is
// looked up.
func ReportJob(ctx context.Context, st store.Service, ref *sharedv1.JobRef) (store.Job, store.Principal, error) {
	p, err := store.PrincipalFromContext(ctx)
	if err != nil {
		return store.Job{}, store.Principal{}, svcerr.Wrap(err)
	}
	if p.Role != store.RoleAdmin && p.Role != store.RoleProxy {
		return store.Job{}, p, svcerr.Wrap(svcerr.PermissionDenied("a proxy or admin key is required to report router load"))
	}
	return resolve(ctx, st, p, ref, store.Principal.CanReportLoad)
}

// AdminJob is Job for an RPC only an admin may call.
func AdminJob(ctx context.Context, st store.Service, ref *sharedv1.JobRef) (store.Job, error) {
	p, err := Admin(ctx)
	if err != nil {
		return store.Job{}, err
	}
	job, _, err := resolve(ctx, st, p, ref, store.Principal.CanAccessJob)
	return job, err
}

// resolve looks ref up and applies allowed (a Principal method) to the job.
func resolve(
	ctx context.Context,
	st store.Service,
	p store.Principal,
	ref *sharedv1.JobRef,
	allowed func(store.Principal, string) bool,
) (store.Job, store.Principal, error) {
	name := ref.GetName()
	if name == "" {
		return store.Job{}, p, svcerr.Wrap(svcerr.InvalidArgument("job.name is required"))
	}
	if len(name) > maxRefLen || len(ref.GetNamespace()) > maxRefLen {
		return store.Job{}, p, svcerr.Wrap(svcerr.InvalidArgument("job reference is too long"))
	}
	job, err := st.ResolveJob(ctx, ref.GetNamespace(), name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) && p.Role != store.RoleAdmin && p.JobID != "" {
			return store.Job{}, p, svcerr.Wrap(svcerr.PermissionDenied("key not valid for this job"))
		}
		return store.Job{}, p, svcerr.Wrap(err)
	}
	if !allowed(p, job.ID) {
		return store.Job{}, p, svcerr.Wrap(svcerr.PermissionDenied("key not valid for this job"))
	}
	return job, p, nil
}
