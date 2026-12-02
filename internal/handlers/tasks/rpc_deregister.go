package tasks

import (
	"context"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/jobspec"
)

// Deregister removes one task incarnation at once so its ranges are
// reassigned without waiting out the task TTL. In a LEASED job it asserts
// that the process has stopped serving (the Rangelet drops its lease first);
// the row is kept, draining, while a predecessor it replaced may still hold a
// grant. Deregistering a task that is
// already gone succeeds and wakes no one. In a kubernetes job it succeeds
// and does nothing: Kubernetes decides that job's membership. Admins and data-plane keys valid for
// the job may call it; routing keys may not.
func (s *Service) Deregister(
	ctx context.Context,
	req *pb.DeregisterRequest,
) (*pb.DeregisterResponse, error) {
	job, _, err := access.TaskJob(ctx, s.deps.Store, req.GetJob())
	if err != nil {
		return nil, err
	}
	if err := validateIdentity(req.GetTaskId(), req.GetIncarnation()); err != nil {
		return nil, svcerr.Wrap(err)
	}
	settings, err := jobspec.Resolve(job.Spec, s.deps.Config.GetRanger())
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	if settings.MembershipSource == jobspec.MembershipKubernetes {
		// Kubernetes decides a kubernetes job's membership: the pod's
		// terminating endpoint already drained it, and its deletion
		// removes it. Nothing to do.
		return &pb.DeregisterResponse{}, nil
	}
	removed, err := s.deps.Store.Deregister(ctx, job.ID, req.GetTaskId(), req.GetIncarnation(), settings.LeaseGap)
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	if removed {
		s.notifyMembership(ctx, job.ID)
	}
	return &pb.DeregisterResponse{}, nil
}
