package tasks

import (
	"context"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
)

// Deregister removes one task incarnation at once so its ranges are
// reassigned without waiting out the task TTL. Deregistering a task that is
// already gone succeeds and wakes no one. Admins and data-plane keys valid for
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
	removed, err := s.deps.Store.Deregister(ctx, job.ID, req.GetTaskId(), req.GetIncarnation())
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	if removed {
		s.notifyMembership(ctx, job.ID)
	}
	return &pb.DeregisterResponse{}, nil
}
