package assignments

import (
	"context"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/store"
)

// RequestRebalance asks the job's leader to rebalance now instead of at the
// next interval. Admin only; a failure to deliver the request is returned,
// since the caller asked for exactly that.
func (s *Service) RequestRebalance(
	ctx context.Context,
	req *pb.RequestRebalanceRequest,
) (*pb.RequestRebalanceResponse, error) {
	job, err := access.AdminJob(ctx, s.deps.Store, req.GetJob())
	if err != nil {
		return nil, err
	}
	if err := s.deps.Store.NotifyJob(ctx, job.ID, store.JobEventRebalance); err != nil {
		return nil, svcerr.Wrap(err)
	}
	return &pb.RequestRebalanceResponse{}, nil
}
