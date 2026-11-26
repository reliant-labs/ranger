package assignments

import (
	"context"
	"errors"
	"fmt"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/store"
)

// GetAssignment returns a job's latest assignment from the distributor's
// cache. Callable by an admin or a data-plane key valid for the job.
func (s *Service) GetAssignment(
	ctx context.Context,
	req *pb.GetAssignmentRequest,
) (*pb.GetAssignmentResponse, error) {
	job, _, err := access.Job(ctx, s.deps.Store, req.GetJob())
	if err != nil {
		return nil, err
	}
	a, err := s.deps.Distributor.Latest(ctx, job.ID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, svcerr.Wrap(fmt.Errorf("job has no assignment yet: %w", svcerr.ErrNotFound))
		}
		return nil, svcerr.Wrap(err)
	}
	return &pb.GetAssignmentResponse{Assignment: a}, nil
}
