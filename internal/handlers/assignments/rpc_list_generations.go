package assignments

import (
	"context"
	"encoding/base64"
	"strconv"

	"github.com/reliant-labs/forge/pkg/svcerr"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
)

// Page sizes for ListGenerations.
const (
	defaultGenerationsLimit = 20
	maxGenerationsLimit     = 100
)

// ListGenerations summarizes a job's retained generations, newest first, a
// page at a time. Callable by an admin or a data-plane or routing key valid for
// the job.
//
// A page token is opaque to clients: it names the last generation of the
// previous page, and the next page holds the generations below it.
func (s *Service) ListGenerations(
	ctx context.Context,
	req *pb.ListGenerationsRequest,
) (*pb.ListGenerationsResponse, error) {
	job, _, err := access.Job(ctx, s.deps.Store, req.GetJob())
	if err != nil {
		return nil, err
	}
	limit := int(req.GetLimit())
	if limit == 0 {
		limit = defaultGenerationsLimit
	}
	limit = min(limit, maxGenerationsLimit)
	before, err := decodePageToken(req.GetPageToken())
	if err != nil {
		return nil, svcerr.Wrap(err)
	}

	// One extra row says whether another page exists.
	metas, err := s.deps.Store.ListGenerations(ctx, job.ID, limit+1, before)
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	more := len(metas) > limit
	if more {
		metas = metas[:limit]
	}
	resp := &pb.ListGenerationsResponse{Generations: make([]*pb.GenerationSummary, 0, len(metas))}
	for _, m := range metas {
		g := &pb.GenerationSummary{
			Generation: m.Generation,
			Stats: &sharedv1.AssignmentStats{
				Imbalance:  m.Imbalance,
				KeyChurn:   m.KeyChurn,
				TotalLoad:  m.TotalLoad,
				RangeCount: uint32(m.RangeCount),
				TaskCount:  uint32(m.TaskCount),
				Balancer:   m.Balancer,
				Reason:     m.Reason,
			},
			Leader: m.Leader,
		}
		if !m.CreatedAt.IsZero() {
			g.CreatedAt = timestamppb.New(m.CreatedAt)
		}
		resp.Generations = append(resp.Generations, g)
	}
	if more {
		resp.NextPageToken = encodePageToken(metas[len(metas)-1].Generation)
	}
	return resp, nil
}

// encodePageToken makes the opaque token that continues below generation.
func encodePageToken(generation uint64) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatUint(generation, 10)))
}

// decodePageToken returns the generation a page continues below; 0 for the
// empty token (from the newest). A malformed token is InvalidArgument.
func decodePageToken(token string) (uint64, error) {
	if token == "" {
		return 0, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return 0, svcerr.InvalidArgument("invalid page_token")
	}
	gen, err := strconv.ParseUint(string(raw), 10, 64)
	if err != nil || gen == 0 {
		return 0, svcerr.InvalidArgument("invalid page_token")
	}
	return gen, nil
}
