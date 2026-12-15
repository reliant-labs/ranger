package api_keys

import (
	"context"
	"time"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
)

// RevokeAPIKey revokes the key with the given lookup prefix, effective
// immediately.
// Auth: admin only. Revoking a revoked key succeeds; an unknown prefix is
// NotFound.
func (s *Service) RevokeAPIKey(
	ctx context.Context,
	req *pb.RevokeAPIKeyRequest,
) (*pb.RevokeAPIKeyResponse, error) {
	caller, err := access.Admin(ctx)
	if err != nil {
		return nil, err
	}
	var at time.Time
	if req.GetAt() != nil {
		if err := req.GetAt().CheckValid(); err != nil {
			return nil, svcerr.Wrap(svcerr.InvalidArgument("at is not a valid timestamp"))
		}
		at = req.GetAt().AsTime()
	}
	if err := s.deps.Store.RevokeAPIKey(ctx, req.GetPrefix(), at); err != nil {
		return nil, svcerr.Wrap(err)
	}
	s.deps.Logger.InfoContext(ctx, "api key revoked", "prefix", req.GetPrefix(), "at", at, "revoked_by", caller.CreatedBy())
	return &pb.RevokeAPIKeyResponse{}, nil
}
