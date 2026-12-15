package api_keys

import (
	"context"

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
	if err := s.deps.Store.RevokeAPIKey(ctx, req.GetPrefix()); err != nil {
		return nil, svcerr.Wrap(err)
	}
	s.deps.Logger.InfoContext(ctx, "api key revoked", "prefix", req.GetPrefix(), "revoked_by", caller.CreatedBy())
	return &pb.RevokeAPIKeyResponse{}, nil
}
