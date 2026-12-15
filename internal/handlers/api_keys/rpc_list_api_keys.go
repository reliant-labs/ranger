package api_keys

import (
	"context"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/store"
)

// ListAPIKeys lists keys, oldest first, never their secrets.
// Auth: admin only. Revoked keys are left out unless include_revoked is set.
// The result is bounded (store.MaxListedAPIKeys): a longer one is
// ResourceExhausted, and name_prefix narrows it.
func (s *Service) ListAPIKeys(
	ctx context.Context,
	req *pb.ListAPIKeysRequest,
) (*pb.ListAPIKeysResponse, error) {
	if _, err := access.Admin(ctx); err != nil {
		return nil, err
	}
	keys, err := s.deps.Store.ListAPIKeys(ctx, store.ListAPIKeysFilter{
		NamePrefix:     req.GetNamePrefix(),
		IncludeRevoked: req.GetIncludeRevoked(),
	})
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	resp := &pb.ListAPIKeysResponse{ApiKeys: make([]*pb.APIKey, 0, len(keys))}
	for _, k := range keys {
		resp.ApiKeys = append(resp.ApiKeys, toProto(k))
	}
	return resp, nil
}
