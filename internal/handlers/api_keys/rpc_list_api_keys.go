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
// Results come a page at a time (store.DefaultAPIKeyPageSize, at most
// store.MaxAPIKeyPageSize); there is no cap on the total, so a caller walks
// next_page_token until it is empty.
func (s *Service) ListAPIKeys(
	ctx context.Context,
	req *pb.ListAPIKeysRequest,
) (*pb.ListAPIKeysResponse, error) {
	if _, err := access.Admin(ctx); err != nil {
		return nil, err
	}
	page, err := s.deps.Store.ListAPIKeys(ctx, store.ListAPIKeysFilter{
		NamePrefix:     req.GetNamePrefix(),
		IncludeRevoked: req.GetIncludeRevoked(),
		PageSize:       int(req.GetPageSize()),
		PageToken:      req.GetPageToken(),
	})
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	resp := &pb.ListAPIKeysResponse{NextPageToken: page.NextPageToken, ApiKeys: make([]*pb.APIKey, 0, len(page.Keys))}
	for _, k := range page.Keys {
		resp.ApiKeys = append(resp.ApiKeys, toProto(k))
	}
	return resp, nil
}
