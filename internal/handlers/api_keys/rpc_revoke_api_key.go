package api_keys

import (
	"context"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
)

// RevokeAPIKey implements the RevokeAPIKey RPC.
// FORGE_SCAFFOLD: implement business logic; remove this marker when done.
// forge:gen unwired-stub symbol=api_keys.RevokeAPIKey
func (s *Service) RevokeAPIKey(
	ctx context.Context,
	req *pb.RevokeAPIKeyRequest,
) (*pb.RevokeAPIKeyResponse, error) {
	return nil, svcerr.Wrap(svcerr.ScaffoldStub("RevokeAPIKey"))
}
