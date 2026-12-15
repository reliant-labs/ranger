package api_keys

import (
	"context"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
)

// CreateAPIKey implements the CreateAPIKey RPC.
// FORGE_SCAFFOLD: implement business logic; remove this marker when done.
// forge:gen unwired-stub symbol=api_keys.CreateAPIKey
func (s *Service) CreateAPIKey(
	ctx context.Context,
	req *pb.CreateAPIKeyRequest,
) (*pb.CreateAPIKeyResponse, error) {
	return nil, svcerr.Wrap(svcerr.ScaffoldStub("CreateAPIKey"))
}
