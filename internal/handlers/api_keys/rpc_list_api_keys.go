package api_keys

import (
	"context"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
)

// ListAPIKeys implements the ListAPIKeys RPC.
// FORGE_SCAFFOLD: implement business logic; remove this marker when done.
// forge:gen unwired-stub symbol=api_keys.ListAPIKeys
func (s *Service) ListAPIKeys(
	ctx context.Context,
	req *pb.ListAPIKeysRequest,
) (*pb.ListAPIKeysResponse, error) {
	return nil, svcerr.Wrap(svcerr.ScaffoldStub("ListAPIKeys"))
}
