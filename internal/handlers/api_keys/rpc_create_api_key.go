package api_keys

import (
	"context"
	"time"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/store"
)

// CreateAPIKey mints a dataplane, routing or proxy key, optionally scoped to
// one job, and returns its secret once.
// Auth: admin only. The admin role is refused (see mintableRole). The key
// records who minted it (store.Principal.CreatedBy) so everything a leaked
// credential minted can be found with ListAPIKeys and revoked. The secret is
// never logged.
func (s *Service) CreateAPIKey(
	ctx context.Context,
	req *pb.CreateAPIKeyRequest,
) (*pb.CreateAPIKeyResponse, error) {
	caller, err := access.Admin(ctx)
	if err != nil {
		return nil, err
	}
	role, err := mintableRole(req.GetRole())
	if err != nil {
		return nil, err
	}
	in := store.CreateAPIKeyInput{Name: req.GetName(), Role: role, CreatedBy: caller.CreatedBy()}
	if req.GetExpiresAt() != nil {
		if err := req.GetExpiresAt().CheckValid(); err != nil {
			return nil, svcerr.Wrap(svcerr.InvalidArgument("expires_at is not a valid timestamp"))
		}
		in.ExpiresAt = req.GetExpiresAt().AsTime()
		if !in.ExpiresAt.After(time.Now()) {
			return nil, svcerr.Wrap(svcerr.InvalidArgument("expires_at must be in the future"))
		}
	}
	switch scope := req.GetScope().(type) {
	case *pb.CreateAPIKeyRequest_Job:
		ref := scope.Job
		if ref.GetName() == "" {
			return nil, svcerr.Wrap(svcerr.InvalidArgument("job.name is required"))
		}
		job, err := s.deps.Store.ResolveJob(ctx, ref.GetNamespace(), ref.GetName())
		if err != nil {
			return nil, svcerr.Wrap(err)
		}
		in.JobID = job.ID
	case *pb.CreateAPIKeyRequest_JobId:
		// The store refuses an id that names no job (NotFound), in the same
		// statement that inserts the key, so a job deleted between a
		// caller's read and this mint cannot receive a key.
		in.JobID = scope.JobId
	}
	created, err := s.deps.Store.CreateAPIKey(ctx, in)
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	// An audit record of the mint: who, what, for which job. The secret is
	// not in it, and not in anything else this handler logs.
	s.deps.Logger.InfoContext(ctx, "api key created",
		"prefix", created.APIKey.Prefix, "name", created.APIKey.Name,
		"role", string(created.APIKey.Role), "job_id", created.APIKey.JobID,
		"created_by", in.CreatedBy)
	return &pb.CreateAPIKeyResponse{ApiKey: toProto(created.APIKey), Key: created.Key}, nil
}
