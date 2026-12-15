package api_keys

import (
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

// mintableRole maps the wire role of a key to mint onto a store role. The
// admin role is refused here, not in the store: `ranger apikey create` (which
// has database access) is the only way to mint one, so revoking a leaked
// admin key ends its holder's admin access (docs/design/operator.md,
// Decision 5). An unspecified or unknown role is the caller's mistake.
func mintableRole(r pb.APIKeyRole) (store.Role, error) {
	switch r {
	case pb.APIKeyRole_API_KEY_ROLE_DATAPLANE:
		return store.RoleDataplane, nil
	case pb.APIKeyRole_API_KEY_ROLE_ROUTING:
		return store.RoleRouter, nil
	case pb.APIKeyRole_API_KEY_ROLE_PROXY:
		return store.RoleProxy, nil
	case pb.APIKeyRole_API_KEY_ROLE_ADMIN:
		return "", svcerr.Wrap(svcerr.PermissionDenied(
			"admin keys cannot be created through the API: mint one with `ranger apikey create --role admin` (docs/design/operator.md, Decision 5)"))
	}
	return "", svcerr.Wrap(svcerr.InvalidArgument("role must be one of dataplane, routing or proxy"))
}

// wireRole maps a stored role onto the wire enum. An unrecognised role (a
// row written by a newer version) reads as unspecified rather than failing the
// whole list.
func wireRole(r store.Role) pb.APIKeyRole {
	switch r {
	case store.RoleAdmin:
		return pb.APIKeyRole_API_KEY_ROLE_ADMIN
	case store.RoleDataplane:
		return pb.APIKeyRole_API_KEY_ROLE_DATAPLANE
	case store.RoleRouter:
		return pb.APIKeyRole_API_KEY_ROLE_ROUTING
	case store.RoleProxy:
		return pb.APIKeyRole_API_KEY_ROLE_PROXY
	}
	return pb.APIKeyRole_API_KEY_ROLE_UNSPECIFIED
}

// toProto projects a stored key's metadata onto the wire. job is set only
// while the scoped job still exists; job_id is kept after it is deleted.
// Zero timestamps stay unset.
func toProto(k store.APIKey) *pb.APIKey {
	out := &pb.APIKey{
		Prefix:    k.Prefix,
		Name:      k.Name,
		Role:      wireRole(k.Role),
		JobId:     k.JobID,
		CreatedAt: timestamppb.New(k.CreatedAt),
		CreatedBy: k.CreatedBy,
	}
	if k.JobName != "" {
		out.Job = &sharedv1.JobRef{Namespace: k.JobNamespace, Name: k.JobName}
	}
	if !k.ExpiresAt.IsZero() {
		out.ExpiresAt = timestamppb.New(k.ExpiresAt)
	}
	if !k.RevokedAt.IsZero() {
		out.RevokedAt = timestamppb.New(k.RevokedAt)
	}
	if !k.LastUsedAt.IsZero() {
		out.LastUsedAt = timestamppb.New(k.LastUsedAt)
	}
	return out
}
