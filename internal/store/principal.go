package store

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/reliant-labs/forge/pkg/auth"
	"github.com/reliant-labs/forge/pkg/authn"
	"github.com/reliant-labs/forge/pkg/svcerr"
)

// claimsKeyUserPrefix marks a claims UserID as an API key's.
const claimsKeyUserPrefix = "apikey:"

// claimsKeyNameField is the Claims.Raw entry that carries an API key's name.
// Raw is only read for claims an API key's credential proved
// (PrincipalFromClaims), where KeyValidator alone sets it; a token's own Raw
// is never consulted for a key principal.
const claimsKeyNameField = "key_name"

// KeyValidator returns the auth.KeyValidator that authenticates API keys
// ("X-API-Key: fk_…" or "Authorization: Bearer fk_…") against the api_keys
// table on db, the serving pool. The claims it returns carry the key's role
// in Role and Roles and its job scope in OrgID (the job's id; empty means
// every job); read them back with PrincipalFromClaims, never directly.
//
// db is the bare pool, not a Service, so the auth path needs no ORM client
// and adds no second pool.
//
// Each successful validation records the key's last use (api_keys.
// last_used_at) at most once a minute per key and process, on a background
// goroutine with its own short timeout: the request never waits for it and
// never fails because of it.
func KeyValidator(db *sql.DB) auth.KeyValidator {
	touch := newKeyToucher(func(ctx context.Context, prefix string) error {
		return touchAPIKey(ctx, func(ctx context.Context, q string, args ...any) error {
			_, err := db.ExecContext(ctx, q, args...)
			return err
		}, prefix)
	})
	return auth.KeyValidatorFunc(func(ctx context.Context, key string) (*auth.Claims, error) {
		p, err := validateAPIKey(ctx, func(ctx context.Context, q string, args ...any) *sql.Row {
			return db.QueryRowContext(ctx, q, args...)
		}, key)
		if err != nil {
			return nil, err
		}
		touch.used(p.KeyPrefix)
		return &auth.Claims{
			UserID: claimsKeyUserPrefix + p.KeyPrefix,
			Role:   string(p.Role),
			Roles:  []string{string(p.Role)},
			OrgID:  p.JobID,
			Raw:    map[string]any{claimsKeyNameField: p.Name},
		}, nil
	})
}

// PrincipalFromClaims maps authenticated claims to a Principal.
//
// For an API key (claims.IsAPIKey, which only the authenticator can set) the
// role and job scope are the key row's. For a bearer token (a human admin
// signed in through the configured issuer) the principal is an admin when the
// token's roles include "admin" and has no other standing: every other token
// is rejected, because a token's own org_id / role claims are caller-chosen
// and never trusted to scope a job. ok is false when the claims grant no
// Ranger role.
func PrincipalFromClaims(claims *auth.Claims) (Principal, bool) {
	if claims == nil {
		return Principal{}, false
	}
	if claims.IsAPIKey() {
		role := Role(claims.Role)
		if !role.valid() {
			return Principal{}, false
		}
		name, _ := claims.Raw[claimsKeyNameField].(string)
		if name == "" {
			name = claims.Credential.KeyPrefix()
		}
		return Principal{
			Name:      name,
			Role:      role,
			JobID:     claims.OrgID,
			KeyPrefix: claims.Credential.KeyPrefix(),
		}, true
	}
	for _, r := range claims.Roles {
		if Role(r) == RoleAdmin {
			return Principal{Name: claims.UserID, Role: RoleAdmin}, true
		}
	}
	if Role(claims.Role) == RoleAdmin {
		return Principal{Name: claims.UserID, Role: RoleAdmin}, true
	}
	return Principal{}, false
}

// PrincipalFromContext is how a handler learns who is calling: the request's
// claims (set by the auth interceptor) mapped by PrincipalFromClaims. It
// returns an Unauthenticated error when the request carries no claims and a
// PermissionDenied one when the claims grant no Ranger role, both ready for
// svcerr.Wrap:
//
//	p, err := store.PrincipalFromContext(ctx)
//	if err != nil { return nil, svcerr.Wrap(err) }
//	if !p.CanAccessJob(job.ID) { return nil, svcerr.Wrap(svcerr.PermissionDenied("key not valid for this job")) }
func PrincipalFromContext(ctx context.Context) (Principal, error) {
	claims, ok := authn.ClaimsFromContext(ctx)
	if !ok {
		return Principal{}, fmt.Errorf("%w: no authenticated caller", svcerr.ErrUnauthenticated)
	}
	p, ok := PrincipalFromClaims(claims)
	if !ok {
		return Principal{}, svcerr.PermissionDenied("caller has no Ranger role")
	}
	return p, nil
}
