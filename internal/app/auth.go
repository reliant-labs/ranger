// How a presented credential is checked (SECURITY.md describes the model):
//
//   - SetupAuth — admin bearer tokens (JWTs) from the issuer the jwt_*
//     config fields name. The UserAuth provider (providers.go) threads the
//     authenticator it returns into the auth interceptor (internal/middleware
//     AuthDeps.Validate), so a server that cannot authenticate refuses to
//     start.
//   - APIKeyValidator — API keys (`ranger apikey create`). The UserAuth
//     provider calls it with the serving pool, because checking a key reads
//     the database, and installs the result on that same authenticator.
package app

import (
	"context"
	"fmt"
	"time"

	"github.com/reliant-labs/forge/pkg/auth"
	"github.com/reliant-labs/forge/pkg/oauth2"

	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
)

// discoveryTimeout bounds the one OIDC discovery request SetupAuth makes at
// boot when the JWKS URL is derived from jwt_issuer rather than configured.
const discoveryTimeout = 10 * time.Second

// SetupAuth returns the authenticator this service checks every request's
// credential with. It routes a credential by its shape: an API key ("fk_…")
// to the key validator APIKeyValidator supplies once infra is open, anything
// else to the bearer-token validator built here.
//
// Default: validate JWTs using the typed config fields —
//
//	cfg.JwtSigningMethod  expected alg — HS256, RS256, ES256 (default RS256)
//	cfg.JwtIssuer         token issuer (iss) to enforce
//	cfg.JwtAudience       audience (aud) to enforce
//	cfg.JwtJwksUrl        the issuer's JWKS endpoint — the standard OIDC path
//	cfg.JwtSecret         HS* shared secret, or a PEM public key (sensitive)
//	cfg.JwtRolesClaim     where Claims.Roles comes from (default: auto-detect,
//	                      including Zitadel's project-roles map)
//	cfg.JwtJwksSnapshot*  optional last-known JWKS, so a restart during an
//	                      issuer outage still starts (see below)
//
// Point jwt_jwks_url at any OIDC issuer and this validator does real RS256
// validation against its published keys, refreshed in the background. Set
// jwt_secret INSTEAD for a static key (HS* shared secret or a pinned PEM);
// setting both is rejected at startup, because a validator has one key
// source. To accept several issuers at once — an IdP migration — build them
// explicitly with auth.Config.TokenValidators.
//
// Leave jwt_jwks_url EMPTY and set only jwt_issuer and this function
// discovers the JWKS endpoint from the issuer's
// /.well-known/openid-configuration, so a standards-compliant IdP needs one
// URL rather than two that have to agree.
//
// JWKS SNAPSHOT (optional). The default refuses to start when the issuer is
// unreachable at boot. For an issuer shared by many apps that turns one outage
// into a crash-loop of every app that restarts during it. Deliver a snapshot of
// the issuer's PUBLIC keys (jwt_jwks_snapshot_file, or jwt_jwks_snapshot from
// the secret store) and an unreachable issuer at boot starts the server on it
// instead — tokens are still fully verified, the issuer is retried in the
// background, and live keys take over on the first success. A snapshot older
// than jwt_jwks_snapshot_max_age (7 days) is ignored, and with no usable keys
// at all the server still refuses to start.
//
// With no signing material configured (no jwt_secret, no jwt_jwks_url or
// jwt_issuer) every bearer token is rejected and only API keys authenticate:
// the closed state, not an error. To mint an admin token locally, set
// jwt_signing_method to HS256 with a jwt_secret and sign a short-lived token
// with it.
//
// WHETHER this server authenticates is NOT decided here and cannot be
// decided by configuration: the UserAuth provider builds
// middleware.AuthDeps{AnonymousOK: false} and the per-RPC allow-list comes
// from the protos' `auth_required` declarations. This function only decides
// HOW a presented token is checked. There is no env var, and no value of
// any field read below, that makes this server serve a protected RPC to an
// anonymous caller.
func SetupAuth(cfg *config.Config) (*auth.Authenticator, error) {
	jwksURL := cfg.JwtJwksUrl
	snapshot := auth.JWKSSnapshot{
		File:   cfg.JwtJwksSnapshotFile,
		Inline: cfg.JwtJwksSnapshot,
		MaxAge: cfg.JwtJwksSnapshotMaxAge.AsDuration(),
	}

	// Convenience, not magic: with an issuer and no explicit JWKS URL,
	// ask the issuer where its keys are (OIDC Discovery / RFC 8414) so a
	// standards-compliant IdP needs ONE URL instead of two that must agree.
	//
	// jwt_jwks_url WINS when set, and that ordering is load-bearing rather
	// than a preference. Discovery §4.3 requires a document's `issuer` to
	// equal the URL it was fetched from, so it cannot describe an issuer
	// reachable at a DIFFERENT hostname than the one in the tokens — which
	// is the normal case for a containerized dev IdP (tokens say
	// localhost, the server-to-server hop says the service name). Those
	// deployments set both fields explicitly and never reach this branch.
	var discover func(ctx context.Context) (string, error)
	if jwksURL == "" && cfg.JwtIssuer != "" && cfg.JwtSecret == "" {
		discover = func(ctx context.Context) (string, error) {
			ctx, cancel := context.WithTimeout(ctx, discoveryTimeout)
			defer cancel()

			meta, err := oauth2.Discover(ctx, nil, cfg.JwtIssuer)
			if err != nil {
				return "", fmt.Errorf("discover OIDC issuer %q: %w", cfg.JwtIssuer, err)
			}
			// Discover guarantees the authorization and token endpoints, but
			// jwks_uri is optional in its validation — and an empty one here
			// would hand auth.NewValidator no key source at all, which builds
			// a validator that rejects every token. Name the gap instead.
			if meta.JWKSURI == "" {
				return "", fmt.Errorf("OIDC issuer %q publishes no jwks_uri in its discovery document: "+
					"set jwt_jwks_url explicitly, or jwt_secret for a static key", cfg.JwtIssuer)
			}
			return meta.JWKSURI, nil
		}
	}

	// REFUSE TO START when the issuer's keys cannot be learned and no usable
	// JWKS snapshot exists: a server that cannot learn its issuer's keys
	// cannot authenticate anyone, so booting anyway would mean 401ing every
	// request for a reason no log line explains. Do NOT soften this into a
	// warning — degrading to "accept nothing" silently converts a typo into a
	// total outage. A delivered, fresh snapshot is the one thing that lets
	// the server start without the issuer: it is real key material, not an
	// absence of it.
	validator, err := auth.NewValidator(auth.Config{
		Provider: "jwt",
		JWT: auth.JWTConfig{
			SigningMethod: cfg.JwtSigningMethod,
			Issuer:        cfg.JwtIssuer,
			Audience:      cfg.JwtAudience,
			JWKSURL:       jwksURL,
			JWKSDiscover:  discover,
			JWKSSnapshot:  snapshot,
			Secret:        cfg.JwtSecret,
			RolesClaim:    cfg.JwtRolesClaim,
			// A token with no exp is refused: every OIDC issuer stamps one,
			// and a correctly signed token without it would be valid forever.
			RequireExpiry: true,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("build JWT validator: %w", err)
	}
	return auth.NewAuthenticator(validator.Validate), nil
}

// APIKeyValidator returns the validator API keys are checked with — a
// credential that starts with apikey.KeyPrefix ("fk_"), presented as
// "X-API-Key: fk_…" or "Authorization: Bearer fk_…". The UserAuth provider
// (providers.go) installs it on the authenticator with the serving pool.
//
// Keys live in the api_keys table (internal/store); only a SHA-256 hash is
// stored. A valid key authenticates with Claims{Role, Roles: [role], OrgID:
// <job id the key is scoped to, "" for all jobs>} and an API-key Credential.
// Handlers must not read those fields directly: call
// store.PrincipalFromContext(ctx), which also admits a human admin signed in
// through the JWT issuer (roles containing "admin").
//
// No database (DATABASE_URL unset) leaves keys disabled.
func APIKeyValidator(db *DB) auth.KeyValidator {
	if db == nil || db.DB == nil {
		return nil
	}
	return store.KeyValidator(db.DB)
}
