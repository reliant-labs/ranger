package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/reliant-labs/forge/pkg/apikey"
)

// maxPrefixAttempts bounds retries when a freshly generated key's 8-character
// lookup prefix collides with a stored one (probability ~ n/62^8).
const maxPrefixAttempts = 5

// CreateAPIKey mints a key. The plaintext is returned once and never stored:
// only its SHA-256 hash and an indexed lookup prefix are. A dataplane,
// routing or proxy key may be scoped to one job by JobID (an unknown job is
// ErrNotFound); admin keys are never scoped. A scoped key outlives its job:
// deleting the job leaves the key authorizing nothing until it is revoked.
func (s *service) CreateAPIKey(ctx context.Context, in CreateAPIKeyInput) (CreatedAPIKey, error) {
	if !in.Role.valid() {
		return CreatedAPIKey{}, invalidf("role %q must be one of %v", in.Role, Roles)
	}
	if in.Role == RoleAdmin && in.JobID != "" {
		return CreatedAPIKey{}, invalidf("an admin key cannot be scoped to a job")
	}
	if !in.ExpiresAt.IsZero() && !in.ExpiresAt.After(time.Now()) {
		return CreatedAPIKey{}, invalidf("expiry %s is in the past", in.ExpiresAt.Format(time.RFC3339))
	}
	var jobID, expires any
	if in.JobID != "" {
		jobID = in.JobID
	}
	if !in.ExpiresAt.IsZero() {
		expires = in.ExpiresAt
	}

	for range maxPrefixAttempts {
		key, err := apikey.Generate()
		if err != nil {
			return CreatedAPIKey{}, fmt.Errorf("store: create API key: %w", err)
		}
		prefix, err := apikey.LookupPrefix(key)
		if err != nil {
			return CreatedAPIKey{}, fmt.Errorf("store: create API key: %w", err)
		}
		// No foreign key guards job_id (a key outlives its job), so the
		// INSERT itself requires the job to exist: no row means no job.
		row := s.deps.DB.QueryRow(ctx, `WITH k AS (
				INSERT INTO api_keys (prefix, key_hash, name, role, job_id, expires_at)
				SELECT $1, $2, $3, $4, $5::text, $6::timestamptz
				WHERE $5::text IS NULL OR EXISTS (SELECT 1 FROM jobs WHERE id = $5::text)
				RETURNING *)
			SELECT `+apiKeyColumns+` FROM k LEFT JOIN jobs j ON j.id = k.job_id`,
			prefix, apikey.Hash(key), in.Name, persistedRole(in.Role), jobID, expires)
		created, err := scanAPIKey(row)
		switch {
		case err == nil:
			return CreatedAPIKey{Key: key, APIKey: created}, nil
		case pgCode(err) == pgUniqueViolation:
			continue
		case errors.Is(err, sql.ErrNoRows):
			return CreatedAPIKey{}, fmt.Errorf("%w: job %s", ErrNotFound, in.JobID)
		default:
			return CreatedAPIKey{}, fmt.Errorf("store: create API key: %w", err)
		}
	}
	return CreatedAPIKey{}, fmt.Errorf("store: create API key: no free lookup prefix after %d attempts", maxPrefixAttempts)
}

// ValidateAPIKey checks a presented key and returns who it is. Every way a
// key can fail to authenticate — malformed, unknown, revoked, expired, wrong
// secret — is ErrInvalidAPIKey; any other error is a storage failure.
func (s *service) ValidateAPIKey(ctx context.Context, key string) (Principal, error) {
	return validateAPIKey(ctx, s.deps.DB.QueryRow, key)
}

// RevokeAPIKey revokes the key with the given lookup prefix, effective
// immediately. Revoking a revoked key is a no-op; an unknown prefix is
// ErrNotFound.
func (s *service) RevokeAPIKey(ctx context.Context, prefix string) error {
	res, err := s.deps.DB.Exec(ctx, `UPDATE api_keys SET revoked_at = COALESCE(revoked_at, now()) WHERE prefix = $1`, prefix)
	if err != nil {
		return fmt.Errorf("store: revoke API key: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("store: revoke API key: %w", err)
	} else if n == 0 {
		return fmt.Errorf("%w: API key %q", ErrNotFound, prefix)
	}
	return nil
}

// TouchAPIKey records that the key with the given prefix was just used. It
// writes at most once a minute per key (a key used within the last minute is
// left alone), so calling it on every request costs one cheap UPDATE that
// usually changes nothing; callers should still throttle (KeyValidator does).
func (s *service) TouchAPIKey(ctx context.Context, prefix string) error {
	return touchAPIKey(ctx, func(ctx context.Context, q string, args ...any) error {
		_, err := s.deps.DB.Exec(ctx, q, args...)
		return err
	}, prefix)
}

func touchAPIKey(ctx context.Context, exec func(ctx context.Context, q string, args ...any) error, prefix string) error {
	if err := exec(ctx, `UPDATE api_keys SET last_used_at = now()
		WHERE prefix = $1 AND (last_used_at IS NULL OR last_used_at < now() - interval '1 minute')`, prefix); err != nil {
		return fmt.Errorf("store: touch API key: %w", err)
	}
	return nil
}

// ListAPIKeys returns every key, live or not, oldest first. Secrets are never
// readable.
func (s *service) ListAPIKeys(ctx context.Context) ([]APIKey, error) {
	rows, err := s.deps.DB.Query(ctx, `SELECT `+apiKeyColumns+` FROM api_keys k
		LEFT JOIN jobs j ON j.id = k.job_id ORDER BY k.created_at, k.prefix`)
	if err != nil {
		return nil, fmt.Errorf("store: list API keys: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []APIKey
	for rows.Next() {
		k, err := scanAPIKey(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: list API keys: %w", err)
	}
	return out, nil
}

const apiKeyColumns = `k.prefix, k.name, k.role, COALESCE(k.job_id, ''), COALESCE(j.namespace, ''), COALESCE(j.name, ''),
	k.created_at, k.expires_at, k.revoked_at, k.last_used_at`

func scanAPIKey(r rowScanner) (APIKey, error) {
	var (
		k                  APIKey
		role               string
		expires, revokedAt sql.NullTime
		lastUsed           sql.NullTime
	)
	if err := r.Scan(&k.Prefix, &k.Name, &role, &k.JobID, &k.JobNamespace, &k.JobName, &k.CreatedAt, &expires, &revokedAt, &lastUsed); err != nil {
		return APIKey{}, err
	}
	k.Role = publicRole(role)
	if k.JobName != "" {
		k.JobNamespace = NormalizeNamespace(k.JobNamespace)
	}
	k.ExpiresAt, k.RevokedAt, k.LastUsedAt = expires.Time, revokedAt.Time, lastUsed.Time
	return k, nil
}

// validateAPIKey is ValidateAPIKey over any row-returning query function, so
// the auth path can run it on the bare serving pool.
func validateAPIKey(ctx context.Context, queryRow func(ctx context.Context, query string, args ...any) *sql.Row, key string) (Principal, error) {
	prefix, err := apikey.LookupPrefix(key)
	if err != nil {
		return Principal{}, ErrInvalidAPIKey
	}
	var (
		hash, name, role, jobID string
	)
	err = queryRow(ctx, `SELECT key_hash, name, role, COALESCE(job_id, '') FROM api_keys
		WHERE prefix = $1 AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > now())`, prefix).
		Scan(&hash, &name, &role, &jobID)
	if errors.Is(err, sql.ErrNoRows) {
		return Principal{}, ErrInvalidAPIKey
	}
	if err != nil {
		return Principal{}, fmt.Errorf("store: validate API key: %w", err)
	}
	if !apikey.Verify(key, hash) {
		return Principal{}, ErrInvalidAPIKey
	}
	return Principal{Name: name, Role: publicRole(role), JobID: jobID, KeyPrefix: prefix}, nil
}

// Keep the existing database CHECK constraint and keys unchanged. Only the
// public name of the read-only role changed.
const routingRoleInDB = "clerk"

func persistedRole(role Role) string {
	if role == RoleRouter {
		return routingRoleInDB
	}
	return string(role)
}

func publicRole(role string) Role {
	if role == routingRoleInDB {
		return RoleRouter
	}
	return Role(role)
}
