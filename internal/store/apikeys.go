package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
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
				INSERT INTO api_keys (prefix, key_hash, name, role, job_id, expires_at, created_by)
				SELECT $1, $2, $3, $4, $5::text, $6::timestamptz, $7
				WHERE $5::text IS NULL OR EXISTS (SELECT 1 FROM jobs WHERE id = $5::text)
				RETURNING *)
			SELECT `+apiKeyColumns+` FROM k LEFT JOIN jobs j ON j.id = k.job_id`,
			prefix, apikey.Hash(key), in.Name, persistedRole(in.Role), jobID, expires, in.CreatedBy)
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

// RevokeAPIKey revokes the key with the given lookup prefix. With a zero at
// it is revoked now, effective immediately; revoking a revoked key is a
// no-op. With a non-zero at it is not revoked but made to expire at the
// earlier of its own expiry and at (a key never lives longer for it), so a
// replaced credential dies in the database whatever becomes of the process
// that scheduled it; an at that is not in the future is ErrInvalid. An
// unknown prefix is ErrNotFound.
func (s *service) RevokeAPIKey(ctx context.Context, prefix string, at time.Time) error {
	var (
		res sql.Result
		err error
	)
	if at.IsZero() {
		res, err = s.deps.DB.Exec(ctx, `UPDATE api_keys SET revoked_at = COALESCE(revoked_at, now()) WHERE prefix = $1`, prefix)
	} else {
		// The comparison with now() is the database's, like every other.
		res, err = s.deps.DB.Exec(ctx, `UPDATE api_keys SET expires_at = LEAST(COALESCE(expires_at, $2::timestamptz), $2::timestamptz)
			WHERE prefix = $1 AND $2::timestamptz > now()`, prefix, at)
	}
	if err != nil {
		return fmt.Errorf("store: revoke API key: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store: revoke API key: %w", err)
	}
	if n > 0 {
		return nil
	}
	var exists bool
	if err := s.deps.DB.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM api_keys WHERE prefix = $1)`, prefix).Scan(&exists); err != nil {
		return fmt.Errorf("store: revoke API key: %w", err)
	}
	if !exists {
		return fmt.Errorf("%w: API key %q", ErrNotFound, prefix)
	}
	return invalidf("revocation time %s is not in the future", at.Format(time.RFC3339))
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

// ListAPIKeys returns one page of the keys matching f, oldest first (by
// created_at, then prefix). Secrets are never readable. The zero filter lists
// the first page of the keys that have not been revoked;
// ListAPIKeysFilter.IncludeRevoked lists them all. There is no cap on the
// total: a caller walks the pages with APIKeyPage.NextPageToken.
//
// Paging is by keyset, on the last key returned: "the keys after this one",
// not "skip N". A caller that revokes each page's keys before fetching the
// next (the operator's finalizer) therefore skips none, where an offset would
// jump over as many keys as it had just removed. A key created while a walk
// is in progress is returned when it sorts after the walk's position.
func (s *service) ListAPIKeys(ctx context.Context, f ListAPIKeysFilter) (APIKeyPage, error) {
	size := f.PageSize
	switch {
	case size <= 0:
		size = DefaultAPIKeyPageSize
	case size > MaxAPIKeyPageSize:
		size = MaxAPIKeyPageSize
	}
	// The prefix is bound as a parameter (never concatenated) and its LIKE
	// metacharacters escaped (backslash is LIKE's default escape), so it
	// matches literally. `name LIKE $n || '%'` over the text_pattern_ops index
	// on name is a range scan on the prefix; the clause is left out entirely
	// for an empty prefix so the planner never sees a catch-all `$n = ''`.
	q := `SELECT ` + apiKeyColumns + ` FROM api_keys k LEFT JOIN jobs j ON j.id = k.job_id WHERE true`
	args := []any{}
	if f.NamePrefix != "" {
		args = append(args, escapeLikePrefix(f.NamePrefix))
		q += fmt.Sprintf(` AND k.name LIKE $%d || '%%'`, len(args))
	}
	if !f.IncludeRevoked {
		q += ` AND k.revoked_at IS NULL`
	}
	if f.PageToken != "" {
		after, prefix, err := decodeAPIKeyPageToken(f.PageToken)
		if err != nil {
			return APIKeyPage{}, err
		}
		args = append(args, after, prefix)
		q += fmt.Sprintf(` AND (k.created_at, k.prefix) > ($%d::timestamptz, $%d)`, len(args)-1, len(args))
	}
	// One more than the page, to know whether there is a next one without
	// ever handing out a token for an empty page.
	args = append(args, size+1)
	q += fmt.Sprintf(` ORDER BY k.created_at, k.prefix LIMIT $%d`, len(args))
	rows, err := s.deps.DB.Query(ctx, q, args...)
	if err != nil {
		return APIKeyPage{}, fmt.Errorf("store: list API keys: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []APIKey
	for rows.Next() {
		k, err := scanAPIKey(rows)
		if err != nil {
			return APIKeyPage{}, err
		}
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		return APIKeyPage{}, fmt.Errorf("store: list API keys: %w", err)
	}
	page := APIKeyPage{Keys: out}
	if len(out) > size {
		page.Keys = out[:size]
		last := page.Keys[size-1]
		page.NextPageToken = encodeAPIKeyPageToken(last.CreatedAt, last.Prefix)
	}
	return page, nil
}

// An API key page token is the position after the last key returned,
// base64url("<created_at in unix microseconds>|<prefix>"). It is opaque to
// callers and carries nothing secret; a forged one only picks a different
// position in a list the caller may read whole.
func encodeAPIKeyPageToken(createdAt time.Time, prefix string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(createdAt.UnixMicro(), 10) + "|" + prefix))
}

func decodeAPIKeyPageToken(tok string) (time.Time, string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil {
		return time.Time{}, "", invalidf("page_token is not a token from a previous page")
	}
	us, prefix, ok := strings.Cut(string(raw), "|")
	n, perr := strconv.ParseInt(us, 10, 64)
	if !ok || perr != nil || prefix == "" || len(prefix) > 64 {
		return time.Time{}, "", invalidf("page_token is not a token from a previous page")
	}
	return time.UnixMicro(n).UTC(), prefix, nil
}

// escapeLikePrefix escapes the LIKE metacharacters so a caller-chosen prefix
// matches literally (backslash is LIKE's default escape character).
func escapeLikePrefix(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

const apiKeyColumns = `k.prefix, k.name, k.role, COALESCE(k.job_id, ''), COALESCE(j.namespace, ''), COALESCE(j.name, ''),
	k.created_at, k.expires_at, k.revoked_at, k.last_used_at, k.created_by`

func scanAPIKey(r rowScanner) (APIKey, error) {
	var (
		k                  APIKey
		role               string
		expires, revokedAt sql.NullTime
		lastUsed           sql.NullTime
	)
	if err := r.Scan(&k.Prefix, &k.Name, &role, &k.JobID, &k.JobNamespace, &k.JobName, &k.CreatedAt, &expires, &revokedAt, &lastUsed, &k.CreatedBy); err != nil {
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
