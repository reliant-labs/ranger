package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/reliant-labs/forge/pkg/apikey"
)

// The bootstrap admin key is one an operator makes before the server exists
// (`ranger apikey generate`) and hands to it in the environment, so a first
// install needs no access to the database. The server only ever inserts it.
//
// No error here carries any of a key beyond its lookup prefix, and a value
// that is not a key is not quoted at all: it may be some other secret.

// errBootstrapKey is a bootstrap admin key the server will not run with:
// malformed, weak, or clashing with a stored key. Retrying cannot help.
var errBootstrapKey = errors.New("store: bootstrap admin key")

// IsBootstrapKeyError reports whether err is about the key itself rather than
// the database.
func IsBootstrapKeyError(err error) bool { return errors.Is(err, errBootstrapKey) }

// BootstrapKeyState is what RegisterBootstrapAdminKey found.
type BootstrapKeyState string

const (
	// BootstrapKeyRegistered: the key was not stored and now is.
	BootstrapKeyRegistered BootstrapKeyState = "registered"
	// BootstrapKeyPresent: it was already stored and works.
	BootstrapKeyPresent BootstrapKeyState = "present"
	// BootstrapKeyUnusable: it is stored but revoked or expired, and stays so.
	BootstrapKeyUnusable BootstrapKeyState = "unusable"
)

const (
	bootstrapKeyName = "bootstrap"
	keyBodyLen       = 32
	// A random 32-character base62 key has about 25 distinct characters.
	minDistinctKeyChars = 10
)

// CheckBootstrapAdminKey rejects a value that is not a key as `ranger apikey
// generate` makes them, and the hand-typed values that are shaped like one.
func CheckBootstrapAdminKey(key string) error {
	invalid := func(why string) error {
		return fmt.Errorf("%w %s; make one with `ranger apikey generate`", errBootstrapKey, why)
	}
	if strings.TrimSpace(key) != key {
		return invalid("has leading or trailing whitespace (a trailing newline?)")
	}
	body, ok := strings.CutPrefix(key, apikey.KeyPrefix)
	if !ok || len(body) != keyBodyLen || strings.ContainsFunc(body, notBase62) {
		return invalid(fmt.Sprintf("is not %s followed by %d letters and digits (%d characters given)", apikey.KeyPrefix, keyBodyLen, len(key)))
	}
	distinct := map[byte]bool{}
	steps := 0
	for i := range len(body) {
		distinct[body[i]] = true
		if i > 0 && body[i] == body[i-1]+1 {
			steps++
		}
	}
	// Mostly consecutive characters is someone typing the alphabet.
	if len(distinct) < minDistinctKeyChars || steps > keyBodyLen/2 {
		return invalid("is a repeated or sequential pattern, which can be guessed")
	}
	return nil
}

func notBase62(r rune) bool {
	return (r < '0' || r > '9') && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z')
}

// RegisterBootstrapAdminKey stores key as an unscoped admin key unless its
// lookup prefix is already taken. It never changes a row: a revoked key stays
// revoked, and a key stored with another role keeps it. It returns the prefix
// with the state. Safe to run from every replica at once.
func RegisterBootstrapAdminKey(ctx context.Context, db *sql.DB, key string) (prefix string, state BootstrapKeyState, err error) {
	if err := CheckBootstrapAdminKey(key); err != nil {
		return "", "", err
	}
	prefix, err = apikey.LookupPrefix(key)
	if err != nil {
		return "", "", fmt.Errorf("%w: %w", errBootstrapKey, err)
	}
	res, err := db.ExecContext(ctx, `INSERT INTO api_keys (prefix, key_hash, name, role, created_by)
		VALUES ($1, $2, $3, $4, $3) ON CONFLICT (prefix) DO NOTHING`,
		prefix, apikey.Hash(key), bootstrapKeyName, persistedRole(RoleAdmin))
	if err != nil {
		return prefix, "", fmt.Errorf("store: register bootstrap admin key: %w", err)
	}
	inserted, err := res.RowsAffected()
	if err != nil {
		return prefix, "", fmt.Errorf("store: register bootstrap admin key: %w", err)
	}
	if inserted == 1 {
		return prefix, BootstrapKeyRegistered, nil
	}
	var (
		hash, role       string
		scoped, unusable bool
	)
	if err := db.QueryRowContext(ctx, `SELECT key_hash, role, job_id IS NOT NULL,
			revoked_at IS NOT NULL OR COALESCE(expires_at <= now(), false)
		FROM api_keys WHERE prefix = $1`, prefix).Scan(&hash, &role, &scoped, &unusable); err != nil {
		return prefix, "", fmt.Errorf("store: register bootstrap admin key: %w", err)
	}
	switch {
	case !apikey.Verify(key, hash):
		return prefix, "", fmt.Errorf("%w: a different API key with the lookup prefix %s is stored; make another with `ranger apikey generate`", errBootstrapKey, prefix)
	case publicRole(role) != RoleAdmin || scoped:
		return prefix, "", fmt.Errorf("%w %s is stored as a %s key, not an unscoped admin key, and is not changed; make another with `ranger apikey generate`", errBootstrapKey, prefix, publicRole(role))
	case unusable:
		return prefix, BootstrapKeyUnusable, nil
	}
	return prefix, BootstrapKeyPresent, nil
}
