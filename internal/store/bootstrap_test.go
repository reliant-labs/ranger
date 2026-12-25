package store_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/apikey"

	"github.com/reliant-labs/ranger/internal/store"
)

// newBootstrapKey is a key as `ranger apikey generate` makes one.
func newBootstrapKey(t *testing.T) string {
	t.Helper()
	key, err := apikey.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestRegisterBootstrapAdminKey(t *testing.T) {
	h := newHarness(t)
	bootstrapKey := newBootstrapKey(t)
	rows := func() (n int) {
		t.Helper()
		if err := h.db.QueryRowContext(h.ctx, `SELECT count(*) FROM api_keys`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	register := func() (string, store.BootstrapKeyState, error) {
		return store.RegisterBootstrapAdminKey(h.ctx, h.db, bootstrapKey)
	}

	// Every replica at once: one row, and none of them fails.
	const replicas = 8
	states := make(chan store.BootstrapKeyState, replicas)
	var wg sync.WaitGroup
	for range replicas {
		wg.Go(func() {
			_, state, err := register()
			if err != nil {
				t.Error(err)
			}
			states <- state
		})
	}
	wg.Wait()
	close(states)
	registered := 0
	for state := range states {
		if state == store.BootstrapKeyRegistered {
			registered++
		}
	}
	if registered != 1 || rows() != 1 {
		t.Fatalf("%d replicas registered it into %d rows, want 1 and 1", registered, rows())
	}

	p, err := h.st.ValidateAPIKey(h.ctx, bootstrapKey)
	if err != nil || p.Role != store.RoleAdmin || p.JobID != "" || p.Name != "bootstrap" {
		t.Fatalf("validate = %+v, %v; want an unscoped admin key named bootstrap", p, err)
	}
	page, err := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{})
	listed := page.Keys
	if err != nil || len(listed) != 1 || listed[0].CreatedBy != "bootstrap" {
		t.Fatalf("list = %+v, %v; want one key created by bootstrap", listed, err)
	}

	// Revoked stays revoked, restart after restart.
	if err := h.st.RevokeAPIKey(h.ctx, p.KeyPrefix, time.Time{}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		prefix, state, err := register()
		if err != nil || state != store.BootstrapKeyUnusable || prefix != p.KeyPrefix {
			t.Fatalf("after revoking: %q, %q, %v; want unusable", prefix, state, err)
		}
	}
	if _, err := h.st.ValidateAPIKey(h.ctx, bootstrapKey); err == nil {
		t.Fatal("a revoked bootstrap key authenticates again")
	}

	// An expired one is not renewed either.
	h.exec(t, `UPDATE api_keys SET revoked_at = NULL, expires_at = now() - interval '1 second'`)
	if _, state, err := register(); err != nil || state != store.BootstrapKeyUnusable {
		t.Fatalf("expired: %q, %v; want unusable", state, err)
	}
}

// A stored row under the key's prefix is never changed: not another role's, not
// another key's.
func TestRegisterBootstrapAdminKeyNeverChangesARow(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	bootstrapKey := newBootstrapKey(t)
	prefix, err := apikey.LookupPrefix(bootstrapKey)
	if err != nil {
		t.Fatal(err)
	}
	row := func() (out string) {
		t.Helper()
		if err := h.db.QueryRowContext(h.ctx, `SELECT to_jsonb(k)::text FROM api_keys k WHERE prefix = $1`, prefix).Scan(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	for name, tc := range map[string]struct {
		hash, role string
		job        any
		want       string
	}{
		"the same key, scoped to a job":    {apikey.Hash(bootstrapKey), "dataplane", job, "stored as a dataplane key"},
		"the same key, unscoped non-admin": {apikey.Hash(bootstrapKey), "proxy", nil, "stored as a proxy key"},
		"another key, same prefix":         {apikey.Hash("fk_something else"), "admin", nil, "a different API key"},
	} {
		t.Run(name, func(t *testing.T) {
			h.exec(t, `DELETE FROM api_keys`)
			h.exec(t, `INSERT INTO api_keys (prefix, key_hash, name, role, job_id) VALUES ($1, $2, 'theirs', $3, $4)`, prefix, tc.hash, tc.role, tc.job)
			before := row()
			_, _, err := store.RegisterBootstrapAdminKey(h.ctx, h.db, bootstrapKey)
			if err == nil || !store.IsBootstrapKeyError(err) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to say %q", err, tc.want)
			}
			if after := row(); after != before {
				t.Errorf("the row changed:\n%s\n%s", before, after)
			}
			noKeyMaterial(t, err.Error(), bootstrapKey)
		})
	}
}

func TestCheckBootstrapAdminKey(t *testing.T) {
	for range 1000 {
		key, err := apikey.Generate()
		if err != nil {
			t.Fatal(err)
		}
		if err := store.CheckBootstrapAdminKey(key); err != nil {
			t.Fatalf("a generated key is refused: %v", err)
		}
	}
	valid := newBootstrapKey(t)
	for name, key := range map[string]string{
		"empty":               "",
		"not a key":           "correct-horse-battery-staple",
		"another secret":      "postgres://ranger:s3cretpassw0rd@db:5432/ranger",
		"short":               valid[:len(valid)-1],
		"long":                valid + "x",
		"trailing newline":    valid + "\n",
		"punctuation":         valid[:len(valid)-1] + "-",
		"other prefix":        "sk_" + strings.TrimPrefix(valid, "fk_"),
		"one character":       "fk_" + strings.Repeat("a", 32),
		"two characters":      "fk_" + strings.Repeat("ab", 16),
		"a repeated word":     "fk_" + strings.Repeat("changeme", 4),
		"the digits over":     "fk_01234567890123456789012345678901",
		"the alphabet":        "fk_abcdefghijklmnopqrstuvwxyzabcdef",
		"the base62 alphabet": "fk_0123456789ABCDEFGHIJKLMNOPQRSTUV",
	} {
		t.Run(name, func(t *testing.T) {
			err := store.CheckBootstrapAdminKey(key)
			if err == nil || !store.IsBootstrapKeyError(err) {
				t.Fatalf("CheckBootstrapAdminKey = %v, want a refusal", err)
			}
			if !strings.Contains(err.Error(), "ranger apikey generate") {
				t.Errorf("%v does not say how to make a key", err)
			}
			noKeyMaterial(t, err.Error(), key)
		})
	}
}

// noKeyMaterial fails if text holds any part of key beyond its lookup prefix:
// no 4-character run of what follows the prefix, or of a value that is no key.
func noKeyMaterial(t *testing.T, text, key string) {
	t.Helper()
	secret := key
	if strings.HasPrefix(key, apikey.KeyPrefix) && len(key) > len(apikey.KeyPrefix)+apikey.LookupPrefixLen {
		secret = key[len(apikey.KeyPrefix)+apikey.LookupPrefixLen:]
	}
	for i := 0; i+4 <= len(secret); i++ {
		part := secret[i : i+4]
		// The advice itself and the alphabet's own words are not the key.
		if strings.Contains("make one with `ranger apikey generate`; letters and digits", part) {
			continue
		}
		if strings.Contains(text, part) {
			t.Errorf("the message carries part of the key (%q): %s", part, text)
			return
		}
	}
}
