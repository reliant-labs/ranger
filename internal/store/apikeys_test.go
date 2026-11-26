package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/auth"
	"github.com/reliant-labs/forge/pkg/authn"

	"github.com/reliant-labs/ranger/internal/store"
)

func TestAPIKeyCreateValidateRevoke(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")

	admin, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "boot", Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	scoped, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "rangelet", Role: store.RoleDataplane, JobID: job})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(admin.Key, "fk_") || admin.APIKey.Prefix != admin.Key[3:11] || admin.APIKey.Role != store.RoleAdmin {
		t.Errorf("created = %+v", admin)
	}

	var stored string
	if err := h.db.QueryRowContext(h.ctx, `SELECT key_hash FROM api_keys WHERE prefix = $1`, admin.APIKey.Prefix).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored == admin.Key || strings.Contains(stored, admin.Key[3:]) {
		t.Error("plaintext key stored")
	}

	p, err := h.st.ValidateAPIKey(h.ctx, admin.Key)
	if err != nil || p.Role != store.RoleAdmin || p.Name != "boot" || p.JobID != "" || p.KeyPrefix != admin.APIKey.Prefix {
		t.Errorf("admin principal = %+v, %v", p, err)
	}
	p, err = h.st.ValidateAPIKey(h.ctx, scoped.Key)
	if err != nil || p.Role != store.RoleDataplane || p.JobID != job {
		t.Errorf("scoped principal = %+v, %v", p, err)
	}
	if !p.CanAccessJob(job) || p.CanAccessJob("other") {
		t.Errorf("CanAccessJob wrong for %+v", p)
	}
	adminP, _ := h.st.ValidateAPIKey(h.ctx, admin.Key)
	if !adminP.CanAccessJob("anything") {
		t.Error("admin must access every job")
	}

	// Wrong secret with a real prefix, unknown prefix, and malformed keys.
	wrong := admin.Key[:11] + strings.Repeat("x", len(admin.Key)-11)
	for name, key := range map[string]string{
		"wrong secret": wrong, "unknown": "fk_" + strings.Repeat("Z", 32), "too short": "fk_abc",
		"no prefix": strings.TrimPrefix(admin.Key, "fk_"), "empty": "",
	} {
		if _, err := h.st.ValidateAPIKey(h.ctx, key); !errors.Is(err, store.ErrInvalidAPIKey) {
			t.Errorf("%s: err = %v, want ErrInvalidAPIKey", name, err)
		}
	}

	if err := h.st.RevokeAPIKey(h.ctx, admin.APIKey.Prefix); err != nil {
		t.Fatal(err)
	}
	if err := h.st.RevokeAPIKey(h.ctx, admin.APIKey.Prefix); err != nil {
		t.Errorf("re-revoke: %v", err)
	}
	if _, err := h.st.ValidateAPIKey(h.ctx, admin.Key); !errors.Is(err, store.ErrInvalidAPIKey) {
		t.Errorf("revoked key validated: %v", err)
	}
	if err := h.st.RevokeAPIKey(h.ctx, "nosuchpx"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("revoke unknown = %v, want ErrNotFound", err)
	}
	if _, err := h.st.ValidateAPIKey(h.ctx, scoped.Key); err != nil {
		t.Errorf("revoking one key broke another: %v", err)
	}

	keys, err := h.st.ListAPIKeys(h.ctx)
	if err != nil || len(keys) != 2 {
		t.Fatalf("ListAPIKeys = %v, %v", keys, err)
	}
	for _, k := range keys {
		switch k.Prefix {
		case admin.APIKey.Prefix:
			if k.RevokedAt.IsZero() || k.JobID != "" {
				t.Errorf("admin listing = %+v", k)
			}
		case scoped.APIKey.Prefix:
			if !k.RevokedAt.IsZero() || k.JobID != job || k.JobName != "kv" || k.JobNamespace != "default" {
				t.Errorf("scoped listing = %+v", k)
			}
		}
	}
}

func TestAPIKeyExpiry(t *testing.T) {
	h := newHarness(t)
	k, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "short", Role: store.RoleAdmin, ExpiresAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.st.ValidateAPIKey(h.ctx, k.Key); err != nil {
		t.Fatalf("unexpired key rejected: %v", err)
	}
	h.exec(t, `UPDATE api_keys SET expires_at = now() - interval '1 second' WHERE prefix = $1`, k.APIKey.Prefix)
	if _, err := h.st.ValidateAPIKey(h.ctx, k.Key); !errors.Is(err, store.ErrInvalidAPIKey) {
		t.Errorf("expired key validated: %v", err)
	}
	if _, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "x", Role: store.RoleAdmin, ExpiresAt: time.Now().Add(-time.Minute)}); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("past expiry = %v, want ErrInvalid", err)
	}
}

func TestAPIKeyCreateValidation(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	for name, tt := range map[string]struct {
		in  store.CreateAPIKeyInput
		err error
	}{
		"bad role":          {store.CreateAPIKeyInput{Name: "x", Role: "root"}, store.ErrInvalid},
		"empty role":        {store.CreateAPIKeyInput{Name: "x"}, store.ErrInvalid},
		"scoped admin":      {store.CreateAPIKeyInput{Name: "x", Role: store.RoleAdmin, JobID: job}, store.ErrInvalid},
		"unknown job scope": {store.CreateAPIKeyInput{Name: "x", Role: store.RoleDataplane, JobID: "nope"}, store.ErrNotFound},
	} {
		if _, err := h.st.CreateAPIKey(h.ctx, tt.in); !errors.Is(err, tt.err) {
			t.Errorf("%s: err = %v, want %v", name, err, tt.err)
		}
	}
}

func TestKeyValidatorClaims(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	scoped, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "s", Role: store.RoleDataplane, JobID: job})
	if err != nil {
		t.Fatal(err)
	}
	admin, _ := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "a", Role: store.RoleAdmin})

	// Through the real Authenticator, which stamps the API-key credential.
	authenticator := auth.NewAuthenticator(nil)
	authenticator.UseKeyValidator(store.KeyValidator(h.db))

	claims, err := authenticator.Authenticate(h.ctx, scoped.Key)
	if err != nil || !claims.IsAPIKey() {
		t.Fatalf("Authenticate = %+v, %v", claims, err)
	}
	ctx := authn.ContextWithClaims(context.Background(), claims)
	p, err := store.PrincipalFromContext(ctx)
	if err != nil || p.Role != store.RoleDataplane || p.JobID != job || p.KeyPrefix != scoped.APIKey.Prefix || !p.CanAccessJob(job) || p.CanAccessJob("x") {
		t.Errorf("principal = %+v, %v", p, err)
	}

	claims, _ = authenticator.Authenticate(h.ctx, admin.Key)
	if p, err := store.PrincipalFromContext(authn.ContextWithClaims(context.Background(), claims)); err != nil || p.Role != store.RoleAdmin {
		t.Errorf("admin principal = %+v, %v", p, err)
	}

	if _, err := authenticator.Authenticate(h.ctx, "fk_"+strings.Repeat("q", 32)); err == nil {
		t.Error("unknown key authenticated")
	}
}

func TestPrincipalFromClaims(t *testing.T) {
	tests := []struct {
		name   string
		claims *auth.Claims
		want   store.Role
		ok     bool
	}{
		{"nil", nil, "", false},
		{"token with admin role", &auth.Claims{UserID: "u", Roles: []string{"viewer", "admin"}}, store.RoleAdmin, true},
		{"token with admin Role", &auth.Claims{UserID: "u", Role: "admin"}, store.RoleAdmin, true},
		{"token without role", &auth.Claims{UserID: "u"}, "", false},
		// A token cannot claim to be a dataplane principal or scope itself to a job.
		{"token claiming dataplane", &auth.Claims{UserID: "u", Role: "dataplane", Roles: []string{"dataplane"}, OrgID: "job"}, "", false},
		{"key claims without key credential", &auth.Claims{Role: "admin", Credential: auth.TokenCredential()}, store.RoleAdmin, true},
		{"key credential, bad role", &auth.Claims{Role: "root", Credential: auth.APIKeyCredential("abcd1234")}, "", false},
		{"key credential", &auth.Claims{Role: "dataplane", OrgID: "j1", Credential: auth.APIKeyCredential("abcd1234")}, store.RoleDataplane, true},
	}
	for _, tt := range tests {
		p, ok := store.PrincipalFromClaims(tt.claims)
		if ok != tt.ok || p.Role != tt.want {
			t.Errorf("%s: got %+v, %v; want %q, %v", tt.name, p, ok, tt.want, tt.ok)
		}
	}
	p, _ := store.PrincipalFromClaims(tests[len(tests)-1].claims)
	if p.JobID != "j1" || p.KeyPrefix != "abcd1234" {
		t.Errorf("key principal = %+v", p)
	}
	if _, err := store.PrincipalFromContext(context.Background()); !errors.Is(err, errUnauth) {
		t.Errorf("no claims = %v, want Unauthenticated", err)
	}
}
