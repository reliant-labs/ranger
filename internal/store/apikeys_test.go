package store_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/auth"
	"github.com/reliant-labs/forge/pkg/authn"
	"github.com/reliant-labs/forge/pkg/testkit"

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

	keys, err := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{IncludeRevoked: true})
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
	if err != nil || p.Name != "s" || p.Role != store.RoleDataplane || p.JobID != job || p.KeyPrefix != scoped.APIKey.Prefix || !p.CanAccessJob(job) || p.CanAccessJob("x") {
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

func TestPrincipalCreatedBy(t *testing.T) {
	tests := []struct {
		name string
		p    store.Principal
		want string
	}{
		{"api key", store.Principal{Name: "operator", Role: store.RoleAdmin, KeyPrefix: "abcd1234"}, "apikey:operator/abcd1234"},
		{"token", store.Principal{Name: "alice@example.com", Role: store.RoleAdmin}, "jwt:alice@example.com"},
	}
	for _, tt := range tests {
		if got := tt.p.CreatedBy(); got != tt.want {
			t.Errorf("%s: CreatedBy = %q, want %q", tt.name, got, tt.want)
		}
	}
}

func TestAPIKeyCreatedByRoundTrips(t *testing.T) {
	h := newHarness(t)
	withBy, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "a", Role: store.RoleProxy, CreatedBy: "apikey:operator/abcd1234"})
	if err != nil {
		t.Fatal(err)
	}
	if withBy.APIKey.CreatedBy != "apikey:operator/abcd1234" {
		t.Errorf("created key CreatedBy = %q", withBy.APIKey.CreatedBy)
	}
	// A key minted before created_by existed (the column's default) is empty.
	h.exec(t, `INSERT INTO api_keys (prefix, key_hash, name, role) VALUES ('legacy01', 'x', 'legacy', 'admin')`)
	keys, err := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{})
	if err != nil || len(keys) != 2 {
		t.Fatalf("ListAPIKeys = %v, %v", keys, err)
	}
	got := map[string]string{}
	for _, k := range keys {
		got[k.Name] = k.CreatedBy
	}
	if got["a"] != "apikey:operator/abcd1234" || got["legacy"] != "" {
		t.Errorf("created_by listing = %v", got)
	}
}

func TestListAPIKeysFilter(t *testing.T) {
	h := newHarness(t)
	mint := func(name string) store.CreatedAPIKey {
		t.Helper()
		k, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: name, Role: store.RoleRouter})
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	a1, a2, b := mint("rangerjob/aaa/proxy"), mint("rangerjob/aaa/routing"), mint("rangerjob/bbb/proxy")
	// Names containing LIKE metacharacters and a lookalike for each.
	pct, usc, bs := mint("100%"), mint("a_b"), mint(`back\slash`)
	mint("100x")
	mint("axb")
	mint("backXslash")
	if err := h.st.RevokeAPIKey(h.ctx, a2.APIKey.Prefix); err != nil {
		t.Fatal(err)
	}

	names := func(f store.ListAPIKeysFilter) []string {
		t.Helper()
		keys, err := h.st.ListAPIKeys(h.ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		out := make([]string, len(keys))
		for i, k := range keys {
			out[i] = k.Name
		}
		return out
	}
	tests := []struct {
		name string
		f    store.ListAPIKeysFilter
		want []string
	}{
		{"prefix, revoked excluded", store.ListAPIKeysFilter{NamePrefix: "rangerjob/aaa/"}, []string{a1.APIKey.Name}},
		{"prefix, revoked included", store.ListAPIKeysFilter{NamePrefix: "rangerjob/aaa/", IncludeRevoked: true}, []string{a1.APIKey.Name, a2.APIKey.Name}},
		{"wider prefix", store.ListAPIKeysFilter{NamePrefix: "rangerjob/"}, []string{a1.APIKey.Name, b.APIKey.Name}},
		{"percent is literal", store.ListAPIKeysFilter{NamePrefix: "100%"}, []string{pct.APIKey.Name}},
		{"bare percent matches no name starting with one", store.ListAPIKeysFilter{NamePrefix: "%"}, nil},
		{"underscore is literal", store.ListAPIKeysFilter{NamePrefix: "a_"}, []string{usc.APIKey.Name}},
		{"bare underscore matches nothing", store.ListAPIKeysFilter{NamePrefix: "_"}, nil},
		{"backslash is literal", store.ListAPIKeysFilter{NamePrefix: `back\`}, []string{bs.APIKey.Name}},
		{"quote is data", store.ListAPIKeysFilter{NamePrefix: "x' OR '1'='1"}, nil},
		{"no match", store.ListAPIKeysFilter{NamePrefix: "nope"}, nil},
	}
	for _, tt := range tests {
		if got := names(tt.f); !slices.Equal(got, tt.want) {
			t.Errorf("%s: names = %v, want %v", tt.name, got, tt.want)
		}
	}
	if got := names(store.ListAPIKeysFilter{}); len(got) != 8 || slices.Contains(got, a2.APIKey.Name) {
		t.Errorf("zero filter = %v, want every unrevoked key (8)", got)
	}
	if got := names(store.ListAPIKeysFilter{IncludeRevoked: true}); len(got) != 9 {
		t.Errorf("IncludeRevoked = %v, want 9", got)
	}
}

func TestListAPIKeysBounded(t *testing.T) {
	testkit.Slow(t, "inserts store.MaxListedAPIKeys+1 rows")
	h := newHarness(t)
	h.exec(t, `INSERT INTO api_keys (prefix, key_hash, name, role)
		SELECT 'p' || lpad(g::text, 7, '0'), 'x', 'k' || g, 'clerk' FROM generate_series(1, $1::int) g`, store.MaxListedAPIKeys)
	keys, err := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{})
	if err != nil || len(keys) != store.MaxListedAPIKeys {
		t.Fatalf("at the bound: %d keys, %v", len(keys), err)
	}
	h.exec(t, `INSERT INTO api_keys (prefix, key_hash, name, role) VALUES ('overflow', 'x', 'one-too-many', 'clerk')`)
	if _, err := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{}); !errors.Is(err, store.ErrResourceExhausted) {
		t.Errorf("over the bound: err = %v, want ErrResourceExhausted", err)
	}
	narrowed, err := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{NamePrefix: "one-too"})
	if err != nil || len(narrowed) != 1 {
		t.Errorf("narrowed = %v, %v", narrowed, err)
	}
}

func TestPrincipalFromClaimsKeyName(t *testing.T) {
	withName := &auth.Claims{Role: "proxy", Raw: map[string]any{"key_name": "envoy"}, Credential: auth.APIKeyCredential("abcd1234")}
	p, ok := store.PrincipalFromClaims(withName)
	if !ok || p.Name != "envoy" || p.CreatedBy() != "apikey:envoy/abcd1234" {
		t.Errorf("principal = %+v, %v", p, ok)
	}
	// A token's raw claims never name a key principal: without the key
	// credential the key_name entry is ignored.
	token := &auth.Claims{UserID: "u", Roles: []string{"admin"}, Raw: map[string]any{"key_name": "forged"}, Credential: auth.TokenCredential()}
	p, ok = store.PrincipalFromClaims(token)
	if !ok || p.Name != "u" || p.CreatedBy() != "jwt:u" {
		t.Errorf("token principal = %+v, %v", p, ok)
	}
}
