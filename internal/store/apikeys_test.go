package store_test

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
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

	if err := h.st.RevokeAPIKey(h.ctx, admin.APIKey.Prefix, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err := h.st.RevokeAPIKey(h.ctx, admin.APIKey.Prefix, time.Time{}); err != nil {
		t.Errorf("re-revoke: %v", err)
	}
	if _, err := h.st.ValidateAPIKey(h.ctx, admin.Key); !errors.Is(err, store.ErrInvalidAPIKey) {
		t.Errorf("revoked key validated: %v", err)
	}
	if err := h.st.RevokeAPIKey(h.ctx, "nosuchpx", time.Time{}); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("revoke unknown = %v, want ErrNotFound", err)
	}
	if _, err := h.st.ValidateAPIKey(h.ctx, scoped.Key); err != nil {
		t.Errorf("revoking one key broke another: %v", err)
	}

	keys, err := listAllKeys(h, store.ListAPIKeysFilter{IncludeRevoked: true})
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
	keys, err := listAllKeys(h, store.ListAPIKeysFilter{})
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
	if err := h.st.RevokeAPIKey(h.ctx, a2.APIKey.Prefix, time.Time{}); err != nil {
		t.Fatal(err)
	}

	names := func(f store.ListAPIKeysFilter) []string {
		t.Helper()
		keys, err := listAllKeys(h, f)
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

// listAllKeys walks every page of ListAPIKeys.
func listAllKeys(h *harness, f store.ListAPIKeysFilter) ([]store.APIKey, error) {
	var out []store.APIKey
	for {
		page, err := h.st.ListAPIKeys(h.ctx, f)
		if err != nil {
			return nil, err
		}
		out = append(out, page.Keys...)
		if page.NextPageToken == "" {
			return out, nil
		}
		f.PageToken = page.NextPageToken
	}
}

func TestListAPIKeysPagination(t *testing.T) {
	h := newHarness(t)
	const n = 25
	var want []string
	for i := range n {
		k, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: fmt.Sprintf("k%02d", i), Role: store.RoleRouter})
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, k.APIKey.Prefix)
	}

	t.Run("walks every key once, oldest first", func(t *testing.T) {
		var got []string
		pages := 0
		f := store.ListAPIKeysFilter{PageSize: 10}
		for {
			page, err := h.st.ListAPIKeys(h.ctx, f)
			if err != nil {
				t.Fatal(err)
			}
			pages++
			if len(page.Keys) > 10 {
				t.Fatalf("page %d has %d keys, page size is 10", pages, len(page.Keys))
			}
			for _, k := range page.Keys {
				got = append(got, k.Prefix)
			}
			if page.NextPageToken == "" {
				break
			}
			f.PageToken = page.NextPageToken
		}
		if pages != 3 || !slices.Equal(got, want) {
			t.Errorf("%d pages, keys = %v\nwant %v", pages, got, want)
		}
	})

	t.Run("an exact multiple ends with an empty token, not an empty page", func(t *testing.T) {
		f := store.ListAPIKeysFilter{PageSize: 5}
		var total, pages int
		for {
			page, err := h.st.ListAPIKeys(h.ctx, f)
			if err != nil {
				t.Fatal(err)
			}
			pages++
			total += len(page.Keys)
			if len(page.Keys) == 0 {
				t.Fatalf("page %d is empty", pages)
			}
			if page.NextPageToken == "" {
				break
			}
			f.PageToken = page.NextPageToken
		}
		if total != n || pages != 5 {
			t.Errorf("total %d in %d pages", total, pages)
		}
	})

	t.Run("revoking keys between pages skips none", func(t *testing.T) {
		first, err := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{PageSize: 10})
		if err != nil || len(first.Keys) != 10 || first.NextPageToken == "" {
			t.Fatalf("first page = %d keys, %q, %v", len(first.Keys), first.NextPageToken, err)
		}
		// Revoke the page's own keys, as a sweep or a finalizer does: with
		// offset paging the next page would now start 10 keys too late.
		for _, k := range first.Keys {
			if err := h.st.RevokeAPIKey(h.ctx, k.Prefix, time.Time{}); err != nil {
				t.Fatal(err)
			}
		}
		rest, err := listAllKeys(h, store.ListAPIKeysFilter{PageSize: 10, PageToken: first.NextPageToken})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, k := range rest {
			got = append(got, k.Prefix)
		}
		if !slices.Equal(got, want[10:]) {
			t.Errorf("after revoking the first page the rest = %v, want %v", got, want[10:])
		}
	})

	t.Run("page size defaults and is clamped", func(t *testing.T) {
		page, err := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{IncludeRevoked: true})
		if err != nil || len(page.Keys) != n || page.NextPageToken != "" {
			t.Errorf("default page = %d keys, token %q, %v", len(page.Keys), page.NextPageToken, err)
		}
		page, err = h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{IncludeRevoked: true, PageSize: -3})
		if err != nil || len(page.Keys) != n {
			t.Errorf("negative page size: %d keys, %v", len(page.Keys), err)
		}
		page, err = h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{IncludeRevoked: true, PageSize: 1 << 20})
		if err != nil || len(page.Keys) != n {
			t.Errorf("huge page size: %d keys, %v", len(page.Keys), err)
		}
	})

	t.Run("bad tokens are ErrInvalid", func(t *testing.T) {
		for name, tok := range map[string]string{
			"not base64": "!!!", "not a token": base64.RawURLEncoding.EncodeToString([]byte("hello")),
			"bad time": base64.RawURLEncoding.EncodeToString([]byte("x|abcd1234")), "empty prefix": base64.RawURLEncoding.EncodeToString([]byte("1700000000000000|")),
		} {
			if _, err := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{PageToken: tok}); !errors.Is(err, store.ErrInvalid) {
				t.Errorf("%s: err = %v, want ErrInvalid", name, err)
			}
		}
	})
}

func TestRevokeAPIKeyAt(t *testing.T) {
	h := newHarness(t)
	mint := func(expires time.Duration) store.CreatedAPIKey {
		in := store.CreateAPIKeyInput{Name: "k", Role: store.RoleRouter}
		if expires != 0 {
			in.ExpiresAt = time.Now().Add(expires)
		}
		k, err := h.st.CreateAPIKey(h.ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	expiry := func(prefix string) (e, r sql.NullTime) {
		t.Helper()
		if err := h.db.QueryRowContext(h.ctx, `SELECT expires_at, revoked_at FROM api_keys WHERE prefix = $1`, prefix).Scan(&e, &r); err != nil {
			t.Fatal(err)
		}
		return e, r
	}
	near := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	far := time.Now().Add(48 * time.Hour).Truncate(time.Microsecond)

	t.Run("a never-expiring key expires at at, and works until then", func(t *testing.T) {
		k := mint(0)
		if err := h.st.RevokeAPIKey(h.ctx, k.APIKey.Prefix, near); err != nil {
			t.Fatal(err)
		}
		e, r := expiry(k.APIKey.Prefix)
		if !e.Valid || !e.Time.Equal(near) || r.Valid {
			t.Errorf("expires_at = %v, revoked_at = %v; want expiry %v and not revoked", e, r, near)
		}
		if _, err := h.st.ValidateAPIKey(h.ctx, k.Key); err != nil {
			t.Errorf("key refused before its expiry: %v", err)
		}
		h.exec(t, `UPDATE api_keys SET expires_at = now() - interval '1 second' WHERE prefix = $1`, k.APIKey.Prefix)
		if _, err := h.st.ValidateAPIKey(h.ctx, k.Key); !errors.Is(err, store.ErrInvalidAPIKey) {
			t.Errorf("key past its expiry validated: %v", err)
		}
	})
	t.Run("a later at never extends an expiry", func(t *testing.T) {
		k := mint(2 * time.Hour)
		before, _ := expiry(k.APIKey.Prefix)
		if err := h.st.RevokeAPIKey(h.ctx, k.APIKey.Prefix, far); err != nil {
			t.Fatal(err)
		}
		if after, _ := expiry(k.APIKey.Prefix); !after.Time.Equal(before.Time) {
			t.Errorf("expires_at moved from %v to %v", before.Time, after.Time)
		}
	})
	t.Run("an earlier at shortens it", func(t *testing.T) {
		k := mint(48 * time.Hour)
		if err := h.st.RevokeAPIKey(h.ctx, k.APIKey.Prefix, near); err != nil {
			t.Fatal(err)
		}
		if after, _ := expiry(k.APIKey.Prefix); !after.Time.Equal(near) {
			t.Errorf("expires_at = %v, want %v", after.Time, near)
		}
	})
	t.Run("a time in the past is ErrInvalid and changes nothing", func(t *testing.T) {
		k := mint(0)
		if err := h.st.RevokeAPIKey(h.ctx, k.APIKey.Prefix, time.Now().Add(-time.Minute)); !errors.Is(err, store.ErrInvalid) {
			t.Errorf("err = %v, want ErrInvalid", err)
		}
		if e, r := expiry(k.APIKey.Prefix); e.Valid || r.Valid {
			t.Errorf("a refused revoke changed the key: %v %v", e, r)
		}
	})
	t.Run("an unknown prefix is NotFound, also with at", func(t *testing.T) {
		if err := h.st.RevokeAPIKey(h.ctx, "nosuchpx", near); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("err = %v, want ErrNotFound", err)
		}
	})
	t.Run("no at revokes now and is idempotent", func(t *testing.T) {
		k := mint(0)
		for range 2 {
			if err := h.st.RevokeAPIKey(h.ctx, k.APIKey.Prefix, time.Time{}); err != nil {
				t.Fatal(err)
			}
		}
		if _, r := expiry(k.APIKey.Prefix); !r.Valid {
			t.Error("not revoked")
		}
		if _, err := h.st.ValidateAPIKey(h.ctx, k.Key); !errors.Is(err, store.ErrInvalidAPIKey) {
			t.Errorf("revoked key validated: %v", err)
		}
	})
}

func TestAllowJobAdoption(t *testing.T) {
	h := newHarness(t)
	const uid = "0b1f2d1e-aaaa-4bbb-8ccc-1234567890ab"
	h.seedJob(t, "prod", "kv", "")
	h.seedJob(t, "", "web", "")
	h.exec(t, `UPDATE jobs SET labels = '{"team":"infra"}' WHERE name = 'kv'`)

	j, err := h.st.AllowJobAdoption(h.ctx, "prod", "kv", uid)
	if err != nil {
		t.Fatal(err)
	}
	if j.Labels[store.AdoptableByLabel] != uid || j.Labels["team"] != "infra" || len(j.Labels) != 2 {
		t.Errorf("labels = %v: want adoptable-by merged into the existing ones", j.Labels)
	}
	got, err := h.st.ResolveJob(h.ctx, "prod", "kv")
	if err != nil || got.Labels[store.AdoptableByLabel] != uid || got.Labels["team"] != "infra" {
		t.Errorf("stored = %v, %v", got.Labels, err)
	}
	// The default namespace, by either spelling; a new consent replaces the old.
	if _, err := h.st.AllowJobAdoption(h.ctx, "", "web", uid); err != nil {
		t.Errorf("default namespace: %v", err)
	}
	const other = "ffffffff-aaaa-4bbb-8ccc-1234567890ab"
	if j, err := h.st.AllowJobAdoption(h.ctx, "default", "web", other); err != nil || j.Labels[store.AdoptableByLabel] != other {
		t.Errorf("second consent = %v, %v", j.Labels, err)
	}

	for name, tc := range map[string]struct {
		ns, name, uid string
		want          error
	}{
		"unknown job":       {"prod", "nope", uid, store.ErrNotFound},
		"empty uid":         {"prod", "kv", "", store.ErrInvalid},
		"uppercase uid":     {"prod", "kv", strings.ToUpper(uid), store.ErrInvalid},
		"short uid":         {"prod", "kv", uid[:35], store.ErrInvalid},
		"long uid":          {"prod", "kv", uid + "0", store.ErrInvalid},
		"not hex":           {"prod", "kv", strings.Replace(uid, "0b1f", "zzzz", 1), store.ErrInvalid},
		"dashes misplaced":  {"prod", "kv", "0b1f2d1eaaaa-4bbb-8ccc-1234567890ab-", store.ErrInvalid},
		"a name, not a uid": {"prod", "kv", "rangerjob-shop-cart-abcdefghijklmnop12", store.ErrInvalid},
	} {
		if _, err := h.st.AllowJobAdoption(h.ctx, tc.ns, tc.name, tc.uid); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
	// Thirty-two labels already: no room for a thirty-third.
	h.exec(t, `UPDATE jobs SET labels = (SELECT jsonb_object_agg('k' || g, 'v') FROM generate_series(1, 32) g) WHERE name = 'kv'`)
	if _, err := h.st.AllowJobAdoption(h.ctx, "prod", "kv", uid); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("full labels: err = %v, want ErrInvalid", err)
	}
}
