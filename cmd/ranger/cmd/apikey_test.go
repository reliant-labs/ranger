package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/migratekit"
	"github.com/reliant-labs/forge/pkg/pgtest"
	"github.com/reliant-labs/forge/pkg/testkit"

	forgedb "github.com/reliant-labs/ranger/db"
	"github.com/reliant-labs/ranger/internal/store"
)

// run executes `ranger <args>` against dsn and returns stdout and stderr.
// DATABASE_URL is sensitive config, so it has no flag: it comes from the
// environment, exactly as in production.
func run(t *testing.T, dsn string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	t.Setenv("DATABASE_URL", dsn)
	root := newRootCmd(Deps{})
	var out, errb bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&errb)
	root.SetArgs(args)
	err = root.ExecuteContext(context.Background())
	return out.String(), errb.String(), err
}

func TestAPIKeyCommands(t *testing.T) {
	testkit.Slow(t, "boots an embedded postgres and migrates it")
	db, dsn, cleanup, err := pgtest.NewFromTemplate("ranger-cli-apikey", func(_ *sql.DB, dsn string) error {
		m, err := migratekit.Open(migratekit.Options{FS: forgedb.Source(), Dir: forgedb.SourceDir, DSN: dsn})
		if err != nil {
			return err
		}
		defer func() { _ = m.Close() }()
		_, err = m.Up()
		return err
	})
	if err != nil {
		t.Fatalf("migrated database: %v", err)
	}
	t.Cleanup(cleanup)
	if _, err := db.ExecContext(t.Context(), `INSERT INTO jobs (id, namespace, name) VALUES ('j1', 'prod', 'kvcache')`); err != nil {
		t.Fatal(err)
	}

	// The bootstrap path: an admin key from an empty database.
	out, errOut, err := run(t, dsn, "apikey", "create", "--name", "bootstrap", "--role", "admin")
	if err != nil {
		t.Fatalf("create admin: %v", err)
	}
	adminKey := strings.TrimSpace(out)
	if !strings.HasPrefix(adminKey, "fk_") || strings.Contains(adminKey, "\n") {
		t.Fatalf("stdout must be exactly the key, got %q", out)
	}
	if !strings.Contains(errOut, "cannot be shown again") {
		t.Errorf("stderr = %q, want the show-once warning", errOut)
	}

	out, _, err = run(t, dsn, "apikey", "create", "--name", "slicelet", "--role", "dataplane", "--job", "prod/kvcache", "--expires", "720h")
	if err != nil {
		t.Fatalf("create scoped: %v", err)
	}
	scopedKey := strings.TrimSpace(out)

	// The keys really authenticate through the store the server uses.
	assertPrincipal := func(key string, role store.Role, job string) {
		t.Helper()
		var gotRole, gotJob string
		_ = db.QueryRowContext(t.Context(), `SELECT role, COALESCE(job_id,'') FROM api_keys WHERE prefix = $1`, key[3:11]).Scan(&gotRole, &gotJob)
		if gotRole != string(role) || gotJob != job {
			t.Errorf("key %s stored as role=%q job=%q, want %q/%q", key[:11], gotRole, gotJob, role, job)
		}
	}
	assertPrincipal(adminKey, store.RoleAdmin, "")
	assertPrincipal(scopedKey, store.RoleDataplane, "j1")

	// A clerk key may be job-scoped, or unscoped.
	out, _, err = run(t, dsn, "apikey", "create", "--name", "router", "--role", "clerk", "--job", "prod/kvcache")
	if err != nil {
		t.Fatalf("create scoped clerk: %v", err)
	}
	clerkKey := strings.TrimSpace(out)
	assertPrincipal(clerkKey, store.RoleClerk, "j1")
	out, _, err = run(t, dsn, "apikey", "create", "--name", "any-router", "--role", "clerk")
	if err != nil {
		t.Fatalf("create unscoped clerk: %v", err)
	}
	assertPrincipal(strings.TrimSpace(out), store.RoleClerk, "")
	var expires sql.NullTime
	_ = db.QueryRowContext(t.Context(), `SELECT expires_at FROM api_keys WHERE prefix = $1`, scopedKey[3:11]).Scan(&expires)
	if !expires.Valid {
		t.Error("--expires 720h stored no expiry")
	}

	out, _, err = run(t, dsn, "apikey", "list")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"PREFIX", "LAST USED", adminKey[3:11], scopedKey[3:11], clerkKey[3:11], "clerk", "prod/kvcache", "bootstrap", "active"} {
		if !strings.Contains(out, want) {
			t.Errorf("list output missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, adminKey) || strings.Contains(out, scopedKey) {
		t.Error("list printed a full key")
	}

	// A key whose job is deleted keeps listing, with the job id marked deleted.
	if _, err := db.ExecContext(t.Context(), `DELETE FROM jobs WHERE id = 'j1'`); err != nil {
		t.Fatal(err)
	}
	out, _, err = run(t, dsn, "apikey", "list")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "j1 (deleted)") {
		t.Errorf("list after the job was deleted lacks %q:\n%s", "j1 (deleted)", out)
	}

	if _, _, err = run(t, dsn, "apikey", "revoke", adminKey[3:11]); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	out, _, _ = run(t, dsn, "apikey", "list")
	if !strings.Contains(out, "revoked") {
		t.Errorf("list after revoke:\n%s", out)
	}

	for name, args := range map[string][]string{
		"bad role":          {"apikey", "create", "--name", "x", "--role", "root"},
		"missing role":      {"apikey", "create", "--name", "x"},
		"unknown job":       {"apikey", "create", "--name", "x", "--role", "dataplane", "--job", "nope"},
		"bad expiry":        {"apikey", "create", "--name", "x", "--role", "admin", "--expires", "soon"},
		"scoped admin":      {"apikey", "create", "--name", "x", "--role", "admin", "--job", "prod/kvcache"},
		"revoke unknown":    {"apikey", "revoke", "zzzzzzzz"},
		"revoke no argment": {"apikey", "revoke"},
	} {
		if _, _, err := run(t, dsn, args...); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestAPIKeyCreateHelpListsEveryRole(t *testing.T) {
	out, _, err := run(t, "postgres://unused", "apikey", "create", "--help")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range store.Roles {
		if !strings.Contains(out, string(r)) {
			t.Errorf("apikey create --help does not mention role %q:\n%s", r, out)
		}
	}
	if !strings.Contains(out, "clerk key") && !strings.Contains(out, "clerk is read-only") {
		t.Errorf("apikey create --help does not explain clerk:\n%s", out)
	}
}

func TestRenderAPIKeys(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	created := now.Add(-48 * time.Hour)
	keys := []store.APIKey{
		{Prefix: "aaaaaaaa", Name: "admin", Role: store.RoleAdmin, CreatedAt: created},
		{Prefix: "bbbbbbbb", Name: "tasks", Role: store.RoleDataplane, JobID: "j1", JobNamespace: "prod", JobName: "kv", CreatedAt: created, LastUsedAt: now.Add(-time.Minute)},
		{Prefix: "cccccccc", Name: "orphan", Role: store.RoleClerk, JobID: "j-gone", CreatedAt: created},
		{Prefix: "dddddddd", Name: "old", Role: store.RoleClerk, CreatedAt: created, ExpiresAt: now.Add(-time.Hour)},
		{Prefix: "eeeeeeee", Name: "gone", Role: store.RoleClerk, CreatedAt: created, RevokedAt: now},
	}
	var buf bytes.Buffer
	if err := renderAPIKeys(&buf, keys, now); err != nil {
		t.Fatal(err)
	}
	rows := map[string][]string{}
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n")[1:] {
		f := strings.Fields(line)
		rows[f[0]] = f
	}
	tests := []struct {
		prefix, want string
	}{
		{"aaaaaaaa", "admin admin * " + created.Format(time.RFC3339) + " never never active"},
		{"bbbbbbbb", "tasks dataplane prod/kv " + created.Format(time.RFC3339) + " never " + now.Add(-time.Minute).Format(time.RFC3339) + " active"},
		{"cccccccc", "orphan clerk j-gone (deleted) " + created.Format(time.RFC3339) + " never never active"},
		{"dddddddd", "old clerk * " + created.Format(time.RFC3339) + " " + now.Add(-time.Hour).Format(time.RFC3339) + " never expired"},
		{"eeeeeeee", "gone clerk * " + created.Format(time.RFC3339) + " never never revoked"},
	}
	if !strings.Contains(strings.Split(buf.String(), "\n")[0], "LAST USED") {
		t.Errorf("header lacks LAST USED: %q", strings.Split(buf.String(), "\n")[0])
	}
	for _, tc := range tests {
		if got := strings.Join(rows[tc.prefix][1:], " "); got != tc.want {
			t.Errorf("row %s = %q, want %q", tc.prefix, got, tc.want)
		}
	}
}

func TestParseExpiry(t *testing.T) {
	for in, ok := range map[string]bool{"": true, "720h": true, "30d": true, "90m": true, "0": false, "-1h": false, "x": false, "0d": false} {
		if _, err := parseExpiry(in); (err == nil) != ok {
			t.Errorf("parseExpiry(%q) err = %v, want ok=%v", in, err, ok)
		}
	}
}
