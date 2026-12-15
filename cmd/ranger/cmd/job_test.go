package cmd

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/reliant-labs/forge/pkg/migratekit"
	"github.com/reliant-labs/forge/pkg/pgtest"
	"github.com/reliant-labs/forge/pkg/testkit"

	forgedb "github.com/reliant-labs/ranger/db"
)

func TestJobAllowAdoptionCommand(t *testing.T) {
	testkit.Slow(t, "boots an embedded postgres and migrates it")
	db, dsn, cleanup, err := pgtest.NewFromTemplate("ranger-cli-job", func(_ *sql.DB, dsn string) error {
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
	if _, err := db.ExecContext(t.Context(), `INSERT INTO jobs (id, namespace, name, labels) VALUES ('j1', 'prod', 'kvcache', '{"team":"infra"}'), ('j2', '', 'web', '{}')`); err != nil {
		t.Fatal(err)
	}
	const uid = "0b1f2d1e-6c3a-4f0e-9a51-7d2f3c4b5a60"
	labels := func(id string) string {
		t.Helper()
		var l string
		if err := db.QueryRowContext(t.Context(), `SELECT labels::text FROM jobs WHERE id = $1`, id).Scan(&l); err != nil {
			t.Fatal(err)
		}
		return l
	}

	out, _, err := run(t, dsn, "job", "allow-adoption", "prod/kvcache", "--rangerjob-uid", uid)
	if err != nil {
		t.Fatalf("allow-adoption: %v", err)
	}
	if !strings.Contains(out, "prod/kvcache") || !strings.Contains(out, uid) {
		t.Errorf("output = %q", out)
	}
	if got := labels("j1"); !strings.Contains(got, `"ranger.reliantlabs.io/adoptable-by": "`+uid+`"`) || !strings.Contains(got, `"team": "infra"`) {
		t.Errorf("labels = %s: want adoptable-by merged beside team", got)
	}
	// A bare name is the default namespace.
	if _, _, err := run(t, dsn, "job", "allow-adoption", "web", "--rangerjob-uid", uid); err != nil {
		t.Errorf("default namespace: %v", err)
	}
	if got := labels("j2"); !strings.Contains(got, uid) {
		t.Errorf("web labels = %s", got)
	}

	for name, args := range map[string][]string{
		"no uid flag":   {"job", "allow-adoption", "prod/kvcache"},
		"not a uid":     {"job", "allow-adoption", "prod/kvcache", "--rangerjob-uid", "shop-cart"},
		"unknown job":   {"job", "allow-adoption", "prod/nope", "--rangerjob-uid", uid},
		"bad reference": {"job", "allow-adoption", "a/b/c", "--rangerjob-uid", uid},
		"no reference":  {"job", "allow-adoption", "--rangerjob-uid", uid},
	} {
		if _, _, err := run(t, dsn, args...); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestJobAllowAdoptionHelpExplainsConsent(t *testing.T) {
	root := newRootCmd(Deps{})
	var out strings.Builder
	root.SetOut(&out)
	root.SetArgs([]string{"job", "allow-adoption", "--help"})
	if err := root.Execute(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"--rangerjob-uid", "adoptable-by", "ranger.reliantlabs.io/adopt"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("help lacks %q:\n%s", want, out.String())
		}
	}
}
