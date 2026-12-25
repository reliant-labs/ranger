package cmd

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/reliant-labs/forge/pkg/dbgrants"
	"github.com/reliant-labs/forge/pkg/pgtest"
	"github.com/reliant-labs/forge/pkg/testkit"
)

// Postgres 14 and older let PUBLIC create in schema public, so the dashboard
// role the migrator creates can too. A first run must still succeed, and must
// fail only once that role is able to log in.
func TestMigrateWherePublicMayCreate(t *testing.T) {
	testkit.Slow(t, "boots an embedded postgres and migrates it")
	dsn, cleanup, err := pgtest.NewURL()
	if err != nil {
		t.Fatalf("database: %v", err)
	}
	t.Cleanup(cleanup)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	// What a stock Postgres 14 database grants.
	if _, err := db.ExecContext(t.Context(), `GRANT CREATE ON SCHEMA public TO PUBLIC`); err != nil {
		t.Fatal(err)
	}

	out, errOut, err := run(t, dsn, "db", "migrate", "up")
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	if !strings.Contains(out, "migrations applied") {
		t.Errorf("stdout = %q, want the applied migrations", out)
	}
	if !strings.Contains(errOut, "REVOKE CREATE ON SCHEMA public FROM PUBLIC") {
		t.Errorf("stderr = %q, want what to type", errOut)
	}
	if out, _, err = run(t, dsn, "db", "migrate", "up"); err != nil || !strings.Contains(out, "no pending migrations") {
		t.Fatalf("second run: %q, %v", out, err)
	}

	// Roles are cluster-wide, but only this database lets PUBLIC create, so
	// other tests' databases are unaffected.
	if _, err := db.ExecContext(t.Context(), `ALTER ROLE `+dbgrants.DashboardRoleName+` LOGIN`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `ALTER ROLE `+dbgrants.DashboardRoleName+` NOLOGIN`)
	})
	_, _, err = run(t, dsn, "db", "migrate", "up")
	if err == nil || !strings.Contains(err.Error(), "REVOKE CREATE ON SCHEMA public FROM PUBLIC") {
		t.Fatalf("with a role that can log in: %v, want a failure that says what to type", err)
	}
}
