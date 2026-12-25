package cmd

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/spf13/cobra"

	"github.com/reliant-labs/forge/pkg/dbgrants"
	"github.com/reliant-labs/forge/pkg/migratekit"
	"github.com/reliant-labs/forge/pkg/observe/dbtrace"
)

// The migrator creates the role forge_dash, for live dashboards, and after
// applying fails if that role can do more than read. On Postgres 14 and older
// every role can CREATE in schema public through PUBLIC, so a first run on a
// stock server failed, with the schema already migrated.
//
// The role is created NOLOGIN, and Ranger grants it nothing. While it cannot
// log in, nothing can use what it holds, so that is a warning. Once someone
// lets it log in, it is a real hole and the run fails.

// allowUnusableDashboardRole returns nil, after a warning, when err is the
// dashboard role check failing for a role that cannot log in. Anything else is
// returned, the check's own failure with what to type.
func allowUnusableDashboardRole(ctx context.Context, db *sql.DB, logger *slog.Logger, err error) error {
	var privileges *migratekit.DashboardPrivilegeError
	if !errors.As(err, &privileges) {
		return err
	}
	const fix = "as the owner of schema public or a superuser, run " +
		"`REVOKE CREATE ON SCHEMA public FROM PUBLIC;` and, if Ranger's database user is neither, " +
		"`GRANT CREATE ON SCHEMA public TO <ranger user>;` so it can still migrate"
	exists, canLogin, lerr := dbgrants.RoleLogin(ctx, db, privileges.Role)
	if lerr != nil || !exists || canLogin {
		return fmt.Errorf("the schema is migrated, but database role %s can log in and can do more than read; "+
			"if the list below names schema public: %s: %w", privileges.Role, fix, errors.Join(err, lerr))
	}
	for _, violation := range privileges.Violations {
		logger.WarnContext(ctx, "database role can do more than read; harmless while it cannot log in, "+
			"but the server and migrations will fail if it is ever allowed to",
			"role", privileges.Role, "can", violation.What, "fix", violation.Fix)
	}
	logger.WarnContext(ctx, "to clear the warning on schema public: "+fix, "role", privileges.Role)
	return nil
}

// allowUnusableDashboardRoleAt is allowUnusableDashboardRole for `db migrate
// up`, which holds a DSN rather than a pool.
func allowUnusableDashboardRoleAt(cmd *cobra.Command, err error) error {
	dsn, derr := migratorDSN()
	if derr != nil {
		return err
	}
	db, derr := dbtrace.Open("pgx", dsn)
	if derr != nil {
		return errors.Join(err, derr)
	}
	defer func() { _ = db.Close() }()
	return allowUnusableDashboardRole(cmd.Context(), db, slog.New(slog.NewTextHandler(cmd.ErrOrStderr(), nil)), err)
}

// autoMigrate is migratekit.AutoMigrate under that policy.
func autoMigrate(migrate func(*sql.DB, *slog.Logger) error) func(*sql.DB, *slog.Logger) error {
	return func(db *sql.DB, logger *slog.Logger) error {
		return allowUnusableDashboardRole(context.Background(), db, logger, migrate(db, logger))
	}
}
