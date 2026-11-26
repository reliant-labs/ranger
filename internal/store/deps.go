// forge:deps — consumer-declared interfaces for this package's Deps.
// yours: scaffolded once, never touched again — forge will not overwrite this file
package store

import (
	"database/sql"

	"github.com/reliant-labs/forge/pkg/orm"
)

// Database is the serving Postgres pool as the store uses it: the ORM's
// statement and transaction surface (orm.Context, so RunTx joins every call
// made with its ctx), plus the raw *sql.DB that ListenAssignments needs to
// pin a dedicated LISTEN connection. *orm.Client satisfies it.
type Database interface {
	orm.Context
	// DB returns the underlying pool.
	DB() *sql.DB
}
