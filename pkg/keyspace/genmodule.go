package keyspace

import (
	// The packages under gen/ were once their own module,
	// github.com/reliant-labs/ranger/gen. A build that still required it,
	// through this module or a dependency built against an older one, would
	// find each of those packages twice. This import keeps go.mod requiring a
	// version of that module which holds none of them. It stays while anyone
	// may upgrade from v0.8.0 or older.
	_ "github.com/reliant-labs/ranger/gen/moved"
)
