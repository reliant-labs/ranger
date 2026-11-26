// yours: scaffolded once, never touched again — forge will not overwrite this file
// Service implementation; canonical pattern in `forge skill load service-layer`.
package store

import (
	"fmt"
	"log/slog"

	"github.com/reliant-labs/ranger/pkg/config"
)

// Deps holds dependencies for the store package.
type Deps struct {
	Logger *slog.Logger
	Config *config.Config
	// DB is the serving Postgres pool; every store operation runs on it.
	DB Database
}

// service is the Postgres-backed store: every control-plane read and write of
// Ranger's state goes through its exported methods, which forge derives into
// Service (contract_gen.go) and mocks (mock_gen.go). Nothing outside this
// package writes SQL for jobs, tasks, load reports, assignments, leases or
// API keys.
//
// Time: every comparison against a stored timestamp (lease expiry, key
// expiry, heartbeat age) uses the database's clock, never the Go clock, so
// control-plane replicas with skewed clocks agree.
//
//forge:contract
type service struct {
	deps Deps
}

// New creates the store over deps.DB. It fails when DB is nil.
//
// forge:constructor
func New(deps Deps) (Service, error) {
	if deps.DB == nil {
		return nil, fmt.Errorf("store: Deps.DB is required")
	}
	return &service{deps: deps}, nil
}

func (s *service) log() *slog.Logger {
	if s.deps.Logger != nil {
		return s.deps.Logger
	}
	return slog.Default()
}
