// forge-scaffold (USER-OWNED, RECONCILED): forge writes this file once and then
// keeps only its projection in sync. It is the composition graph's wiring: one
// constructor method per node, holding the value expression for every field of
// that node's Deps. Those expressions are yours — change what fills a field
// here, and forge never touches it again.
//
// What forge reconciles on every `forge generate`:
//   - a node with no new<X> method (a service, worker, package or provider you
//     just added) gets one, each Deps field resolved BY TYPE;
//   - a Deps field a node gained gets its key added; a key whose field the
//     Deps struct no longer has is dropped;
//   - a key two nodes could fill is a generate error until you write it here.
//
// The memoized accessors these feed (g.<X>()), the roots and their lifecycle
// are generated in graph_gen.go. `forge project disown internal/app/compose.go`
// stops the reconciliation.
package app

import (
	"net/http"

	"connectrpc.com/connect/v2/connecthttp"

	"github.com/reliant-labs/forge/pkg/mountkit"
	"github.com/reliant-labs/forge/pkg/orm"
	"github.com/reliant-labs/forge/pkg/serverkit"

	"github.com/reliant-labs/ranger/internal/assigner"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/distributor"
	"github.com/reliant-labs/ranger/internal/handlers/api_keys"
	"github.com/reliant-labs/ranger/internal/handlers/assignments"
	"github.com/reliant-labs/ranger/internal/handlers/jobs"
	"github.com/reliant-labs/ranger/internal/handlers/load"
	"github.com/reliant-labs/ranger/internal/handlers/tasks"
	"github.com/reliant-labs/ranger/internal/membership/k8s"
	"github.com/reliant-labs/ranger/internal/store"
)

// Defaults for the assignments service's payload settings when the config
// leaves them unset (a config built in a test rather than loaded).
const (
	defaultAssignmentsSendMaxBytes = 64 << 20
	// assignmentsCompressMinBytes: responses smaller than this go out
	// uncompressed (keepalives, small assignments); compressing them costs
	// more CPU than the bytes it saves.
	assignmentsCompressMinBytes = 1 << 10
)

// AssignmentsMountOptions are the assignments service's own payload
// settings, on top of the listener's chain. Assignments are the one large
// payload Ranger serves (about 3 MiB at 1,000 tasks x 150 ranges with one
// replica, encoded column-wise), so the service gets its own send cap
// (ranger.assignments_send_max_bytes) instead of raising send_max_bytes for
// every service; the assigner refuses to publish anything above
// ranger.max_assignment_bytes, below that cap, so a published generation is
// always sendable. Per-mount connecthttp options are applied after the
// chain's, so this cap replaces the global one for this service only.
//
// Responses are gzip-compressed when the client accepts gzip (connect-go
// registers gzip by default; the Ranger SDK asks for it): range starts and
// replica columns compress well.
func AssignmentsMountOptions(cfg *config.RangerConfig) []mountkit.Option {
	send := int(cfg.GetAssignmentsSendMaxBytes())
	if send <= 0 {
		send = defaultAssignmentsSendMaxBytes
	}
	return []mountkit.Option{mountkit.WithHTTPOptionsV2(
		connecthttp.WithSendMaxBytes(send),
		connecthttp.WithCompressMinBytes(assignmentsCompressMinBytes),
	)}
}

// newAssignments constructs the assignments handler (internal/handlers/assignments).
func (g *Graph) newAssignments() (*assignments.Service, error) {
	return assignments.New(assignments.Deps{
		Logger:      g.Log,
		Config:      g.Cfg,
		Store:       g.Store(),
		Distributor: g.Distributor(),
	})
}

// newJobs constructs the jobs handler (internal/handlers/jobs).
func (g *Graph) newJobs() (*jobs.Service, error) {
	return jobs.New(jobs.Deps{
		Logger: g.Log,
		Config: g.Cfg,
		DB:     g.ORM(),
		Store:  g.Store(),
	})
}

// newTasks constructs the tasks handler (internal/handlers/tasks).
func (g *Graph) newTasks() (*tasks.Service, error) {
	return tasks.New(tasks.Deps{
		Logger: g.Log,
		Config: g.Cfg,
		Store:  g.Store(),
	})
}

// newDB constructs the DB provider (NewDB, internal/app/providers.go).
func (g *Graph) newDB() (*DB, error) {
	return NewDB(DBDeps{
		Ctx:       g.Ctx,
		ServerCfg: g.ServerCfg,
		Logger:    g.Log,
	})
}

// newORM constructs the ORM provider (NewORM, internal/app/providers.go).
func (g *Graph) newORM() (*orm.Client, error) {
	return NewORM(ORMDeps{
		DB: g.DB(),
	})
}

// newHTTPClient constructs the HTTPClient provider (NewHTTPClient, internal/app/providers.go).
func (g *Graph) newHTTPClient() (*http.Client, error) {
	return NewHTTPClient(HTTPClientDeps{})
}

// newUserAuth constructs the UserAuth provider (NewUserAuth, internal/app/providers.go).
func (g *Graph) newUserAuth() (*UserAuth, error) {
	return NewUserAuth(UserAuthDeps{
		Config: g.Cfg,
		DB:     g.DB(),
		Enrich: nil, // optional — no provider
	})
}

// newUserChain constructs the UserChain provider (NewUserChain, internal/app/providers.go).
func (g *Graph) newUserChain() (*UserChain, error) {
	return NewUserChain(UserChainDeps{
		Auth:      g.UserAuth(),
		Config:    g.Cfg,
		ServerCfg: g.ServerCfg,
		Logger:    g.Log,
	})
}

// newAPIListener constructs the APIListener provider (NewAPIListener, internal/app/providers.go).
func (g *Graph) newAPIListener() (*APIListener, error) {
	return NewAPIListener(APIListenerDeps{
		ServerCfg: g.ServerCfg,
		Logger:    g.Log,
		Chain:     g.UserChain(),
		Routes:    g.UserRoutes(),
		Probes:    g.Probes,
	})
}

// newPprof constructs the Pprof provider (NewPprof, internal/app/providers.go).
func (g *Graph) newPprof() (*serverkit.Pprof, error) {
	return NewPprof(PprofDeps{
		ServerCfg: g.ServerCfg,
		Logger:    g.Log,
	})
}

// newUserRoutes constructs the user-audience route set (routes_gen.go).
func (g *Graph) newUserRoutes() (*UserRoutes, error) {
	return NewUserRoutes(UserRoutesDeps{
		Assignments: g.Assignments(),
		Jobs:        g.Jobs(),
		Tasks:       g.Tasks(),
		Logger:      g.Log,
		Options: MountOptions{
			Assignments: AssignmentsMountOptions(g.Cfg.GetRanger()),
		},
		Load:    g.Load(),
		APIKeys: g.APIKeys(),
	})
}

// newStore constructs the store package (internal/store).
func (g *Graph) newStore() (store.Service, error) {
	svc, err := store.New(store.Deps{
		Logger: g.Log,
		Config: g.Cfg,
		DB:     g.ORM(),
	})
	if err != nil {
		return nil, err
	}
	return store.NewServiceWithForgeMiddleware(svc), nil
}

// newAssigner constructs the assigner package (internal/assigner).
func (g *Graph) newAssigner() (assigner.Service, error) {
	svc, err := assigner.New(assigner.Deps{
		Logger:     g.Log,
		Config:     g.Cfg.GetRanger(),
		Store:      g.Store(),
		HTTPClient: g.HTTPClient(),
		Kubernetes: g.MembershipK8s(),
	})
	if err != nil {
		return nil, err
	}
	return assigner.NewServiceWithForgeMiddleware(svc), nil
}

// newDistributor constructs the distributor package (internal/distributor).
func (g *Graph) newDistributor() (distributor.Service, error) {
	svc, err := distributor.New(distributor.Deps{
		Logger: g.Log,
		Config: g.Cfg.GetRanger(),
		Store:  g.Store(),
	})
	if err != nil {
		return nil, err
	}
	return distributor.NewServiceWithForgeMiddleware(svc), nil
}

// newLoad constructs the load handler (internal/handlers/load).
func (g *Graph) newLoad() (*load.Service, error) {
	return load.New(load.Deps{
		Logger: g.Log,
		Config: g.Cfg,
		Store:  g.Store(),
	})
}

// newMembershipK8s constructs the kubernetes membership source (internal/membership/k8s).
func (g *Graph) newMembershipK8s() (k8s.Service, error) {
	svc, err := k8s.New(k8s.Deps{
		Logger: g.Log,
		Config: g.Cfg.GetRanger(),
	})
	if err != nil || svc == nil {
		// nil: ranger.kubernetes_namespaces is unset and the source is off.
		// It must stay a nil interface: the assigner compares with nil.
		return nil, err
	}
	return k8s.NewServiceWithForgeMiddleware(svc), nil
}

// newAPIKeys constructs the api-keys handler (internal/handlers/api_keys).
func (g *Graph) newAPIKeys() (*api_keys.Service, error) {
	return api_keys.New(api_keys.Deps{
		Logger: g.Log,
		Config: g.Cfg,
		Store:  g.Store(),
	})
}
