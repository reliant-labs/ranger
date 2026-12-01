package assignments

import (
	"fmt"
	"log/slog"
	"net/http"

	connect "connectrpc.com/connect/v2"

	pb "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	assignmentsv1connect "github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/distributor"
	"github.com/reliant-labs/ranger/internal/store"
)

// Deps holds dependencies for the assignments service. Composition
// (internal/app/compose.go) supplies Logger/Config and resolves added fields
// by type. The rpc methods on *Service are where this service's logic lives;
// see the forge `api` / `services` skill.
type Deps struct {
	Logger *slog.Logger
	Config *config.Config
	// Store resolves jobs and reads generation history.
	Store store.Service
	// Distributor serves the latest assignment and its watches.
	Distributor distributor.Service
}

// validateDeps returns an error if any required Deps field is nil. The
// gate runs once at construction so handlers need no per-RPC nil-checks.
func (d Deps) validateDeps() error {
	if d.Logger == nil {
		return fmt.Errorf("assignments: Deps.Logger is required")
	}
	if d.Config == nil {
		return fmt.Errorf("assignments: Deps.Config is required")
	}
	if d.Store == nil {
		return fmt.Errorf("assignments: Deps.Store is required")
	}
	if d.Distributor == nil {
		return fmt.Errorf("assignments: Deps.Distributor is required")
	}
	return nil
}

// Service implements the assignments Connect RPC service.
type Service struct {
	assignmentsv1connect.UnimplementedAssignmentsServiceHandler
	deps Deps
}

// New creates a new assignments service instance with the supplied Deps.
// Returns an error when validateDeps rejects a nil required field.
func New(deps Deps) (*Service, error) {
	if err := deps.validateDeps(); err != nil {
		return nil, err
	}
	return &Service{deps: deps}, nil
}

// Name returns the service name for logging and registry.
func (s *Service) Name() string {
	return "assignments"
}

// RegisterV2 registers the service's Connect handlers on server
// (mountkit.RegistrarV2). The mount owns the server — its interceptor
// chain and the HTTP mux it is served on — so this only names the rpcs.
func (s *Service) RegisterV2(server *connect.Server) {
	assignmentsv1connect.RegisterAssignmentsServiceHandler(server, s)
}

// RegisterHTTP registers plain HTTP handlers (callbacks, REST endpoints)
// outside Connect RPC. The stack provides recovery/logging/audit; auth is
// per-route. Override to add endpoints — forge.yaml webhooks are wired
// automatically (do not call RegisterWebhookRoutes here). See the forge
// `api` skill.
func (s *Service) RegisterHTTP(_ *http.ServeMux, _ func(http.Handler) http.Handler) {
	// No HTTP endpoints by default. Example:
	//   mux.Handle("POST /api/callbacks/oauth", stack(http.HandlerFunc(s.HandleOAuthCallback)))
}

// Ensure the generated protobuf package import remains referenced even before methods exist.
var _ = pb.File_services_assignments_v1_assignments_proto
