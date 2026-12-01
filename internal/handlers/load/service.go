package load

import (
	"fmt"
	"log/slog"
	"net/http"

	connect "connectrpc.com/connect/v2"

	pb "github.com/reliant-labs/ranger/gen/services/load/v1"
	loadv1connect "github.com/reliant-labs/ranger/gen/services/load/v1/loadv1connect"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
)

// Deps holds dependencies for the load service. Composition
// (internal/app/compose.go) supplies Logger/Config and resolves added fields
// by type. The rpc methods on *Service are where this service's logic lives;
// see the forge `api` / `services` skill.
type Deps struct {
	Logger *slog.Logger
	Config *config.Config
	// Store is where router load reports are recorded.
	Store store.Service
}

// validateDeps returns an error if any required Deps field is nil. The
// gate runs once at construction so handlers need no per-RPC nil-checks.
func (d Deps) validateDeps() error {
	if d.Logger == nil {
		return fmt.Errorf("load: Deps.Logger is required")
	}
	if d.Config == nil {
		return fmt.Errorf("load: Deps.Config is required")
	}
	if d.Store == nil {
		return fmt.Errorf("load: Deps.Store is required")
	}
	return nil
}

// Service implements the load Connect RPC service.
type Service struct {
	loadv1connect.UnimplementedLoadServiceHandler
	deps Deps
}

// New creates a new load service instance with the supplied Deps.
// Returns an error when validateDeps rejects a nil required field.
func New(deps Deps) (*Service, error) {
	if err := deps.validateDeps(); err != nil {
		return nil, err
	}
	return &Service{deps: deps}, nil
}

// Name returns the service name for logging and registry.
func (s *Service) Name() string {
	return "load"
}

// RegisterV2 registers the service's Connect handlers on server
// (mountkit.RegistrarV2). The mount owns the server — its interceptor
// chain and the HTTP mux it is served on — so this only names the rpcs.
func (s *Service) RegisterV2(server *connect.Server) {
	loadv1connect.RegisterLoadServiceHandler(server, s)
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
var _ = pb.File_services_load_v1_load_proto
