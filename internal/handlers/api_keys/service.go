package api_keys

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	connect "connectrpc.com/connect/v2"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	apikeysv1connect "github.com/reliant-labs/ranger/gen/services/apikeys/v1/apikeysv1connect"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
)

// Deps holds dependencies for the api_keys service. Composition
// (internal/app/compose.go) supplies Logger/Config and resolves added fields
// by type. The rpc methods on *Service are where this service's logic lives;
// see the forge `api` / `services` skill.
type Deps struct {
	Logger *slog.Logger
	Config *config.Config
	// Store mints, lists and revokes the keys and resolves the job a key is
	// scoped to.
	Store KeyStore
}

// KeyStore is the part of store.Service this service uses.
type KeyStore interface {
	ResolveJob(ctx context.Context, namespace, name string) (store.Job, error)
	CreateAPIKey(ctx context.Context, in store.CreateAPIKeyInput) (store.CreatedAPIKey, error)
	ListAPIKeys(ctx context.Context, f store.ListAPIKeysFilter) (store.APIKeyPage, error)
	RevokeAPIKey(ctx context.Context, prefix string, at time.Time) error
}

// validateDeps returns an error if any required Deps field is nil. The
// gate runs once at construction so handlers need no per-RPC nil-checks.
func (d Deps) validateDeps() error {
	if d.Logger == nil {
		return fmt.Errorf("api_keys: Deps.Logger is required")
	}
	if d.Config == nil {
		return fmt.Errorf("api_keys: Deps.Config is required")
	}
	if d.Store == nil {
		return fmt.Errorf("api_keys: Deps.Store is required")
	}
	return nil
}

// Service implements the api_keys Connect RPC service.
type Service struct {
	apikeysv1connect.UnimplementedAPIKeysServiceHandler
	deps Deps
}

// New creates a new api_keys service instance with the supplied Deps.
// Returns an error when validateDeps rejects a nil required field.
func New(deps Deps) (*Service, error) {
	if err := deps.validateDeps(); err != nil {
		return nil, err
	}
	return &Service{deps: deps}, nil
}

// Name returns the service name for logging and registry.
func (s *Service) Name() string {
	return "api_keys"
}

// RegisterV2 registers the service's Connect handlers on server
// (mountkit.RegistrarV2). The mount owns the server — its interceptor
// chain and the HTTP mux it is served on — so this only names the rpcs.
func (s *Service) RegisterV2(server *connect.Server) {
	apikeysv1connect.RegisterAPIKeysServiceHandler(server, s)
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
var _ = pb.File_services_apikeys_v1_apikeys_proto
