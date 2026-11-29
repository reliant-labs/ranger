package extproc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"strings"
	"sync"
	"time"

	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/routing"
)

// Health service names the endpoint-picker protocol asks for, besides the
// ext_proc service's own name.
const (
	HealthLiveness  = "liveness"
	HealthReadiness = "readiness"
)

// gracefulStopTimeout bounds how long Run waits for in-flight streams (one
// per HTTP request Envoy is proxying) before closing them.
const gracefulStopTimeout = 10 * time.Second

// Router is what the server needs of a routing.Router; tests substitute a
// fake.
type Router interface {
	keyRouter
	Start(ctx context.Context) error
	Ready(ctx context.Context) error
	Close()
	OnChange(fn func(old, cur *keyspace.Assignment)) (cancel func())
}

// Options configures a Server.
type Options struct {
	// Routes is the validated route table.
	Routes *File
	// Ranger is the connection to the control plane shared by every job's
	// Router; its Job and Prehashed fields are set per job.
	Ranger rangerclient.Config
	// ResolveInterval is how often task host names are re-resolved.
	ResolveInterval time.Duration
	// ReporterID names this process among a job's load reporters; empty
	// means the hostname (a pod's name).
	ReporterID string
	// Logger receives operational logs. Nil uses slog.Default().
	Logger *slog.Logger

	// NewRouter builds a job's Router. Nil uses routing.New with a
	// rendezvous picker, so each key keeps to one replica.
	NewRouter func(cfg routing.Config) (Router, error)
	// Lookup resolves host names. Nil uses the system resolver.
	Lookup lookupFunc
}

// Server is the Envoy ext_proc endpoint picker: the
// envoy.service.ext_proc.v3.ExternalProcessor service, gRPC health, and an
// HTTP admin listener.
//
//forge:contract
type Server struct {
	extprocv3.UnimplementedExternalProcessorServer

	log      *slog.Logger
	jobs     []*job
	routers  []Router
	proc     *processor
	resolver *resolver
	health   *health.Server

	readyMu  sync.Mutex
	notReady map[string]bool // jobs without an assignment yet
	ready    chan struct{}   // closed when every job has one
}

// New builds a Server from opts. It does not touch the network; Run (or
// Start) does.
func New(opts Options) (*Server, error) {
	if opts.Routes == nil {
		return nil, errors.New("extproc: Options.Routes is required")
	}
	if err := opts.Routes.Validate(); err != nil {
		return nil, fmt.Errorf("extproc: %w", err)
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	newRouter := opts.NewRouter
	if newRouter == nil {
		newRouter = func(cfg routing.Config) (Router, error) {
			cfg.Picker = rendezvousPicker
			return routing.New(cfg)
		}
	}
	s := &Server{
		log:      log,
		health:   health.NewServer(),
		notReady: map[string]bool{},
		ready:    make(chan struct{}),
	}
	// A job reports load (the router load source) when any of its routes
	// records load; that needs a proxy-role key.
	recordsLoad := map[string]bool{}
	for _, rc := range opts.Routes.Routes {
		if rc.RecordLoad == nil || *rc.RecordLoad {
			recordsLoad[rc.Job] = true
		}
	}
	byName := map[string]*job{}
	for _, jc := range opts.Routes.Jobs {
		ns, name, _ := parseJobName(jc.Name) // validated
		cfg := routing.Config{Config: opts.Ranger, ReportLoad: recordsLoad[jc.Name], ReporterID: opts.ReporterID}
		cfg.Job = rangerclient.Job{Namespace: ns, Name: name}
		cfg.Prehashed = jc.Prehashed
		if cfg.Logger == nil {
			cfg.Logger = log // the Router labels its own lines with the job
		}
		rt, err := newRouter(cfg)
		if err != nil {
			return nil, fmt.Errorf("extproc: job %s: %w", jc.Name, err)
		}
		j := &job{name: jc.Name, prehashed: jc.Prehashed, router: rt}
		if lr, ok := rt.(loadRecorder); ok && cfg.ReportLoad {
			j.load = lr
		}
		byName[jc.Name] = j
		s.jobs = append(s.jobs, j)
		s.routers = append(s.routers, rt)
		s.notReady[jc.Name] = true
	}
	s.resolver = newResolver(opts.Lookup, s.taskAddresses, opts.ResolveInterval, log)
	routes := make([]*route, 0, len(opts.Routes.Routes))
	for _, rc := range opts.Routes.Routes {
		routes = append(routes, compileRoute(rc, byName[rc.Job]))
	}
	s.proc = newProcessor(routes, s.resolver.resolve)

	s.health.SetServingStatus(HealthLiveness, healthpb.HealthCheckResponse_SERVING)
	s.setReadiness(healthpb.HealthCheckResponse_NOT_SERVING)
	return s, nil
}

// taskAddresses lists every task address of every job's current assignment.
func (s *Server) taskAddresses() []string {
	var out []string
	for _, rt := range s.routers {
		if a, ok := rt.(interface{ Assignment() *keyspace.Assignment }); ok {
			if as := a.Assignment(); as != nil {
				for _, t := range as.Tasks {
					out = append(out, t.Address)
				}
			}
		}
	}
	return out
}

func (s *Server) setReadiness(st healthpb.HealthCheckResponse_ServingStatus) {
	s.health.SetServingStatus(HealthReadiness, st)
	s.health.SetServingStatus(extprocv3.ExternalProcessor_ServiceDesc.ServiceName, st)
	s.health.SetServingStatus("", st)
}

// Start begins following every job's assignment and resolving task
// addresses, in the background, until ctx ends. ctx must outlive the Server.
func (s *Server) Start(ctx context.Context) error {
	for i, rt := range s.routers {
		name := s.jobs[i].name
		rt.OnChange(func(_, _ *keyspace.Assignment) { s.resolver.trigger() })
		if err := rt.Start(ctx); err != nil {
			return fmt.Errorf("extproc: start router of job %s: %w", name, err)
		}
		go func() {
			if rt.Ready(ctx) == nil {
				s.jobReady(name)
			}
		}()
	}
	go s.resolver.run(ctx)
	return nil
}

func (s *Server) jobReady(name string) {
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	if !s.notReady[name] {
		return
	}
	delete(s.notReady, name)
	s.log.Info("job has an assignment", "job", name)
	if len(s.notReady) == 0 {
		s.setReadiness(healthpb.HealthCheckResponse_SERVING)
		close(s.ready)
	}
}

// Ready blocks until every job has an assignment or ctx ends.
func (s *Server) Ready(ctx context.Context) error {
	select {
	case <-s.ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// waiting lists the jobs without an assignment yet.
func (s *Server) waiting() []string {
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	out := make([]string, 0, len(s.notReady))
	for n := range s.notReady {
		out = append(out, n)
	}
	return out
}

// Close stops following assignments; routing keeps working on the last
// ones, but Close is meant for shutdown.
func (s *Server) Close() {
	for _, rt := range s.routers {
		rt.Close()
	}
}

// Register registers the ext_proc and health services on g.
func (s *Server) Register(g *grpc.Server) {
	extprocv3.RegisterExternalProcessorServer(g, s)
	healthpb.RegisterHealthServer(g, s.health)
}

// Process is one ext_proc stream: one HTTP request Envoy is proxying. Envoy
// sends a message per configured phase and expects exactly one response to
// each, in order. Only request_headers carries a decision; any other phase
// Envoy is configured to send (a body for a later key source, response
// headers) is acknowledged unchanged, so a broader processing_mode never
// stalls requests. After an immediate response the stream is over.
func (s *Server) Process(stream extprocv3.ExternalProcessor_ProcessServer) error {
	ctx := stream.Context()
	metrics.AddExtprocStreams(ctx, 1)
	defer metrics.AddExtprocStreams(ctx, -1)
	var routeName string
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get(RouteMetadata); len(v) > 0 {
			routeName = v[0]
		}
	}
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) || status.Code(err) == codes.Canceled {
			return nil
		}
		if err != nil {
			return err
		}
		var resp *extprocv3.ProcessingResponse
		switch r := req.GetRequest().(type) {
		case *extprocv3.ProcessingRequest_RequestHeaders:
			resp = s.proc.handleHeaders(ctx, routeName, r.RequestHeaders, req.GetMetadataContext())
		case *extprocv3.ProcessingRequest_RequestBody:
			resp = &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_RequestBody{RequestBody: &extprocv3.BodyResponse{}}}
		case *extprocv3.ProcessingRequest_RequestTrailers:
			resp = &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_RequestTrailers{RequestTrailers: &extprocv3.TrailersResponse{}}}
		case *extprocv3.ProcessingRequest_ResponseHeaders:
			resp = &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_ResponseHeaders{ResponseHeaders: &extprocv3.HeadersResponse{}}}
		case *extprocv3.ProcessingRequest_ResponseBody:
			resp = &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_ResponseBody{ResponseBody: &extprocv3.BodyResponse{}}}
		case *extprocv3.ProcessingRequest_ResponseTrailers:
			resp = &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_ResponseTrailers{ResponseTrailers: &extprocv3.TrailersResponse{}}}
		default:
			return status.Errorf(codes.InvalidArgument, "extproc: unsupported processing request %T", r)
		}
		if req.GetObservabilityMode() {
			continue // Envoy ignores responses in observability mode
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
		if _, done := resp.GetResponse().(*extprocv3.ProcessingResponse_ImmediateResponse); done {
			return nil
		}
	}
}

// Listeners are where Run serves.
type Listeners struct {
	// GRPC serves ext_proc and health. Required.
	GRPC net.Listener
	// Admin serves /healthz, /readyz, /metrics and /debug/pprof; nil serves
	// no admin listener.
	Admin net.Listener
	// TLS, when set, makes GRPC serve TLS instead of plaintext HTTP/2.
	TLS *tls.Config
	// Metrics is served at /metrics on Admin when set.
	Metrics http.Handler
}

// Run starts the server and serves until ctx ends, then stops gracefully:
// readiness goes NOT_SERVING first, in-flight streams get
// gracefulStopTimeout to finish, and the Routers are closed.
func (s *Server) Run(ctx context.Context, l Listeners) error {
	if l.GRPC == nil {
		return errors.New("extproc: Listeners.GRPC is required")
	}
	if err := s.Start(ctx); err != nil {
		return err
	}
	defer s.Close()

	opts := []grpc.ServerOption{
		// Envoy keeps one long-lived HTTP/2 connection per worker and opens
		// a stream per request; let it ping idle connections.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
		grpc.MaxRecvMsgSize(4 << 20),
	}
	if l.TLS != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(l.TLS)))
	}
	g := grpc.NewServer(opts...)
	s.Register(g)

	errc := make(chan error, 2)
	go func() { errc <- g.Serve(l.GRPC) }()
	var admin *http.Server
	if l.Admin != nil {
		admin = &http.Server{Handler: s.adminHandler(l.Metrics), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := admin.Serve(l.Admin); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errc <- err
			}
		}()
	}
	s.log.InfoContext(ctx, "ext_proc server listening", "grpc", l.GRPC.Addr().String(), "tls", l.TLS != nil)

	var err error
	select {
	case <-ctx.Done():
	case err = <-errc:
	}
	s.setReadiness(healthpb.HealthCheckResponse_NOT_SERVING)
	stopped := make(chan struct{})
	go func() { g.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(gracefulStopTimeout):
		g.Stop()
	}
	if admin != nil {
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = admin.Shutdown(sctx)
		cancel()
	}
	return err
}

// adminHandler serves the probes, metrics and pprof. Do not expose it
// outside the pod: pprof reveals memory contents.
func (s *Server) adminHandler(metricsHandler http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if w8 := s.waiting(); len(w8) > 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "waiting for an assignment: "+strings.Join(w8, ", ")+"\n")
			return
		}
		_, _ = io.WriteString(w, "ok\n")
	})
	if metricsHandler != nil {
		mux.Handle("GET /metrics", metricsHandler)
	}
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}
