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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	extprocfilterv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/ext_proc/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/reliant-labs/forge/pkg/observe"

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

const (
	// DefaultReadyTimeout is how long the server waits for every job's first
	// assignment before declaring itself ready anyway (see Options.ReadyTimeout).
	DefaultReadyTimeout = 30 * time.Second
	// DefaultMaxConcurrentStreams bounds the ext_proc streams (in-flight
	// requests) one Envoy connection may hold. Envoy's connection pool opens
	// another connection when it reaches the limit, so it bounds per-connection
	// memory without capping throughput.
	DefaultMaxConcurrentStreams = 1024
	// MaxConcurrentStreamsLimit is the largest limit accepted.
	MaxConcurrentStreamsLimit = 65536
	// closeTimeout bounds Close: every Router flushes its last load report
	// concurrently under this one deadline.
	closeTimeout = 3 * time.Second
	// checkJobTimeout bounds the startup check of one job.
	checkJobTimeout = 10 * time.Second
	// firstResolveTimeout bounds the wait for the first address resolution
	// pass before readiness.
	firstResolveTimeout = 10 * time.Second
)

// ErrJobUnusable is returned by Start when a configured job does not exist or
// the API key may not read it: a configuration error no retry will fix, so
// the process exits instead of starting degraded.
var ErrJobUnusable = errors.New("extproc: configured job is unusable")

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

	// ReadyTimeout bounds how long readiness waits for every job's first
	// assignment. Past it the server is ready with the jobs it has, and each
	// job still waiting is logged as an error and shown by the
	// ranger_extproc_jobs_waiting gauge (its routes fall back meanwhile), so
	// one job that never gets an assignment cannot keep routing off for the
	// others. Zero means DefaultReadyTimeout; negative waits forever.
	ReadyTimeout time.Duration
	// CheckJob verifies at Start that a job exists and the key may read it;
	// an error wrapping ErrJobUnusable fails Start, any other error is logged
	// (the control plane may simply be unreachable: the Router retries). Nil
	// checks with JobsService.GetJobStatus against Ranger.Target.
	CheckJob func(ctx context.Context, namespace, name string) error

	// NewRouter builds a job's Router; cfg.HotPicker is already the job's
	// hot_picker. Nil uses routing.New with a rendezvous picker, so each key
	// keeps to one replica, except in load-replicated ranges (HotPicker).
	NewRouter func(cfg routing.Config) (Router, error)
	// Lookup resolves host names. Nil uses the system resolver.
	Lookup lookupFunc
	// CallerIdentity is where the caller of each stream is learned, to
	// enforce routes' allowed_callers. Empty means CallerIdentityNone, with
	// which a route that sets allowed_callers is refused.
	CallerIdentity CallerIdentity
	// ReadyGate, when set, must return nil before the server turns ready;
	// it is retried every second, with no deadline. With
	// CallerIdentityForwardedClientCert and no gate, New installs one that
	// waits for the Istio sidecar's readiness endpoint (IstioSidecarReadyURL),
	// so an extproc whose sidecar was never injected stays unready instead
	// of serving callers it cannot identify.
	ReadyGate func(ctx context.Context) error
}

// IstioSidecarReadyURL is the Istio sidecar's readiness endpoint, on the
// pod's loopback (Istio's default status port, 15021).
const IstioSidecarReadyURL = "http://127.0.0.1:15021/healthz/ready"

// sidecarProbeClient probes the sidecar's readiness endpoint.
var sidecarProbeClient = observe.NewHTTPClient(observe.HTTPClientOptions{Timeout: 2 * time.Second})

// istioSidecarReady is the default ReadyGate under forwarded-client-cert.
func istioSidecarReady(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, IstioSidecarReadyURL, nil)
	if err != nil {
		return err
	}
	resp, err := sidecarProbeClient.Do(req)
	if err != nil {
		return fmt.Errorf("no Istio sidecar answers at %s: %w", IstioSidecarReadyURL, err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("the Istio sidecar is not ready (%s answered %d)", IstioSidecarReadyURL, resp.StatusCode)
	}
	return nil
}

// Server is the Envoy ext_proc endpoint picker: the
// envoy.service.ext_proc.v3.ExternalProcessor service, gRPC health, and an
// HTTP admin listener.
//
//forge:contract
type Server struct {
	extprocv3.UnimplementedExternalProcessorServer

	log      *slog.Logger
	identity CallerIdentity
	jobs     []*job
	routers  []Router
	proc     *processor
	resolver *resolver
	health   *health.Server

	readyTimeout time.Duration
	checkJob     func(ctx context.Context, namespace, name string) error
	readyGate    func(ctx context.Context) error
	gateWaiting  atomic.Pointer[string] // why the ready gate holds readiness, nil once it passed

	refusedLogged sync.Map // identity refusal reasons already logged

	readyMu   sync.Mutex
	notReady  map[string]bool // jobs without an assignment yet
	allJobs   chan struct{}   // closed when every job has one
	ready     chan struct{}   // closed when the server declared itself ready
	isReady   bool            // ready was closed
	closeOnce sync.Once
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
	identity, err := ParseCallerIdentity(string(opts.CallerIdentity))
	if err != nil {
		return nil, fmt.Errorf("extproc: %w", err)
	}
	if identity == CallerIdentityNone {
		for _, rc := range opts.Routes.Routes {
			if rc.AllowedCallers != nil {
				return nil, fmt.Errorf("extproc: route %q sets allowed_callers, but no caller identity source is configured (--caller-identity), so it could not be enforced", rc.Name)
			}
		}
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
	if identity == CallerIdentityForwardedClientCert && opts.ReadyGate == nil {
		opts.ReadyGate = istioSidecarReady
	}
	// A named route's match applies since the Istio integration (it was
	// ignored before): say so once, for route tables written before.
	var matched []string
	for _, rc := range opts.Routes.Routes {
		if rc.Match != nil {
			matched = append(matched, rc.Name)
		}
	}
	if len(matched) > 0 {
		log.Warn("routes with a match: the match also applies when Envoy names the route (x-ranger-route); a named request it does not match is passed through unrouted",
			"routes", matched)
	}
	s := &Server{
		log:          log,
		identity:     identity,
		readyGate:    opts.ReadyGate,
		health:       health.NewServer(),
		readyTimeout: opts.ReadyTimeout,
		checkJob:     opts.CheckJob,
		notReady:     map[string]bool{},
		allJobs:      make(chan struct{}),
		ready:        make(chan struct{}),
	}
	if s.readyTimeout == 0 {
		s.readyTimeout = DefaultReadyTimeout
	}
	if s.checkJob == nil {
		s.checkJob = newJobChecker(opts.Ranger)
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
		cfg.HotPicker = routing.UniformRandom
		if jc.HotPicker == HotPickerRendezvous {
			cfg.HotPicker = rendezvousPicker
		}
		hotPicker := HotPickerRandom
		if jc.HotPicker == HotPickerRendezvous {
			hotPicker = HotPickerRendezvous
		}
		log.Info("job routing",
			"job", jc.Name, "picker", "rendezvous", "hot_picker", hotPicker, "effect", hotPickerEffect("rendezvous", hotPicker))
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

// Start checks every configured job, then begins following every job's
// assignment and resolving task addresses, in the background, until ctx
// ends. ctx must outlive the Server. A job that does not exist or that the
// key may not read fails Start with ErrJobUnusable.
func (s *Server) Start(ctx context.Context) error {
	var unusable []error
	for _, j := range s.jobs {
		ns, name, _ := parseJobName(j.name)
		cctx, cancel := context.WithTimeout(ctx, checkJobTimeout)
		err := s.checkJob(cctx, ns, name)
		cancel()
		switch {
		case errors.Is(err, ErrJobUnusable):
			unusable = append(unusable, fmt.Errorf("job %s: %w", j.name, err))
		case err != nil:
			s.log.WarnContext(ctx, "cannot check job at startup; following it anyway", "job", j.name, "error", err)
		}
	}
	if len(unusable) > 0 {
		return errors.Join(unusable...)
	}
	for _, j := range s.jobs {
		metrics.SetExtprocJobWaiting(j.name, true)
	}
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
	go s.becomeReady(ctx)
	return nil
}

// becomeReady declares the server ready once every job has an assignment,
// or ReadyTimeout has passed, and the task addresses those assignments name
// have been resolved once — otherwise the first requests for host-named
// tasks would all fall back.
func (s *Server) becomeReady(ctx context.Context) {
	var timeout <-chan time.Time
	if s.readyTimeout > 0 {
		t := time.NewTimer(s.readyTimeout)
		defer t.Stop()
		timeout = t.C
	}
	select {
	case <-s.allJobs:
	case <-timeout:
		for _, name := range s.waiting() {
			s.log.ErrorContext(ctx, "job still has no assignment; serving the other jobs, its routes fall back until it gets one",
				"job", name, "waited", s.readyTimeout)
		}
	case <-ctx.Done():
		return
	}
	rctx, cancel := context.WithTimeout(ctx, firstResolveTimeout)
	_ = s.resolver.waitPass(rctx)
	cancel()
	if s.readyGate != nil && !s.passGate(ctx) {
		return
	}
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	if ctx.Err() == nil && !s.isReady {
		s.isReady = true
		s.setReadiness(healthpb.HealthCheckResponse_SERVING)
		close(s.ready)
	}
}

// passGate retries the ready gate every second until it passes (true) or
// ctx ends (false), logging why it holds readiness every 30 seconds.
func (s *Server) passGate(ctx context.Context) bool {
	var lastLog time.Time
	for {
		err := s.readyGate(ctx)
		if err == nil {
			s.gateWaiting.Store(nil)
			return true
		}
		why := err.Error()
		s.gateWaiting.Store(&why)
		if time.Since(lastLog) >= 30*time.Second {
			s.log.ErrorContext(ctx, "not ready: the readiness gate holds", "error", err)
			lastLog = time.Now()
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(time.Second):
		}
	}
}

// identityRefused counts a stream whose caller identity was not accepted,
// and logs the first of each reason (a misdeployment refuses every stream).
func (s *Server) identityRefused(ctx context.Context, reason string) {
	metrics.RecordExtprocIdentityRefused(ctx, reason)
	if _, seen := s.refusedLogged.LoadOrStore(reason, true); seen {
		return
	}
	msg := "a caller's identity was not accepted; routes with allowed_callers refuse it (logged once per reason; see ranger_extproc_caller_identity_refused)"
	if reason == refusedNonLoopback {
		msg = "a stream did not come through extproc's own Istio sidecar, so its x-forwarded-client-cert is not trusted: is the sidecar injected, and is interception REDIRECT (TPROXY keeps the caller's address)? Routes with allowed_callers refuse such callers (logged once; see ranger_extproc_caller_identity_refused)"
	}
	s.log.WarnContext(ctx, msg, "reason", reason, "caller_identity", string(s.identity))
}

func (s *Server) jobReady(name string) {
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	if !s.notReady[name] {
		return
	}
	delete(s.notReady, name)
	metrics.SetExtprocJobWaiting(name, false)
	s.log.Info("job has an assignment", "job", name)
	if len(s.notReady) == 0 {
		close(s.allJobs)
	}
}

// Ready blocks until the server is ready (every job has an assignment, or
// Options.ReadyTimeout passed) or ctx ends.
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
	slices.Sort(out)
	return out
}

// Close stops following assignments and flushes the last load reports;
// routing keeps working on the last assignments, but Close is meant for
// shutdown. The Routers close concurrently under one deadline (closeTimeout),
// so many jobs do not add up their flush timeouts. Close is idempotent.
func (s *Server) Close() {
	s.closeOnce.Do(func() {
		var wg sync.WaitGroup
		for _, rt := range s.routers {
			wg.Add(1)
			go func() { defer wg.Done(); rt.Close() }()
		}
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(closeTimeout):
			s.log.Warn("routers did not close within the deadline; their last load reports may be lost", "timeout", closeTimeout)
		}
	})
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
// stalls requests; a FULL_DUPLEX_STREAMED body is echoed (bodyResponse).
// After an immediate response the stream is over.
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
	who, known, refused := s.identity.identify(ctx)
	if refused != "" {
		s.identityRefused(ctx, refused)
	}
	decided := false
	// Body send modes, from the protocol_config Envoy puts on the stream's
	// first message (absent from older Envoys, which then use no
	// streamed mode we must echo).
	var streamedRequestBody, streamedResponseBody bool
	for first := true; ; first = false {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) || status.Code(err) == codes.Canceled {
			return nil
		}
		if err != nil {
			return err
		}
		if first {
			pc := req.GetProtocolConfig()
			streamedRequestBody = streamedMode(pc.GetRequestBodyMode())
			streamedResponseBody = streamedMode(pc.GetResponseBodyMode())
		}
		var resp *extprocv3.ProcessingResponse
		switch r := req.GetRequest().(type) {
		case *extprocv3.ProcessingRequest_RequestHeaders:
			// Envoy sends one request_headers per stream (a stream is one
			// HTTP request). A second is not Envoy, and would let a direct
			// caller record load for many requests on one stream.
			if decided {
				return status.Error(codes.InvalidArgument, "extproc: one request_headers per stream")
			}
			decided = true
			if resp = s.proc.handleHeaders(ctx, routeName, r.RequestHeaders, req.GetMetadataContext(), who, known); resp == nil {
				return status.Error(codes.PermissionDenied, "extproc: the caller may not use this route")
			}
		case *extprocv3.ProcessingRequest_RequestBody:
			resp = &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_RequestBody{RequestBody: bodyResponse(r.RequestBody, streamedRequestBody)}}
		case *extprocv3.ProcessingRequest_RequestTrailers:
			resp = &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_RequestTrailers{RequestTrailers: &extprocv3.TrailersResponse{}}}
		case *extprocv3.ProcessingRequest_ResponseHeaders:
			resp = &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_ResponseHeaders{ResponseHeaders: &extprocv3.HeadersResponse{}}}
		case *extprocv3.ProcessingRequest_ResponseBody:
			resp = &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_ResponseBody{ResponseBody: bodyResponse(r.ResponseBody, streamedResponseBody)}}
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

// bodyResponse acknowledges a body chunk unchanged. In FULL_DUPLEX_STREAMED
// mode Envoy forwards only what the processor streams back, and treats an
// empty BodyResponse as a spurious message (a local 500, whatever
// failure_mode_allow says), so the chunk is echoed as a streamed_response
// with its end_of_stream. Istio's InferencePool programs this mode for the
// request and response bodies; in every other mode an empty response means
// "continue unchanged". The chunk is echoed as it arrives, never buffered.
func bodyResponse(b *extprocv3.HttpBody, streamed bool) *extprocv3.BodyResponse {
	if !streamed {
		return &extprocv3.BodyResponse{}
	}
	return &extprocv3.BodyResponse{Response: &extprocv3.CommonResponse{
		BodyMutation: &extprocv3.BodyMutation{Mutation: &extprocv3.BodyMutation_StreamedResponse{
			StreamedResponse: &extprocv3.StreamedBodyResponse{
				Body: b.GetBody(), EndOfStream: b.GetEndOfStream(),
				EndOfStreamWithoutMessage: b.GetEndOfStreamWithoutMessage(),
			},
		}},
	}}
}

// streamedMode reports whether a body send mode expects every body message
// answered with a streamed_response: FULL_DUPLEX_STREAMED, and GRPC (one
// de-framed gRPC message per body message; still not implemented in Envoy
// 1.40, but it has the same contract, so a message echoed one for one,
// including a half-close without a message, is correct when it arrives).
// In every other mode an empty BodyResponse means "continue unchanged".
// When trailers end the body, the last chunk arrives without end_of_stream
// and the trailers message follows; echoing the chunk as it came is right
// there too.
func streamedMode(m extprocfilterv3.ProcessingMode_BodySendMode) bool {
	return m == extprocfilterv3.ProcessingMode_FULL_DUPLEX_STREAMED || m == extprocfilterv3.ProcessingMode_GRPC
}

// Listeners are where Run serves.
type Listeners struct {
	// GRPC serves ext_proc and health. Required.
	GRPC net.Listener
	// Admin serves /healthz, /readyz, /metrics and /debug/pprof; nil serves
	// no admin listener.
	Admin net.Listener
	// TLS, when set, makes GRPC serve TLS instead of plaintext HTTP/2; with
	// ClientCAs and RequireAndVerifyClientCert it is mutual TLS.
	TLS *tls.Config
	// Metrics is served at /metrics on Admin when set.
	Metrics http.Handler
	// Pprof serves /debug/pprof on Admin. Off by default: profiles reveal
	// memory contents, and the admin port is often reachable on the pod IP.
	Pprof bool
	// MaxConcurrentStreams bounds the streams one Envoy connection may hold;
	// zero means DefaultMaxConcurrentStreams.
	MaxConcurrentStreams uint32
}

// Run starts the server and serves until ctx ends, then stops gracefully:
// readiness goes NOT_SERVING first, in-flight streams get
// gracefulStopTimeout to finish, and the Routers are closed.
func (s *Server) Run(ctx context.Context, l Listeners) error {
	if l.GRPC == nil {
		return errors.New("extproc: Listeners.GRPC is required")
	}
	maxStreams := l.MaxConcurrentStreams
	switch {
	case maxStreams == 0:
		maxStreams = DefaultMaxConcurrentStreams
	case maxStreams > MaxConcurrentStreamsLimit:
		return fmt.Errorf("extproc: max concurrent streams %d exceeds %d", maxStreams, MaxConcurrentStreamsLimit)
	}
	if err := s.Start(ctx); err != nil {
		return err
	}
	defer s.Close()

	opts := []grpc.ServerOption{
		grpc.MaxConcurrentStreams(maxStreams),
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
		admin = &http.Server{Handler: s.adminHandler(l.Metrics, l.Pprof), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := admin.Serve(l.Admin); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errc <- err
			}
		}()
	}
	s.log.InfoContext(ctx, "ext_proc server listening", "grpc", l.GRPC.Addr().String(), "tls", l.TLS != nil,
		"mtls", l.TLS != nil && l.TLS.ClientAuth == tls.RequireAndVerifyClientCert, "max_concurrent_streams", maxStreams)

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

// adminHandler serves the probes, metrics and, when enabled, pprof (which
// reveals memory contents: keep the admin port inside the pod network).
func (s *Server) adminHandler(metricsHandler http.Handler, withPprof bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		s.readyMu.Lock()
		ready := s.isReady
		s.readyMu.Unlock()
		w8 := s.waiting()
		gate := s.gateWaiting.Load()
		switch {
		case !ready && gate != nil:
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "waiting: "+*gate+"\n")
		case !ready:
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "waiting for an assignment: "+strings.Join(w8, ", ")+"\n")
		case len(w8) > 0:
			_, _ = io.WriteString(w, "ok (degraded; waiting for an assignment: "+strings.Join(w8, ", ")+")\n")
		default:
			_, _ = io.WriteString(w, "ok\n")
		}
	})
	if metricsHandler != nil {
		mux.Handle("GET /metrics", metricsHandler)
	}
	if withPprof {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	return mux
}
