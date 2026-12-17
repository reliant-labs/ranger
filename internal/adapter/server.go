// Package adapter is `ranger adapter`: a local process that runs Ranger's Go
// Router and/or Rangelet on behalf of an application in any language and
// exposes them over a local gRPC API, ranger.adapter.v1 (gRPC, gRPC-Web and
// Connect, served by connect-go over HTTP/2 cleartext on a unix socket).
// Design: docs/design/adapter.md; user guide: docs/adapter.md.
//
// Two modes:
//
//   - router: a routing.Router follows the job's assignment; RouterService
//     routes keys (Route, RouteBatch), streams the routing table
//     (WatchAssignment) so clients can route in process, and reports load to
//     the router load source (RecordLoad, with Config.ReportLoad).
//   - rangelet: the application is a task of the job. A rangelet.Rangelet
//     registers (when the application calls Start, or at once with
//     Config.AutoStart), heartbeats and follows the assignment;
//     RangeletService answers Owns, keeps handles, streams ownership changes,
//     records load and drains. RouterService is served too, so a server can
//     forward a misrouted request without a second adapter.
//
// Lifecycle of Run: the API listeners serve at once, answering UNAVAILABLE
// ("adapter starting") until the job has been read (its hash function decides
// whether raw keys are valid); a key that cannot read the job ends Run. Then
// the Router starts, and the Rangelet when asked. On ctx's end (SIGTERM) a
// started Rangelet runs the drain sequence shared with `ranger sidecar`
// (internal/drain: Drain, wait until nothing is owned, linger) and
// deregisters, while the API keeps answering, so the application keeps
// serving and checking ownership during the handoff. RangeletService.Drain
// joins the same drain. The API stops last.
//
// A Rangelet superseded by a newer process under its task ID owns nothing;
// Run returns an error wrapping rangelet.ErrSuperseded at once, without
// draining or deregistering, like the SDK and the sidecar.
//
// Fail static, like the SDKs: answers come from the last assignment received
// for as long as the process lives (LEASED ownership excepted: a lease lapses
// when it cannot be renewed).
//
//forge:not-a-component: built only by the `ranger adapter` command, never by the server root
package adapter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/reliant-labs/ranger/gen/ranger/adapter/v1/adapterv1connect"
	"github.com/reliant-labs/ranger/internal/drain"
	"github.com/reliant-labs/ranger/internal/jobinfo"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/routing"
)

// Mode is what the adapter does for its application.
type Mode string

// Modes.
const (
	// ModeRouter routes keys: RouterService.
	ModeRouter Mode = "router"
	// ModeRangelet makes the application a task of the job: RangeletService
	// and RouterService.
	ModeRangelet Mode = "rangelet"
)

// Pickers.
const (
	PickerRendezvous = "rendezvous"
	PickerRandom     = "random"
)

const (
	// DefaultMaxWatchers bounds each kind of stream.
	DefaultMaxWatchers = 64
	// MaxReadBytes bounds one request message.
	MaxReadBytes = 4 << 20
	// stopTimeout bounds the API listeners' graceful stop.
	stopTimeout = 5 * time.Second
)

// Config configures an Adapter. The zero value of every optional field is
// documented on the field.
type Config struct {
	// Mode is ModeRouter or ModeRangelet. Required.
	Mode Mode
	// Ranger is the connection to the control plane and the job. Target and
	// Job.Name are required. Prehashed is ignored: the adapter reads the
	// job's hash function itself.
	Ranger rangerclient.Config

	// Picker chooses among a range's replicas: PickerRendezvous (empty) or
	// PickerRandom.
	Picker string
	// HotPicker chooses among the replicas of a load-replicated range
	// (routing.LoadReplicated): PickerRandom (empty) or PickerRendezvous.
	// Other ranges use Picker.
	HotPicker string
	// ReportLoad makes RouterService.RecordLoad report to the router load
	// source (router mode; needs a proxy-role key).
	ReportLoad bool
	// ReporterID names this process among the job's load reporters; empty
	// means the hostname.
	ReporterID string

	// TaskID, Address, Capacity, Zone and Labels describe the task
	// (rangelet mode; TaskID and Address are required there).
	TaskID   string
	Address  string
	Capacity float64
	Zone     string
	Labels   map[string]string
	// AutoStart registers the task at once instead of on Start.
	AutoStart bool
	// DrainTimeout bounds the wait for the ranges to move away on shutdown
	// or Drain; zero skips the wait and the linger.
	DrainTimeout time.Duration
	// Linger keeps the registration this long after the ranges moved away.
	Linger time.Duration

	// HandleTTL and MaxHandles bound the handle table; zero means
	// DefaultHandleTTL and DefaultMaxHandles.
	HandleTTL  time.Duration
	MaxHandles int
	// MaxWatchers bounds the open streams of each kind; zero means
	// DefaultMaxWatchers.
	MaxWatchers int

	// JobInfo reads the job's hash function. Nil reads it with
	// JobsService.GetJobStatus (jobinfo.New). The seam tests use.
	JobInfo jobinfo.Fetch
}

func (c *Config) validate() error {
	switch {
	case c.Mode != ModeRouter && c.Mode != ModeRangelet:
		return fmt.Errorf("adapter: mode %q: want %q or %q", c.Mode, ModeRouter, ModeRangelet)
	case c.Picker != "" && c.Picker != PickerRendezvous && c.Picker != PickerRandom:
		return fmt.Errorf("adapter: picker %q: want %q or %q", c.Picker, PickerRendezvous, PickerRandom)
	case c.HotPicker != "" && c.HotPicker != PickerRendezvous && c.HotPicker != PickerRandom:
		return fmt.Errorf("adapter: hot picker %q: want %q or %q", c.HotPicker, PickerRandom, PickerRendezvous)
	case c.Mode == ModeRangelet && c.ReportLoad:
		return errors.New("adapter: --report-load is for router mode; a rangelet reports its load with its heartbeats")
	case c.Mode == ModeRangelet && c.TaskID == "":
		return errors.New("adapter: rangelet mode needs a task ID")
	case c.Mode == ModeRangelet && c.Address == "":
		return errors.New("adapter: rangelet mode needs the address clients reach the app at")
	case c.DrainTimeout < 0, c.Linger < 0, c.HandleTTL < 0:
		return errors.New("adapter: durations must not be negative")
	case c.MaxHandles < 0, c.MaxWatchers < 0:
		return errors.New("adapter: limits must not be negative")
	}
	if c.Picker == "" {
		c.Picker = PickerRendezvous
	}
	if c.HotPicker == "" {
		c.HotPicker = PickerRandom
	}
	if c.MaxWatchers == 0 {
		c.MaxWatchers = DefaultMaxWatchers
	}
	return c.Ranger.Validate()
}

// Adapter serves ranger.adapter.v1 for one job. Create it with New, then Run
// it (or mount Handler and call Start for tests).
//
//forge:contract
type Adapter struct {
	cfg         Config
	log         *slog.Logger
	label       string
	incarnation string
	handler     http.Handler

	core      atomic.Pointer[core]
	coreReady chan struct{} // closed once core is set
	closing   chan struct{} // closed when the API stops: streams end
	closeOnce sync.Once
	runCtx    context.Context // outlives Run's ctx; the Rangelet's lifetime

	// Rangelet lifecycle: started and draining change only under lifeMu, so
	// a Start racing a Drain either registers before the drain or is refused.
	lifeMu     sync.Mutex
	started    atomic.Bool
	registered atomic.Bool
	draining   atomic.Bool
	drainOnce  sync.Once
	drainDone  chan struct{}

	assignmentWatchers atomic.Int64
	ownershipWatchers  atomic.Int64
}

// core is what exists once the job has been read.
type core struct {
	prehashed bool
	router    *routing.Router
	sl        *rangelet.Rangelet // nil in router mode
	handles   *handleTable
	tables    tableCache
}

// New validates cfg and returns an Adapter. It does not touch the network.
func New(cfg Config, log *slog.Logger) (*Adapter, error) {
	if log == nil {
		log = slog.Default()
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	var inc [8]byte
	if _, err := rand.Read(inc[:]); err != nil {
		return nil, fmt.Errorf("adapter: incarnation: %w", err)
	}
	a := &Adapter{
		cfg:         cfg,
		log:         log,
		label:       jobinfo.Label(cfg.Ranger.Job.Namespace, cfg.Ranger.Job.Name),
		incarnation: hex.EncodeToString(inc[:]),
		coreReady:   make(chan struct{}),
		closing:     make(chan struct{}),
		drainDone:   make(chan struct{}),
		runCtx:      context.Background(),
	}
	srv := connect.NewServer(a.intercept)
	adapterv1connect.RegisterRouterServiceHandler(srv, &routerService{a: a})
	if cfg.Mode == ModeRangelet {
		adapterv1connect.RegisterRangeletServiceHandler(srv, &rangeletService{a: a})
	}
	mux := http.NewServeMux()
	// Responses are never compressed: on a local socket gzip only costs CPU,
	// and with it on, grpcio clients (which accept gzip by default) saw about
	// one response in 10^4 arrive as undecoded gzip bytes. Compressed requests
	// are still accepted.
	connecthttp.Mount(mux, srv, connecthttp.WithReadMaxBytes(MaxReadBytes), connecthttp.WithCompressMinBytes(math.MaxInt))
	a.handler = mux
	return a, nil
}

// Handler serves the API (gRPC, gRPC-Web and Connect).
func (a *Adapter) Handler() http.Handler { return a.handler }

// Incarnation is random per Adapter: it tells a client its adapter restarted.
func (a *Adapter) Incarnation() string { return a.incarnation }

// intercept answers UNAVAILABLE until the job has been read (GetStatus
// excepted: it reports "not ready"), and counts every call.
func (a *Adapter) intercept(next connect.ServerFunc) connect.ServerFunc {
	return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
		method := strings.TrimPrefix(spec.Procedure, "/ranger.adapter.v1.")
		var err error
		if a.core.Load() == nil && !strings.HasSuffix(method, "/GetStatus") {
			err = connect.NewError(connect.CodeUnavailable, "adapter starting: the job has not been read yet")
		} else {
			err = next(ctx, spec, stream)
		}
		code := "ok"
		if err != nil {
			code = connect.CodeOf(err).String()
		}
		metrics.RecordAdapterRequest(ctx, method, code)
		return err
	}
}

// Listeners are where Run serves.
type Listeners struct {
	// API serve ranger.adapter.v1 (the unix socket, and the opt-in TCP
	// listener). Run closes them.
	API []net.Listener
	// Loopback are TCP API listeners bound to loopback; Run serves the same
	// API on them behind LoopbackHostsOnly, so a browser cannot reach the
	// adapter by DNS rebinding. Leave a TCP listener that was opened with
	// --listen-tcp-allow-remote in API. Run closes them.
	Loopback []net.Listener
	// Admin serves /healthz, /readyz and /metrics; nil serves none. Run
	// closes it.
	Admin net.Listener
	// Metrics is served at /metrics on Admin when set.
	Metrics http.Handler
}

// Run serves until ctx ends (then drains, see the package comment), the job
// cannot be read with the configured key, or the Rangelet is superseded.
func (a *Adapter) Run(ctx context.Context, l Listeners) error {
	a.runCtx = context.WithoutCancel(ctx)
	var servers []*http.Server
	serve := func(lis net.Listener, h http.Handler, what string) {
		var p http.Protocols
		p.SetHTTP1(true)
		p.SetUnencryptedHTTP2(true)
		s := &http.Server{Handler: h, Protocols: &p, ReadHeaderTimeout: 5 * time.Second}
		servers = append(servers, s)
		go func() {
			if err := s.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
				a.log.ErrorContext(ctx, what+" listener stopped", "addr", lis.Addr().String(), "err", err)
			}
		}()
		a.log.InfoContext(ctx, what+" listener up", "addr", lis.Addr().String())
	}
	for _, lis := range l.API {
		serve(lis, a.handler, "api")
	}
	for _, lis := range l.Loopback {
		serve(lis, LoopbackHostsOnly(a.handler), "api")
	}
	if l.Admin != nil {
		serve(l.Admin, a.adminHandler(l.Metrics), "admin")
	}
	defer func() {
		a.stopStreams()
		sctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
		defer cancel()
		for _, s := range servers {
			if err := s.Shutdown(sctx); err != nil {
				_ = s.Close()
			}
		}
	}()

	if err := a.Start(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	c := a.core.Load()
	defer c.router.Close()

	var slDone <-chan struct{}
	if c.sl != nil {
		slDone = c.sl.Done()
	}
	select {
	case <-ctx.Done():
	case <-slDone:
		if err := c.sl.Err(); err != nil {
			a.draining.Store(true)
			cctx, cancel := context.WithTimeout(a.runCtx, drain.CloseTimeout)
			defer cancel()
			_ = c.sl.Close(cctx) // superseded: no drain, no deregistration
			return fmt.Errorf("adapter: task %q: %w", a.cfg.TaskID, err)
		}
		return errors.New("adapter: rangelet stopped unexpectedly")
	}
	a.log.InfoContext(ctx, "shutdown requested")
	if c.sl != nil {
		<-a.startDrain()
		drain.Deregister(a.runCtx, c.sl, a.log)
	}
	return nil
}

// Start reads the job (retrying until it can, or failing on a key that
// cannot read it), builds and starts the Router, and with AutoStart
// registers the task. Run calls it; tests that mount Handler call it
// directly. The Router and Rangelet outlive ctx (a drain needs them); stop
// them with Close.
func (a *Adapter) Start(ctx context.Context) error {
	fetch := a.cfg.JobInfo
	if fetch == nil {
		fetch = jobinfo.New(jobinfo.Source{
			Target: a.cfg.Ranger.Target, APIKey: a.cfg.Ranger.APIKey,
			Namespace: a.cfg.Ranger.Job.Namespace, Name: a.cfg.Ranger.Job.Name, HTTPClient: a.cfg.Ranger.HTTPClient,
		})
	}
	info, err := jobinfo.Wait(ctx, fetch, a.cfg.Ranger.Backoff, a.label, "cannot read the job yet; the API answers UNAVAILABLE until it can", a.log)
	if err != nil {
		return fmt.Errorf("adapter: read job %s: %w", a.label, err)
	}
	c, err := a.build(info)
	if err != nil {
		return err
	}
	if err := c.router.Start(context.WithoutCancel(ctx)); err != nil {
		return fmt.Errorf("adapter: start router: %w", err)
	}
	a.log.InfoContext(ctx, "routing pickers", "job", a.label, "picker", a.cfg.Picker, "hot_picker", a.cfg.HotPicker,
		"effect", pickerEffect(a.cfg.Picker, a.cfg.HotPicker))
	a.core.Store(c)
	close(a.coreReady)
	a.log.InfoContext(ctx, "serving", "mode", a.cfg.Mode, "job", a.label, "prehashed", info.Prehashed, "leased", info.Leased)
	if a.cfg.AutoStart && c.sl != nil {
		if err := a.startRangelet(); err != nil {
			return err
		}
	}
	return nil
}

// pickerEffect says in words what the pickers do, for the startup log.
func pickerEffect(picker, hotPicker string) string {
	switch {
	case picker == hotPicker:
		return "every range uses " + picker + " routing"
	case picker == PickerRendezvous:
		return "load-replicated ranges are spread per request; others keep key affinity"
	default:
		return "load-replicated ranges keep key affinity; others are spread per request"
	}
}

// build creates the Router (and Rangelet) for the job.
func (a *Adapter) build(info jobinfo.Info) (*core, error) {
	rc := a.cfg.Ranger
	rc.Prehashed = info.Prehashed
	if rc.Logger == nil {
		rc.Logger = a.log
	}
	rcfg := routing.Config{Config: rc, ReportLoad: a.cfg.ReportLoad, ReporterID: a.cfg.ReporterID}
	if a.cfg.Picker == PickerRendezvous {
		rcfg.Picker = routing.Rendezvous
	}
	// Explicit, not nil: a nil HotPicker would follow Picker.
	rcfg.HotPicker = routing.UniformRandom
	if a.cfg.HotPicker == PickerRendezvous {
		rcfg.HotPicker = routing.Rendezvous
	}
	router, err := routing.New(rcfg)
	if err != nil {
		return nil, fmt.Errorf("adapter: %w", err)
	}
	c := &core{prehashed: info.Prehashed, router: router}
	if a.cfg.Mode == ModeRangelet {
		c.sl, err = rangelet.New(rangelet.Config{
			Config: rc, TaskID: a.cfg.TaskID, Address: a.cfg.Address,
			Capacity: a.cfg.Capacity, Zone: a.cfg.Zone, Labels: a.cfg.Labels,
		})
		if err != nil {
			return nil, fmt.Errorf("adapter: %w", err)
		}
		c.handles = newHandleTable(a.cfg.HandleTTL, a.cfg.MaxHandles)
	}
	return c, nil
}

// startRangelet registers the task: idempotent, refused once draining.
func (a *Adapter) startRangelet() error {
	a.lifeMu.Lock()
	defer a.lifeMu.Unlock()
	switch {
	case a.started.Load():
		return nil
	case a.draining.Load():
		return connect.NewError(connect.CodeFailedPrecondition, "the task is draining; it cannot start again")
	}
	c := a.core.Load()
	// The Rangelet outlives Run's ctx: the drain needs its heartbeats and its
	// assignment stream.
	if err := c.sl.Start(a.runCtx); err != nil {
		return connect.Errorf(connect.CodeInternal, "start rangelet: %v", err)
	}
	a.started.Store(true)
	go func() {
		if c.sl.Registered(a.runCtx) == nil {
			a.registered.Store(true)
			a.log.Info("registered with ranger", "task", a.cfg.TaskID, "address", a.cfg.Address)
		}
	}()
	return nil
}

// startDrain begins the shared drain (once) and returns a channel closed
// when it is over. Readiness fails at once; a task never started has nothing
// to drain.
func (a *Adapter) startDrain() <-chan struct{} {
	a.drainOnce.Do(func() {
		a.lifeMu.Lock()
		a.draining.Store(true)
		started := a.started.Load()
		a.lifeMu.Unlock()
		go func() {
			defer close(a.drainDone)
			if !started {
				return
			}
			ctx, cancel := context.WithTimeout(a.runCtx, a.cfg.DrainTimeout+a.cfg.Linger+drain.CloseTimeout)
			defer cancel()
			drain.Run(ctx, a.core.Load().sl, a.cfg.DrainTimeout, a.cfg.Linger, a.log.With("task", a.cfg.TaskID))
		}()
	})
	return a.drainDone
}

// stopStreams ends every open stream; the API is about to stop.
func (a *Adapter) stopStreams() { a.closeOnce.Do(func() { close(a.closing) }) }

// Close stops the Router and Rangelet without draining (tests; Run stops
// them itself) and ends the streams.
func (a *Adapter) Close(ctx context.Context) {
	a.stopStreams()
	if c := a.core.Load(); c != nil {
		c.router.Close()
		if c.sl != nil {
			_ = c.sl.Close(ctx)
		}
	}
}

// notReady returns why /readyz must fail, or "" when the adapter can serve
// its role.
func (a *Adapter) notReady() string {
	c := a.core.Load()
	switch {
	case c == nil:
		return "the job has not been read yet"
	case c.router.Generation() == 0:
		return "no assignment yet"
	case c.sl == nil:
		return ""
	case a.draining.Load():
		return "draining"
	case !a.started.Load():
		return "the application has not called Start"
	case !a.registered.Load():
		return "not registered with ranger"
	case c.sl.Generation() == 0:
		return "no assignment yet"
	}
	return ""
}

func (a *Adapter) adminHandler(metricsHandler http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if why := a.notReady(); why != "" {
			http.Error(w, why, http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "ok\n")
	})
	if metricsHandler != nil {
		mux.Handle("GET /metrics", metricsHandler)
	}
	return mux
}

// waitCore blocks until the job has been read.
func (a *Adapter) waitCore(ctx context.Context) (*core, error) {
	select {
	case <-a.coreReady:
		return a.core.Load(), nil
	case <-ctx.Done():
		return nil, ctxError(ctx)
	}
}

// ctxError maps a finished call context to its status.
func ctxError(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return connect.NewError(connect.CodeDeadlineExceeded, ctx.Err().Error())
	}
	return connect.NewError(connect.CodeCanceled, ctx.Err().Error())
}

// waitError maps the error of an SDK wait (Ready, WaitOwns) to a status.
func waitError(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return ctxError(ctx)
	case errors.Is(err, rangerclient.ErrClosed):
		return connect.NewError(connect.CodeUnavailable, "the adapter is stopping")
	}
	return connect.NewError(connect.CodeInternal, err.Error())
}

// acquireWatcher takes one of max stream slots of n.
func acquireWatcher(n *atomic.Int64, maxStreams int) error {
	if n.Add(1) > int64(maxStreams) {
		n.Add(-1)
		return connect.Errorf(connect.CodeResourceExhausted, "at most %d streams of this kind (--max-watchers)", maxStreams)
	}
	return nil
}
