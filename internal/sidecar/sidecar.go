// Package sidecar is `ranger sidecar`: a heartbeat-only process that runs a
// Rangelet on behalf of an unmodified application running beside it, so the
// app becomes a member of a Ranger job — registered, heartbeating, drained on
// shutdown — without linking the SDK. Routing is somebody else's job (the
// Envoy ext_proc, see docs/design/envoy.md); the sidecar only keeps the
// membership truthful.
//
// Lifecycle of Run:
//
//  1. New: the Rangelet is validated and the health listener opened, so a bad
//     flag or a taken port fails at once, before anything is registered.
//  2. Optional gate: with Config.AppReadyURL the sidecar does not Start (so
//     does not register, so receives no ranges) until the app answers 2xx
//     there. Traffic is therefore never routed to a task that cannot serve.
//  3. Steady state: heartbeats and the assignment watch run inside the
//     Rangelet. /healthz is 200 for as long as Run is alive; /readyz is 200
//     only while the task is registered AND (if gated) the app is ready, so a
//     pod can put it in its readiness gate.
//  4. Shutdown (ctx cancelled, i.e. SIGTERM): readiness goes 503, Drain
//     (DRAINING heartbeats; ranges move away while the app still serves),
//     wait until the task owns no ranges (bounded by DrainTimeout), linger
//     (bounded; so routers still on the old generation finish their
//     requests), then Close (deregister, bounded). The health listener is
//     closed last, so probes keep answering during the drain.
//
// An app that turns unready after registration makes /readyz fail but does
// NOT make the sidecar deregister or drain: a transient blip (a GC pause, a
// brief dependency outage) would otherwise move every range off a healthy
// task and back, churning caches for nothing. Operators who prefer to shed a
// persistently sick task set Config.AppUnreadyDrain: once the app has been
// unready that long the sidecar runs the shutdown sequence above and returns
// ErrAppUnready, so a supervisor restarts it and it re-registers from
// scratch once the app is back. (A Rangelet cannot un-drain, which is why
// the sidecar exits rather than lingering half-drained.)
//
// If Ranger reports that a newer process registered under this task ID the
// sidecar returns an error wrapping rangelet.ErrSuperseded at once — no drain
// (there is nothing to hand off) and no deregistration (it would evict the
// newer process) — so the process exits non-zero.
//
// Every wait is bounded except the two that are meant to last: waiting for
// the app to become ready (ends with ctx) and steady state (ends with ctx).
package sidecar

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/reliant-labs/forge/pkg/observe"

	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// ErrAppUnready is returned by Run when the app stayed unready for longer than
// Config.AppUnreadyDrain and the sidecar drained and deregistered itself.
var ErrAppUnready = errors.New("sidecar: application stayed unready; drained and exiting")

// Defaults for zero Config values.
const (
	DefaultAppReadyInterval = time.Second
	DefaultProbeTimeout     = 2 * time.Second
	// closeTimeout bounds the final deregistration (and the Drain request
	// itself) on top of the drain wait and linger.
	closeTimeout = 10 * time.Second
	// healthShutdownTimeout bounds closing the health listener.
	healthShutdownTimeout = 2 * time.Second
	// probeBodyLimit caps how much of a readiness response is read, so a
	// chatty endpoint cannot hold the connection open or cost memory.
	probeBodyLimit = 64 << 10
)

// Config configures Run. The zero value of every optional field is documented
// on the field.
type Config struct {
	// Target is the Ranger server base URL. Required.
	Target string
	// APIKey is a dataplane key scoped to the job. Optional: an empty key
	// sends no header (a server without auth, or a test).
	APIKey string
	// Namespace and Name identify the job. Name is required.
	Namespace, Name string
	// TaskID names this task within the job and must be stable across
	// restarts of the same logical task (a pod name). Required.
	TaskID string
	// Address is where clients reach the APP (host:port), not the sidecar.
	// Required.
	Address string
	// Capacity is this task's size relative to its peers; 0 means 1.
	Capacity float64
	// Zone is the task's failure domain.
	Zone string
	// Labels are free-form task metadata sent with every heartbeat.
	Labels map[string]string

	// AppReadyURL, if set, gates registration and /readyz on a 2xx answer.
	AppReadyURL string
	// AppReadyInterval is the pause between probes, before and after the app
	// first becomes ready. Zero means DefaultAppReadyInterval.
	AppReadyInterval time.Duration
	// ProbeTimeout bounds one probe. Zero means DefaultProbeTimeout.
	ProbeTimeout time.Duration
	// AppUnreadyDrain, if positive, makes the sidecar drain and exit with
	// ErrAppUnready once the (previously ready) app has been continuously
	// unready that long. Zero never does: see the package comment.
	AppUnreadyDrain time.Duration

	// DrainTimeout bounds the wait for the ranges to move away on shutdown.
	// Zero skips the wait (and the linger, which only follows a successful
	// wait).
	DrainTimeout time.Duration
	// Linger is how long the sidecar keeps its registration after the ranges
	// moved away, so routers still on the old generation can finish.
	Linger time.Duration

	// HealthAddr is the listen address of the /healthz and /readyz server.
	// Empty disables it unless HealthListener is set.
	HealthAddr string
	// HealthListener, if non-nil, is used instead of listening on
	// HealthAddr. Run closes it. Tests use it to learn the port.
	HealthListener net.Listener

	// Rangelet customizes the underlying client (backoff, HTTP client). Its
	// Target, APIKey, Job, Logger, TaskID, Address, Capacity, Zone and
	// Labels are overwritten from the fields above.
	Rangelet rangelet.Config
}

func (c Config) validate() error {
	switch {
	case c.Name == "":
		return errors.New("sidecar: job name is required")
	case c.DrainTimeout < 0, c.Linger < 0, c.AppUnreadyDrain < 0, c.AppReadyInterval < 0, c.ProbeTimeout < 0:
		return errors.New("sidecar: durations must not be negative")
	}
	if c.AppReadyURL != "" {
		u, err := url.Parse(c.AppReadyURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("sidecar: app-ready URL %q needs an http:// or https:// scheme and a host", c.AppReadyURL)
		}
	}
	if c.AppUnreadyDrain > 0 && c.AppReadyURL == "" {
		return errors.New("sidecar: app-unready-drain needs an app-ready URL")
	}
	return nil
}

// state is what the health endpoints report.
type state struct {
	registered atomic.Bool
	appReady   atomic.Bool
	stopping   atomic.Bool
	gated      bool
}

// notReady returns why /readyz must fail, or "" when it may answer 200.
func (s *state) notReady() string {
	switch {
	case s.stopping.Load():
		return "shutting down"
	case !s.registered.Load():
		return "not registered with ranger"
	case s.gated && !s.appReady.Load():
		return "application not ready"
	}
	return ""
}

// Run runs the sidecar until ctx is cancelled (the shutdown signal), the task
// is superseded, or the app stays unready past AppUnreadyDrain. It returns nil
// after a clean shutdown, even if the drain timed out (that is logged: the
// process is leaving regardless).
func Run(ctx context.Context, cfg Config, log *slog.Logger) error {
	if log == nil {
		log = slog.Default()
	}
	if err := cfg.validate(); err != nil {
		return err
	}
	if cfg.AppReadyInterval == 0 {
		cfg.AppReadyInterval = DefaultAppReadyInterval
	}
	if cfg.ProbeTimeout == 0 {
		cfg.ProbeTimeout = DefaultProbeTimeout
	}

	rcfg := cfg.Rangelet
	rcfg.Config.Target = cfg.Target
	rcfg.Config.APIKey = cfg.APIKey
	rcfg.Config.Job = rangerclient.Job{Namespace: cfg.Namespace, Name: cfg.Name}
	rcfg.Config.Logger = log
	rcfg.TaskID, rcfg.Address, rcfg.Capacity, rcfg.Zone, rcfg.Labels = cfg.TaskID, cfg.Address, cfg.Capacity, cfg.Zone, cfg.Labels
	sl, err := rangelet.New(rcfg)
	if err != nil {
		return fmt.Errorf("sidecar: %w", err)
	}

	st := &state{gated: cfg.AppReadyURL != ""}
	health, err := startHealth(ctx, cfg, st, log)
	if err != nil {
		return err
	}
	defer health.stop()

	// monCtx ends the background watchers when shutdown begins.
	monCtx, stopMon := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { stopMon(); wg.Wait() }()

	firstReady := make(chan struct{})
	unready := make(chan struct{}, 1)
	if st.gated {
		wg.Add(1)
		go func() {
			defer wg.Done()
			watchApp(monCtx, cfg, st, log, firstReady, unready)
		}()
		log.InfoContext(ctx, "waiting for the application before registering", "url", cfg.AppReadyURL)
		select {
		case <-firstReady:
		case <-ctx.Done():
			log.InfoContext(ctx, "stopped before the application became ready; nothing was registered")
			return nil
		}
	}

	// ctx is only the shutdown signal. The Rangelet must outlive it: a drain
	// needs the DRAINING heartbeats and the assignment stream that moves the
	// ranges away, both of which Start's context would stop.
	if err := sl.Start(context.WithoutCancel(ctx)); err != nil {
		return fmt.Errorf("sidecar: start rangelet: %w", err)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		if sl.Registered(monCtx) == nil {
			st.registered.Store(true)
			log.InfoContext(monCtx, "registered with ranger", "task", cfg.TaskID, "address", cfg.Address)
		}
	}()

	var cause error
	select {
	case <-sl.Done():
		if err := sl.Err(); err != nil {
			stopMon()
			st.stopping.Store(true)
			// No drain (nothing to hand off) and Close skips deregistering, so
			// the newer incarnation is not disturbed.
			stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
			defer cancel()
			_ = sl.Close(stopCtx)
			return fmt.Errorf("sidecar: task %q: %w", cfg.TaskID, err)
		}
		// Done without Err means Close ran, which only this function does.
		return errors.New("sidecar: rangelet stopped unexpectedly")
	case <-unready:
		log.WarnContext(ctx, "application has been unready too long; draining", "limit", cfg.AppUnreadyDrain)
		cause = ErrAppUnready
	case <-ctx.Done():
		log.InfoContext(ctx, "shutdown requested; draining")
	}

	st.stopping.Store(true)
	stopMon()
	shutdown(context.WithoutCancel(ctx), sl, cfg, log)
	return cause
}

// shutdown is the graceful leave: Drain, wait for release, linger, Close.
func shutdown(ctx context.Context, sl *rangelet.Rangelet, cfg Config, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(ctx, cfg.DrainTimeout+cfg.Linger+closeTimeout)
	defer cancel()

	log.InfoContext(ctx, "phase: drain", "task", cfg.TaskID)
	if err := sl.Drain(ctx); err != nil {
		log.WarnContext(ctx, "drain request failed; heartbeats will retry it", "err", err)
	}
	if cfg.DrainTimeout > 0 {
		waitCtx, stopWaiting := context.WithTimeout(ctx, cfg.DrainTimeout)
		err := sl.WaitReleased(waitCtx)
		stopWaiting()
		if err != nil {
			log.WarnContext(ctx, "phase: wait released: ranges were not all released in time; deregistering anyway", "timeout", cfg.DrainTimeout, "err", err)
		} else {
			log.InfoContext(ctx, "phase: wait released: all ranges moved away", "lingering", cfg.Linger)
			// Routers learn of the new generation a moment after we do.
			t := time.NewTimer(cfg.Linger)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
			}
		}
	}

	log.InfoContext(ctx, "phase: deregister")
	if err := sl.Close(ctx); err != nil {
		log.WarnContext(ctx, "deregister failed; ranger will drop the task when its heartbeats stop", "err", err)
	}
}

// watchApp probes the app's readiness URL until ctx ends: it closes firstReady
// the first time the app answers 2xx, keeps st.appReady current, and, if
// cfg.AppUnreadyDrain is set, signals unready once a previously ready app has
// been unready that long. Only transitions are logged.
func watchApp(ctx context.Context, cfg Config, st *state, log *slog.Logger, firstReady chan<- struct{}, unready chan<- struct{}) {
	client := observe.NewHTTPClient(observe.HTTPClientOptions{Timeout: cfg.ProbeTimeout})
	// A 3xx is an answer, not a redirect to chase: only 2xx is ready.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var (
		everReady bool
		since     time.Time // when the app last turned unready
	)
	t := time.NewTimer(0)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		ok, why := probe(ctx, client, cfg.AppReadyURL, cfg.ProbeTimeout)
		if ctx.Err() != nil {
			return
		}
		was := st.appReady.Swap(ok)
		switch {
		case ok && !was:
			if everReady {
				log.InfoContext(ctx, "application is ready again", "url", cfg.AppReadyURL)
			} else {
				log.InfoContext(ctx, "application is ready", "url", cfg.AppReadyURL)
				everReady = true
				close(firstReady)
			}
			since = time.Time{}
		case !ok && was:
			since = time.Now()
			log.WarnContext(ctx, "application is no longer ready; /readyz fails but the task stays registered", "url", cfg.AppReadyURL, "why", why)
		}
		if !ok && everReady && cfg.AppUnreadyDrain > 0 && !since.IsZero() && time.Since(since) >= cfg.AppUnreadyDrain {
			select {
			case unready <- struct{}{}:
			default:
			}
			return
		}
		t.Reset(cfg.AppReadyInterval)
	}
}

// probe GETs target once, bounded by timeout, and reports whether it answered
// 2xx and, if not, why (for the log).
func probe(ctx context.Context, client *http.Client, target string, timeout time.Duration) (bool, string) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return false, err.Error()
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, err.Error()
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, probeBodyLimit))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return false, resp.Status
	}
	return true, ""
}

// healthServer is the /healthz + /readyz listener; a nil receiver is a
// disabled one.
type healthServer struct {
	srv *http.Server
	log *slog.Logger
}

func startHealth(ctx context.Context, cfg Config, st *state, log *slog.Logger) (*healthServer, error) {
	l := cfg.HealthListener
	if l == nil {
		if cfg.HealthAddr == "" {
			return &healthServer{}, nil
		}
		var err error
		if l, err = (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.HealthAddr); err != nil {
			return nil, fmt.Errorf("sidecar: health listener: %w", err)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if why := st.notReady(); why != "" {
			http.Error(w, why, http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "ok\n")
	})
	h := &healthServer{srv: &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}, log: log}
	go func() {
		if err := h.srv.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.ErrorContext(ctx, "health listener stopped", "err", err)
		}
	}()
	log.InfoContext(ctx, "health listener up", "addr", l.Addr().String())
	return h, nil
}

func (h *healthServer) stop() {
	if h.srv == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), healthShutdownTimeout)
	defer cancel()
	if err := h.srv.Shutdown(ctx); err != nil {
		_ = h.srv.Close()
	}
}
