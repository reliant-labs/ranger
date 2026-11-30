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
//     2b. LEASED refusal: before registering, the sidecar reads the job's
//     consistency mode (JobsService.GetJobStatus) and refuses a LEASED job
//     with ErrLeasedJob. See "LEASED jobs" below.
//  3. Steady state: heartbeats and the assignment watch run inside the
//     Rangelet. /healthz is 200 for as long as Run is alive; /readyz is 200
//     only while the task is registered AND (if gated) the app is ready, so a
//     pod can put it in its readiness gate.
//  4. Shutdown (ctx cancelled, i.e. SIGTERM): readiness goes 503, Drain
//     (DRAINING heartbeats; ranges move away while the app still serves),
//     wait until the task owns no ranges (bounded by DrainTimeout), linger
//     (bounded; so routers still on the old generation finish their
//     requests), then Close (deregister, bounded). The health listener is
//     closed last, so probes keep answering during the drain. If /drain
//     already ran the drain and linger, this step only deregisters.
//
// Draining before the app stops (the preStop hook):
//
// Kubernetes stops the containers of a pod at the same moment, so a sidecar
// that only drains on SIGTERM starts handing its ranges off while the app is
// already shutting down. (A native sidecar, an init container with
// restartPolicy: Always, is worse: it is SIGTERMed only AFTER the main
// containers exit, so it cannot drain before the app is gone.) The sidecar
// therefore serves a blocking drain endpoint on its health listener,
//
//	POST /drain    (GET is accepted too)
//
// which runs the shutdown sequence up to and including the linger: /readyz
// goes 503, DRAINING heartbeats start, and the call waits until the task owns
// no ranges (bounded by DrainTimeout) and the linger is over. It then answers
// 200 ("drained"), or 504 if the ranges were not all released in time (the
// task is still draining then, and the app may proceed to stop). The app's
// preStop hook calls it, so the app only receives SIGTERM once the ranges have
// moved away, and keeps serving the whole time. /drain is idempotent and safe
// to call concurrently: every call, and a later SIGTERM, shares ONE drain. The
// SIGTERM that follows only deregisters. Before the task has registered (the
// app never became ready) /drain answers 200 at once, "not registered".
//
// The recommended Kubernetes shape is ranger sidecar as a REGULAR container
// (not a native sidecar) next to the app, with a preStop on the APP container
// and terminationGracePeriodSeconds above drain-timeout + linger + the app's
// own shutdown time:
//
//	containers:
//	- name: app
//	  lifecycle:
//	    preStop:
//	      exec:
//	        command: ["wget", "-qO-", "--post-data=", "http://127.0.0.1:9004/drain"]
//	- name: ranger-sidecar
//	  args: ["sidecar", ...]
//	terminationGracePeriodSeconds: 90   # > 30s drain + 2s linger + app shutdown
//
// Use exec, not httpGet: the kubelet runs httpGet hooks from the NODE, so the
// request would come from the node's address and not from inside the pod. The
// exec hook runs in the app container, shares the pod's network namespace and
// reaches the sidecar over loopback, which is what /drain accepts by default
// (so does any caller whose source is the pod's own IP). The app image needs
// wget or curl; if it has neither (distroless), use the httpGet form
//
//	preStop: {httpGet: {path: /drain, port: 9004}}
//
// and run the sidecar with --drain-allow-remote, accepting that any peer able
// to reach the health port can then drain the task; restrict that port with a
// NetworkPolicy. The kubelet counts the hook's time against
// terminationGracePeriodSeconds.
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
// LEASED jobs:
//
// A LEASED job promises each range an exclusive owner: a task serves a key
// only while its Rangelet holds a lease and Owns/WaitOwns say so. The sidecar
// runs a Rangelet for an application that never asks it anything, so the app
// cannot check Owns or stop serving when a lease lapses. A sidecar-backed
// task would hold leases on the app's behalf while ignoring them, a false
// guarantee, so `ranger sidecar` refuses LEASED jobs: Run returns ErrLeasedJob
// before registering anything, and exits the same way if the job turns out to
// be LEASED after registration (deleted and recreated under the same name).
// Envoy-only deployments (ext_proc plus sidecar) get EVENTUAL affinity; a
// LEASED job needs the Go SDK inside the app.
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

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/reliant-labs/forge/pkg/observe"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/gen/services/jobs/v1/jobsv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// ErrAppUnready is returned by Run when the app stayed unready for longer than
// Config.AppUnreadyDrain and the sidecar drained and deregistered itself.
var ErrAppUnready = errors.New("sidecar: application stayed unready; drained and exiting")

// ErrLeasedJob is returned by Run when the job is LEASED. The sidecar cannot
// give an application that does not check Owns the exclusive ownership a
// LEASED job promises, so it never registers for one (and leaves at once if
// the job becomes one).
var ErrLeasedJob = errors.New("sidecar: refusing a LEASED job")

// ErrJobAccess is wrapped by the errors of a job check that no retry can fix:
// the API key is missing, wrong or not valid for the job. Run returns it.
var ErrJobAccess = errors.New("sidecar: the API key cannot read the job")

// Defaults for zero Config values.
const (
	DefaultAppReadyInterval = time.Second
	DefaultProbeTimeout     = 2 * time.Second
	// closeTimeout bounds the final deregistration (and the Drain request
	// itself) on top of the drain wait and linger.
	closeTimeout = 10 * time.Second
	// healthShutdownTimeout bounds closing the health listener.
	healthShutdownTimeout = 2 * time.Second
	// checkJobTimeout bounds one consistency check (and is the default HTTP
	// client's timeout for it).
	checkJobTimeout = 10 * time.Second
	// statusReadMax bounds the GetJobStatus response (it lists every task).
	statusReadMax = 16 << 20
	// leasedRecheck is the backstop interval of the post-registration LEASED
	// check; the OnChange callback is the prompt path. One atomic load per
	// tick.
	leasedRecheck = 5 * time.Second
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

	// HealthAddr is the listen address of the /healthz, /readyz and /drain server.
	// Empty disables it unless HealthListener is set.
	HealthAddr string
	// DrainAllowRemote lets /drain be called from outside the pod. Off, only
	// loopback callers and callers coming from the pod's own address (same
	// network namespace) may drain; anyone else gets 403. The health listener
	// is usually bound to all interfaces so the kubelet can probe it, and an
	// unauthenticated /drain reachable by arbitrary peers would let any of
	// them take the task out of service.
	DrainAllowRemote bool
	// HealthListener, if non-nil, is used instead of listening on
	// HealthAddr. Run closes it. Tests use it to learn the port.
	HealthListener net.Listener

	// CheckJob reports whether the job is LEASED. Nil uses
	// JobsService.GetJobStatus on Target with APIKey (and Rangelet's
	// HTTPClient, if set). An error wrapping ErrJobAccess ends Run; any other
	// error is retried with the Rangelet's backoff. It is the seam tests
	// use to stand in for the control plane.
	CheckJob func(ctx context.Context) (leased bool, err error)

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
	// The drain outlives ctx (it is what SIGTERM triggers) but must not
	// outlive Run.
	drainCtx, stopDrain := context.WithCancel(context.WithoutCancel(ctx))
	dr := &drainer{ctx: drainCtx, sl: sl, cfg: cfg, st: st, log: log, done: make(chan struct{})}
	health, err := startHealth(ctx, cfg, st, dr, log)
	if err != nil {
		stopDrain()
		return err
	}
	defer health.stop()
	defer stopDrain() // runs before health.stop: releases /drain callers still waiting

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

	// Never register for a LEASED job: see the package comment.
	label, done, err := checkJob(ctx, cfg, log)
	if done {
		return err
	}

	// The Rangelet reports a LEASED assignment through OnChange (the first
	// assignment always calls it); leasedSeen turns that into a stop. The
	// ticker below is a backstop for a change that moves no range.
	leasedSeen := make(chan struct{}, 1)
	noteLeased := func() {
		if sl.Leased() {
			select {
			case leasedSeen <- struct{}{}:
			default:
			}
		}
	}
	defer sl.OnChange(func(_, _ []keyspace.Range) { noteLeased() })()
	recheck := time.NewTicker(leasedRecheck)
	defer recheck.Stop()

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
	for {
		select {
		case <-recheck.C:
			noteLeased()
			continue
		case <-leasedSeen:
			// Nothing this task serves is exclusive, so there is nothing to
			// hand off: leave at once, without the drain and linger.
			log.ErrorContext(ctx, "the job is LEASED; deregistering", "job", label)
			stopMon()
			st.stopping.Store(true)
			deregister(context.WithoutCancel(ctx), sl, log)
			return leasedError(label)
		case <-sl.Done():
			if err := sl.Err(); err != nil {
				stopMon()
				st.stopping.Store(true)
				return closeSuperseded(ctx, sl, cfg.TaskID, err)
			}
			// Done without Err means Close ran, which only this function does.
			return errors.New("sidecar: rangelet stopped unexpectedly")
		case <-unready:
			log.WarnContext(ctx, "application has been unready too long; draining", "limit", cfg.AppUnreadyDrain)
			cause = ErrAppUnready
		case <-ctx.Done():
			log.InfoContext(ctx, "shutdown requested; draining")
		}
		break
	}

	st.stopping.Store(true)
	stopMon()
	<-dr.start()
	deregister(context.WithoutCancel(ctx), sl, log)
	return cause
}

// checkJob runs the pre-registration consistency check (checkConsistency)
// and returns the job's label for messages. done is true when Run must
// return err at once: the job is LEASED, the key cannot read it, or ctx
// ended first (then err is nil: nothing was registered).
func checkJob(ctx context.Context, cfg Config, log *slog.Logger) (label string, done bool, err error) {
	check := cfg.CheckJob
	if check == nil {
		check = newJobCheck(cfg)
	}
	label = cfg.Namespace + "/" + cfg.Name
	if cfg.Namespace == "" {
		label = "default/" + cfg.Name
	}
	leased, err := checkConsistency(ctx, check, cfg.Rangelet.Backoff, label, log)
	switch {
	case ctx.Err() != nil:
		log.InfoContext(ctx, "stopped before the job's consistency was checked; nothing was registered")
		return label, true, nil
	case err != nil:
		return label, true, fmt.Errorf("sidecar: check job %s: %w", label, err)
	case leased:
		return label, true, leasedError(label)
	}
	return label, false, nil
}

// closeSuperseded closes a superseded Rangelet: no drain (nothing to hand
// off), and Close skips deregistering, so the newer incarnation is not
// disturbed.
func closeSuperseded(ctx context.Context, sl *rangelet.Rangelet, taskID string, err error) error {
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
	defer cancel()
	_ = sl.Close(stopCtx)
	return fmt.Errorf("sidecar: task %q: %w", taskID, err)
}

func leasedError(label string) error {
	return fmt.Errorf("%w: job %s is LEASED; ranger sidecar cannot provide exclusive ownership for an app that does not check Owns "+
		"— use the Go SDK (rangelet) in the app, or make the job EVENTUAL", ErrLeasedJob, label)
}

// checkConsistency asks check whether the job is LEASED until it gets an
// answer. An error wrapping ErrJobAccess is final; any other (the control
// plane unreachable or overloaded, the job not created yet) is logged and
// retried with the Rangelet's backoff, so the sidecar neither registers
// blind nor crash-loops. It returns early with ctx's error when ctx ends.
func checkConsistency(ctx context.Context, check func(context.Context) (bool, error), backoff rangerclient.Backoff, label string, log *slog.Logger) (bool, error) {
	for attempt := 0; ; attempt++ {
		leased, err := check(ctx)
		if err == nil {
			return leased, nil
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if errors.Is(err, ErrJobAccess) {
			return false, err
		}
		delay := backoff.Delay(attempt)
		log.WarnContext(ctx, "cannot read the job's consistency mode yet; not registering", "job", label, "err", err, "retry_in", delay)
		t := time.NewTimer(delay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return false, ctx.Err()
		}
	}
}

// newJobCheck returns the default Config.CheckJob: one
// JobsService.GetJobStatus call, which every key that can follow a job may
// make, reading the job's consistency mode off the returned spec.
// Unauthenticated and PermissionDenied wrap ErrJobAccess.
func newJobCheck(cfg Config) func(context.Context) (bool, error) {
	hc := cfg.Rangelet.HTTPClient
	if hc == nil {
		hc = observe.NewHTTPClient(observe.HTTPClientOptions{Timeout: checkJobTimeout})
	}
	var interceptors []connect.ClientInterceptor
	if cfg.APIKey != "" {
		interceptors = append(interceptors, func(next connect.ClientFunc) connect.ClientFunc {
			return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
				if info, ok := connect.CallInfoForClientContext(ctx); ok {
					info.RequestHeader().Set(rangerclient.APIKeyHeader, cfg.APIKey)
				}
				return next(ctx, spec)
			}
		})
	}
	client := jobsv1connect.NewJobsServiceClient(connect.NewClient(
		connecthttp.NewTransport(hc, cfg.Target, connecthttp.WithReadMaxBytes(statusReadMax)), interceptors...))
	ref := &sharedv1.JobRef{Namespace: cfg.Namespace, Name: cfg.Name}
	return func(ctx context.Context) (bool, error) {
		ctx, cancel := context.WithTimeout(ctx, checkJobTimeout)
		defer cancel()
		resp, err := client.GetJobStatus(ctx, &jobsv1.GetJobStatusRequest{Job: ref})
		if err != nil {
			switch connect.CodeOf(err) {
			case connect.CodeUnauthenticated, connect.CodePermissionDenied:
				return false, fmt.Errorf("%w: %w", ErrJobAccess, err)
			}
			return false, err
		}
		return resp.GetJob().GetSpec().GetConsistency() == sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED, nil
	}
}

// drainer is the shared drain: Drain, wait for the ranges to be released,
// linger. Everything that wants the task drained (the /drain endpoint, the
// shutdown signal, a sustained app outage) calls start and waits on the
// channel, so the sequence runs exactly once.
type drainer struct {
	ctx  context.Context
	sl   *rangelet.Rangelet
	cfg  Config
	st   *state
	log  *slog.Logger
	once sync.Once
	done chan struct{}
	// timedOut is written before done is closed and read only after.
	timedOut bool
}

// start begins the drain if it has not begun, and returns a channel closed
// when it is over. Readiness goes 503 at once.
func (d *drainer) start() <-chan struct{} {
	d.once.Do(func() {
		d.st.stopping.Store(true)
		go func() {
			defer close(d.done)
			d.run()
		}()
	})
	return d.done
}

func (d *drainer) run() {
	ctx, cancel := context.WithTimeout(d.ctx, d.cfg.DrainTimeout+d.cfg.Linger+closeTimeout)
	defer cancel()
	log, cfg := d.log, d.cfg

	log.InfoContext(ctx, "phase: drain", "task", cfg.TaskID)
	if err := d.sl.Drain(ctx); err != nil {
		log.WarnContext(ctx, "drain request failed; heartbeats will retry it", "err", err)
	}
	if cfg.DrainTimeout <= 0 {
		return
	}
	// WaitReleased answers "released" before the first assignment arrives,
	// and registration (which is all /readyz waits for) can precede it: a
	// shutdown in that gap would take an unknown ownership for "everything
	// moved away" and linger behind a release that never happened. So the
	// first assignment is waited for too, inside the same DrainTimeout; if it
	// never comes, that is a drain timeout like any other.
	waitCtx, stopWaiting := context.WithTimeout(ctx, cfg.DrainTimeout)
	err := d.sl.Ready(waitCtx)
	if err == nil {
		err = d.sl.WaitReleased(waitCtx)
	}
	stopWaiting()
	if err != nil {
		d.timedOut = true
		log.WarnContext(ctx, "phase: wait released: ranges were not all released in time; deregistering anyway", "timeout", cfg.DrainTimeout, "err", err)
		return
	}
	log.InfoContext(ctx, "phase: wait released: all ranges moved away", "lingering", cfg.Linger)
	// Routers learn of the new generation a moment after we do.
	t := time.NewTimer(cfg.Linger)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

// deregister is the last step of leaving: Close, bounded.
func deregister(ctx context.Context, sl *rangelet.Rangelet, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(ctx, closeTimeout)
	defer cancel()
	log.InfoContext(ctx, "phase: deregister")
	if err := sl.Close(ctx); err != nil {
		log.WarnContext(ctx, "deregister failed; ranger will drop the task when its heartbeats stop", "err", err)
	}
}

// drainCallerAllowed reports whether a /drain caller may drain the task:
// loopback, or a source address equal to the address the connection arrived
// on (a caller in the pod's own network namespace using the pod IP).
func drainCallerAllowed(remoteAddr string, local net.Addr) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	if ip.IsLoopback() {
		return true
	}
	if ta, ok := local.(*net.TCPAddr); ok && ta.IP != nil {
		return ta.IP.Equal(ip)
	}
	return false
}

func (d *drainer) handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "use POST or GET", http.StatusMethodNotAllowed)
		return
	}
	local, _ := r.Context().Value(http.LocalAddrContextKey).(net.Addr)
	if !d.cfg.DrainAllowRemote && !drainCallerAllowed(r.RemoteAddr, local) {
		d.log.WarnContext(r.Context(), "refused /drain from a non-local caller; see --drain-allow-remote", "remote", r.RemoteAddr)
		http.Error(w, "drain is only allowed from inside the pod (see --drain-allow-remote)", http.StatusForbidden)
		return
	}
	if !d.st.registered.Load() {
		_, _ = io.WriteString(w, "not registered; nothing to drain\n")
		return
	}
	d.log.InfoContext(r.Context(), "drain requested", "remote", r.RemoteAddr)
	select {
	case <-d.start():
	case <-r.Context().Done():
		// The drain carries on without this caller.
		http.Error(w, "request ended; drain continues", http.StatusServiceUnavailable)
		return
	}
	if d.timedOut {
		http.Error(w, "drain timed out: ranges were not all released", http.StatusGatewayTimeout)
		return
	}
	_, _ = io.WriteString(w, "drained\n")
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

// healthServer is the /healthz, /readyz and /drain listener; a nil receiver is a
// disabled one.
type healthServer struct {
	srv *http.Server
	log *slog.Logger
}

func startHealth(ctx context.Context, cfg Config, st *state, dr *drainer, log *slog.Logger) (*healthServer, error) {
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
	mux.HandleFunc("/drain", dr.handle)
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
