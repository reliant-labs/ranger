package sidecar_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tasksv1 "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	"github.com/reliant-labs/ranger/internal/sidecar"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

func testCtx(t testing.TB) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// harness is one running sidecar against a fake Ranger.
type harness struct {
	srv    *rangertest.Server
	cancel context.CancelFunc
	result chan error
	health string
	logs   *logBuf
}

// logBuf is a goroutine-safe log sink the tests can search.
type logBuf struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuf) count(sub string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.b.String(), sub)
}

// run starts sidecar.Run in the background against srv with a health
// listener on a free port.
func run(t *testing.T, srv *rangertest.Server, mod func(*sidecar.Config)) *harness {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rc := srv.Config()
	cfg := sidecar.Config{
		Target:         rc.Target,
		APIKey:         rc.APIKey,
		Namespace:      rc.Job.Namespace,
		Name:           rc.Job.Name,
		TaskID:         "t1",
		Address:        "10.0.0.1:8080",
		Capacity:       2,
		Zone:           "z1",
		Labels:         map[string]string{"app": "cache"},
		CheckJob:       func(context.Context) (bool, error) { return false, nil }, // rangertest serves no JobsService
		HealthListener: l,
		Rangelet:       rangelet.Config{Config: rangerclient.Config{Backoff: rc.Backoff}},
	}
	if mod != nil {
		mod(&cfg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &harness{srv: srv, cancel: cancel, result: make(chan error, 1), health: "http://" + l.Addr().String(), logs: &logBuf{}}
	go func() { h.result <- sidecar.Run(ctx, cfg, slog.New(slog.NewTextHandler(h.logs, nil))) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-h.result:
		case <-time.After(5 * time.Second):
			t.Error("sidecar did not stop")
		}
	})
	return h
}

// wait fails the test unless cond becomes true.
func wait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func status(t *testing.T, url string) int {
	t.Helper()
	req, _ := http.NewRequestWithContext(testCtx(t), http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return -1
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func (h *harness) readyz(t *testing.T) int  { return status(t, h.health+"/readyz") }
func (h *harness) healthz(t *testing.T) int { return status(t, h.health+"/healthz") }

func (h *harness) stop(t *testing.T) error {
	t.Helper()
	h.cancel()
	select {
	case err := <-h.result:
		h.result <- err // let Cleanup see it too
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("sidecar did not stop")
		return nil
	}
}

// app is a fake application whose readiness URL a test toggles.
type app struct {
	*httptest.Server
	ready  atomic.Bool
	probes atomic.Int64
}

func newApp(t *testing.T, ready bool) *app {
	a := &app{}
	a.ready.Store(ready)
	a.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		a.probes.Add(1)
		if !a.ready.Load() {
			http.Error(w, "warming up", http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(a.Close)
	return a
}

func TestRegistersAndReportsReadyWithoutAppGate(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "t1"))
	h := run(t, srv, nil)

	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })
	if got := h.healthz(t); got != http.StatusOK {
		t.Fatalf("/healthz = %d, want 200", got)
	}
	hbs := srv.Heartbeats()
	if len(hbs) == 0 {
		t.Fatal("no heartbeat reached the server")
	}
	req := hbs[0].Request
	if req.GetTaskId() != "t1" || req.GetAddress() != "10.0.0.1:8080" || req.GetCapacity() != 2 ||
		req.GetZone() != "z1" || req.GetLabels()["app"] != "cache" ||
		req.GetState() != tasksv1.TaskState_TASK_STATE_ACTIVE {
		t.Fatalf("heartbeat does not carry the configured identity: %v", req)
	}
}

func TestAppReadyGatesRegistrationAndReadyz(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "t1"))
	a := newApp(t, false)
	h := run(t, srv, func(c *sidecar.Config) {
		c.AppReadyURL = a.URL
		c.AppReadyInterval = 5 * time.Millisecond
	})

	// Unready app: alive, not ready, and — the point — not registered.
	wait(t, "/healthz 200", func() bool { return h.healthz(t) == http.StatusOK })
	wait(t, "several probes of the unready app", func() bool { return a.probes.Load() >= 5 })
	if n := len(srv.Heartbeats()); n != 0 {
		t.Fatalf("registered %d times while the app was unready", n)
	}
	if got := h.readyz(t); got != http.StatusServiceUnavailable {
		t.Fatalf("/readyz = %d before the app is ready, want 503", got)
	}

	a.ready.Store(true)
	wait(t, "/readyz 200 once the app is ready", func() bool { return h.readyz(t) == http.StatusOK })
	if len(srv.Heartbeats()) == 0 {
		t.Fatal("app ready but the sidecar never registered")
	}

	// The app blips: readiness fails, membership does not change.
	a.ready.Store(false)
	wait(t, "/readyz 503 when the app turns unready", func() bool { return h.readyz(t) == http.StatusServiceUnavailable })
	before := len(srv.Heartbeats())
	wait(t, "heartbeats to continue", func() bool { return len(srv.Heartbeats()) > before+1 })
	for _, hb := range srv.Heartbeats() {
		if hb.Request.GetState() != tasksv1.TaskState_TASK_STATE_ACTIVE {
			t.Fatal("a transient app blip drained the task")
		}
	}
	if n := len(srv.Deregistrations()); n != 0 {
		t.Fatalf("a transient app blip deregistered the task (%d)", n)
	}
	a.ready.Store(true)
	wait(t, "/readyz 200 after recovery", func() bool { return h.readyz(t) == http.StatusOK })
}

func TestStopBeforeAppReadyRegistersNothing(t *testing.T) {
	srv := rangertest.New(t)
	a := newApp(t, false)
	h := run(t, srv, func(c *sidecar.Config) {
		c.AppReadyURL = a.URL
		c.AppReadyInterval = 5 * time.Millisecond
	})
	wait(t, "/healthz 200", func() bool { return h.healthz(t) == http.StatusOK })
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if len(srv.Heartbeats()) != 0 || len(srv.Deregistrations()) != 0 {
		t.Fatal("a sidecar stopped before its app was ready touched ranger")
	}
}

func TestShutdownDrainsWaitsLingersThenDeregisters(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "t1"))
	const linger = 150 * time.Millisecond
	h := run(t, srv, func(c *sidecar.Config) {
		c.DrainTimeout = 5 * time.Second
		c.Linger = linger
	})
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })

	// Ranger moves the ranges away as soon as it sees the DRAINING heartbeat.
	var released atomic.Int64
	go func() {
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
			for _, hb := range srv.Heartbeats() {
				if hb.Request.GetState() != tasksv1.TaskState_TASK_STATE_DRAINING {
					continue
				}
				if n := len(srv.Deregistrations()); n != 0 {
					t.Errorf("deregistered (%d) before the ranges were released", n)
				}
				released.Store(time.Now().UnixNano())
				srv.Publish(rangertest.Even(2, 2, "other"))
				return
			}
		}
	}()

	h.cancel()
	select {
	case err := <-h.result:
		h.result <- err
		if err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("sidecar did not stop")
	}
	if released.Load() == 0 {
		t.Fatal("the task never sent a DRAINING heartbeat")
	}
	regs := srv.Deregistrations()
	if len(regs) != 1 || regs[0].GetTaskId() != "t1" {
		t.Fatalf("deregistrations = %v, want exactly t1", regs)
	}
	if since := time.Since(time.Unix(0, released.Load())); since < linger {
		t.Fatalf("deregistered %v after the release, want at least the %v linger", since, linger)
	}
}

func TestShutdownGivesUpWaitingAfterDrainTimeout(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "t1")) // never moves
	h := run(t, srv, func(c *sidecar.Config) {
		c.DrainTimeout = 100 * time.Millisecond
		c.Linger = time.Hour // must be skipped: the wait failed
	})
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })
	// stop fails the test if shutdown outlasts 5s, which the hour-long linger
	// would if it were not skipped after the failed wait.
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if n := len(srv.Deregistrations()); n != 1 {
		t.Fatalf("deregistrations = %d, want 1: a drain timeout must still deregister", n)
	}
}

// Registration (all /readyz waits for) can come before the first assignment.
// A shutdown in that gap knows nothing about what the task owns, so it must
// not read the empty view as "every range moved away" and linger: it waits
// for an assignment within DrainTimeout like any release, and skips the
// linger when none comes. This was the race behind an intermittent hang of
// TestShutdownGivesUpWaitingAfterDrainTimeout, made deterministic here by
// never publishing an assignment at all.
func TestShutdownBeforeFirstAssignmentDoesNotLinger(t *testing.T) {
	srv := rangertest.New(t) // nothing published: the view stays empty
	h := run(t, srv, func(c *sidecar.Config) {
		c.DrainTimeout = 100 * time.Millisecond
		c.Linger = time.Hour // must be skipped: no release was ever seen
	})
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if got := h.logs.count("all ranges moved away"); got != 0 {
		t.Fatalf("logged a release %d times with no assignment ever received", got)
	}
	if n := len(srv.Deregistrations()); n != 1 {
		t.Fatalf("deregistrations = %d, want 1", n)
	}
}

func TestSupersededExitsWithErrorAndDoesNotDeregister(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "t1"))
	h := run(t, srv, func(c *sidecar.Config) { c.DrainTimeout = time.Hour })
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })

	srv.SupersedeHeartbeats(true)
	select {
	case err := <-h.result:
		h.result <- err
		if !errors.Is(err, rangelet.ErrSuperseded) {
			t.Fatalf("Run = %v, want ErrSuperseded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a superseded sidecar kept running")
	}
	if n := len(srv.Deregistrations()); n != 0 {
		t.Fatalf("a superseded sidecar deregistered (%d), which would evict its replacement", n)
	}
}

func TestSustainedAppOutageDrainsWhenConfigured(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "t1"))
	a := newApp(t, true)
	h := run(t, srv, func(c *sidecar.Config) {
		c.AppReadyURL = a.URL
		c.AppReadyInterval = 5 * time.Millisecond
		c.AppUnreadyDrain = 100 * time.Millisecond
		c.DrainTimeout = 50 * time.Millisecond
		c.Linger = time.Millisecond
	})
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })

	a.ready.Store(false)
	select {
	case err := <-h.result:
		h.result <- err
		if !errors.Is(err, sidecar.ErrAppUnready) {
			t.Fatalf("Run = %v, want ErrAppUnready", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a sustained outage never drained the task")
	}
	draining := false
	for _, hb := range srv.Heartbeats() {
		draining = draining || hb.Request.GetState() == tasksv1.TaskState_TASK_STATE_DRAINING
	}
	if !draining || len(srv.Deregistrations()) != 1 {
		t.Fatalf("draining=%v deregistrations=%d, want a drain then one deregistration", draining, len(srv.Deregistrations()))
	}
}

func TestShortOutageDoesNotDrainWhenConfigured(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "t1"))
	a := newApp(t, true)
	h := run(t, srv, func(c *sidecar.Config) {
		c.AppReadyURL = a.URL
		c.AppReadyInterval = 5 * time.Millisecond
		c.AppUnreadyDrain = 2 * time.Second
	})
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })
	a.ready.Store(false)
	wait(t, "/readyz 503", func() bool { return h.readyz(t) == http.StatusServiceUnavailable })
	a.ready.Store(true)
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })
	select {
	case err := <-h.result:
		t.Fatalf("sidecar exited (%v) on an outage shorter than --app-unready-drain", err)
	default:
	}
}

func TestRunValidatesConfig(t *testing.T) {
	srv := rangertest.New(t)
	for name, mod := range map[string]func(*sidecar.Config){
		"no job":              func(c *sidecar.Config) { c.Name = "" },
		"no task id":          func(c *sidecar.Config) { c.TaskID = "" },
		"no address":          func(c *sidecar.Config) { c.Address = "" },
		"bad app-ready URL":   func(c *sidecar.Config) { c.AppReadyURL = "localhost:8080/ready" },
		"unready-drain alone": func(c *sidecar.Config) { c.AppUnreadyDrain = time.Second },
		"negative linger":     func(c *sidecar.Config) { c.Linger = -1 },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := sidecar.Config{Target: srv.URL(), Name: "job", TaskID: "t1", Address: "a:1"}
			mod(&cfg)
			if err := sidecar.Run(testCtx(t), cfg, nil); err == nil {
				t.Fatal("Run accepted an invalid config")
			}
		})
	}
}

// drainResult is one /drain call's outcome.
type drainResult struct {
	code int
	body string
	err  error
}

func (h *harness) drain(t *testing.T, method string) <-chan drainResult {
	t.Helper()
	out := make(chan drainResult, 1)
	go func() {
		req, _ := http.NewRequestWithContext(testCtx(t), method, h.health+"/drain", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			out <- drainResult{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		out <- drainResult{code: resp.StatusCode, body: string(b)}
	}()
	return out
}

func drainingHeartbeats(srv *rangertest.Server) int {
	n := 0
	for _, hb := range srv.Heartbeats() {
		if hb.Request.GetState() == tasksv1.TaskState_TASK_STATE_DRAINING {
			n++
		}
	}
	return n
}

func TestDrainEndpointBlocksUntilReleasedThenSigtermOnlyDeregisters(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "t1"))
	const linger = 150 * time.Millisecond
	h := run(t, srv, func(c *sidecar.Config) {
		c.DrainTimeout = 5 * time.Second
		c.Linger = linger
	})
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })

	// Concurrent calls, one of each method, share a single drain.
	calls := []<-chan drainResult{h.drain(t, http.MethodPost), h.drain(t, http.MethodGet), h.drain(t, http.MethodPost)}
	wait(t, "a DRAINING heartbeat", func() bool { return drainingHeartbeats(srv) > 0 })
	wait(t, "/readyz 503 while draining", func() bool { return h.readyz(t) == http.StatusServiceUnavailable })
	for _, c := range calls {
		select {
		case r := <-c:
			t.Fatalf("/drain returned (%+v) while the task still owned its ranges", r)
		case <-time.After(50 * time.Millisecond):
		}
	}
	if n := len(srv.Deregistrations()); n != 0 {
		t.Fatalf("deregistered (%d) by /drain", n)
	}

	released := time.Now()
	srv.Publish(rangertest.Even(2, 2, "other"))
	for i, c := range calls {
		select {
		case r := <-c:
			if r.err != nil || r.code != http.StatusOK || !strings.Contains(r.body, "drained") {
				t.Fatalf("call %d = %+v, want 200 drained", i, r)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("call %d never returned", i)
		}
	}
	if since := time.Since(released); since < linger {
		t.Fatalf("/drain returned %v after the release, want at least the %v linger", since, linger)
	}
	if n := len(srv.Deregistrations()); n != 0 {
		t.Fatalf("deregistered (%d) before SIGTERM", n)
	}

	// A repeat after the drain is answered from the finished drain.
	if r := <-h.drain(t, http.MethodPost); r.code != http.StatusOK {
		t.Fatalf("repeat /drain = %+v, want 200", r)
	}

	// SIGTERM now only deregisters: the drain and linger are not run again.
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if n := h.logs.count("phase: drain"); n != 1 {
		t.Fatalf("drain ran %d times, want exactly 1", n)
	}
	if n := h.logs.count("all ranges moved away"); n != 1 {
		t.Fatalf("linger ran %d times, want exactly 1", n)
	}
	if n := h.logs.count("phase: deregister"); n != 1 {
		t.Fatalf("deregister ran %d times, want exactly 1", n)
	}
	if regs := srv.Deregistrations(); len(regs) != 1 || regs[0].GetTaskId() != "t1" {
		t.Fatalf("deregistrations = %v, want exactly t1", regs)
	}
}

func TestDrainEndpointReports504WhenRangesAreNotReleased(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "t1")) // never moves
	h := run(t, srv, func(c *sidecar.Config) {
		c.DrainTimeout = 100 * time.Millisecond
		c.Linger = time.Hour
	})
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })
	r := <-h.drain(t, http.MethodPost)
	if r.err != nil || r.code != http.StatusGatewayTimeout {
		t.Fatalf("/drain = %+v, want 504", r)
	}
	if drainingHeartbeats(srv) == 0 {
		t.Fatal("the task was never reported DRAINING")
	}
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if n := len(srv.Deregistrations()); n != 1 {
		t.Fatalf("deregistrations = %d, want 1", n)
	}
}

func TestDrainEndpointBeforeRegistrationReturnsAtOnce(t *testing.T) {
	srv := rangertest.New(t)
	// The task serves nothing, so the final shutdown's drain is released at
	// once (with no assignment at all it would wait out DrainTimeout).
	srv.Publish(rangertest.Even(1, 1, "other"))
	app := newApp(t, false)
	h := run(t, srv, func(c *sidecar.Config) {
		c.AppReadyURL = app.URL
		c.AppReadyInterval = 5 * time.Millisecond
		c.DrainTimeout = 5 * time.Second
		c.Linger = 10 * time.Millisecond
	})
	wait(t, "/healthz 200", func() bool { return h.healthz(t) == http.StatusOK })
	r := <-h.drain(t, http.MethodPost)
	if r.err != nil || r.code != http.StatusOK || !strings.Contains(r.body, "not registered") {
		t.Fatalf("/drain = %+v, want 200 not registered", r)
	}
	if len(srv.Heartbeats()) != 0 || len(srv.Deregistrations()) != 0 {
		t.Fatal("/drain before registration touched ranger")
	}
	// The app then comes up: the sidecar registers as if nothing happened.
	app.ready.Store(true)
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })
	if drainingHeartbeats(srv) != 0 {
		t.Fatal("a /drain before registration drained the task once it registered")
	}
}

func TestDrainEndpointRejectsOtherMethods(t *testing.T) {
	srv := rangertest.New(t)
	h := run(t, srv, nil)
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })
	req, _ := http.NewRequestWithContext(testCtx(t), http.MethodDelete, h.health+"/drain", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("DELETE /drain = %d, want 405", resp.StatusCode)
	}
	if h.readyz(t) != http.StatusOK {
		t.Fatal("a rejected /drain still drained the task")
	}
}

func TestDrainCallerAllowed(t *testing.T) {
	pod := &net.TCPAddr{IP: net.ParseIP("10.1.2.3"), Port: 9004}
	for _, tc := range []struct {
		remote string
		local  net.Addr
		want   bool
	}{
		{"127.0.0.1:5000", pod, true},
		{"[::1]:5000", pod, true},
		{"10.1.2.3:5000", pod, true},   // same netns via the pod IP
		{"10.9.9.9:5000", pod, false},  // another pod, or the node (kubelet httpGet)
		{"10.9.9.9:5000", nil, false},  // unknown local address
		{"not-an-address", pod, false}, // unparsable
	} {
		if got := sidecar.DrainCallerAllowed(tc.remote, tc.local); got != tc.want {
			t.Errorf("DrainCallerAllowed(%q, %v) = %v, want %v", tc.remote, tc.local, got, tc.want)
		}
	}
}
