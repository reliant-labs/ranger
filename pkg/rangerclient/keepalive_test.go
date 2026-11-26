package rangerclient_test

import (
	"context"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

func startWith(t *testing.T, cfg rangerclient.Config) *rangerclient.Watcher {
	t.Helper()
	w, err := rangerclient.NewWatcher(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Close)
	return w
}

// fakeIdleWatcher starts a Watcher whose idle timers the test controls, on a
// server that sends keepalives only when told to (announcing interval).
func fakeIdleWatcher(t *testing.T, interval time.Duration, opts ...rangertest.Option) (*rangertest.Server, *rangerclient.Watcher, *rangerclient.FakeIdle) {
	t.Helper()
	srv := rangertest.New(t, append(opts, rangertest.WithManualKeepalives(interval))...)
	srv.Publish(rangertest.Even(1, 1, "a"))
	w, err := rangerclient.NewWatcher(srv.Config())
	if err != nil {
		t.Fatal(err)
	}
	idle := rangerclient.UseFakeIdle(w)
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Close)
	if err := w.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	return srv, w, idle
}

// The client treats three announced keepalive intervals of silence as a dead
// stream. Each keepalive must push that deadline out again, and a stream that
// keeps hearing keepalives must never be redialed. The idle timer is fake, so
// no amount of scheduler delay can expire it behind the test's back.
func TestKeepalivesKeepAQuietStreamOpen(t *testing.T) {
	const interval = 15 * time.Millisecond
	srv, _, idle := fakeIdleWatcher(t, interval)
	done := testCtx(t).Done()

	// Before any keepalive the deadline is the 45s default.
	if !idle.Wait(done, func(arms []int, last []time.Duration) bool { return len(arms) == 1 && last[0] == 45*time.Second }) {
		t.Fatal("stream was not armed with the default idle limit")
	}
	const n = 12
	for i := 1; i <= n; i++ {
		srv.SendKeepalive()
		// Armed once at stream start and once for the first assignment, then
		// once per keepalive, to 3 x the announced interval.
		want := i + 2
		if !idle.Wait(done, func(arms []int, last []time.Duration) bool { return arms[0] >= want && last[0] == 3*interval }) {
			t.Fatalf("keepalive %d did not re-arm the idle deadline to %v", i, 3*interval)
		}
	}
	if got := len(srv.WatchRequests()); got != 1 {
		t.Fatalf("%d watch requests, want the original stream only", got)
	}
}

func TestSilentStreamIsRedialedWhenItsIdleLimitExpires(t *testing.T) {
	const interval = 20 * time.Millisecond
	srv, w, idle := fakeIdleWatcher(t, interval)
	done := testCtx(t).Done()

	srv.SendKeepalive() // the client learns the interval
	if !idle.Wait(done, func(arms []int, last []time.Duration) bool { return last[0] == 3*interval }) {
		t.Fatal("interval not adopted")
	}
	srv.MuteStreams(true) // open, but dead
	if !idle.Fire() {
		t.Fatal("no active idle timer to expire")
	}
	if err := srv.WaitWatchRequests(testCtx(t), 2); err != nil {
		t.Fatalf("a dead stream was never redialed: %v", err)
	}
	// The new stream remembers the announced interval.
	if !idle.Wait(done, func(arms []int, last []time.Duration) bool { return len(arms) == 2 && last[1] == 3*interval }) {
		t.Fatal("the redialed stream was not armed with 3 x the announced interval")
	}
	srv.MuteStreams(false)
	srv.Publish(rangertest.Even(2, 2, "a"))
	waitGen(t, w, 2)
}

func TestSilentStreamBeforeAnyKeepaliveUsesDefaultIdleTimeout(t *testing.T) {
	srv, _, idle := fakeIdleWatcher(t, 0) // never announces an interval
	if !idle.Wait(testCtx(t).Done(), func(arms []int, last []time.Duration) bool { return len(arms) == 1 && last[0] == 45*time.Second }) {
		t.Fatal("first stream not armed with the 45s default")
	}
	if !idle.Fire() {
		t.Fatal("no active idle timer to expire")
	}
	if err := srv.WaitWatchRequests(testCtx(t), 2); err != nil {
		t.Fatalf("a stream silent for the default idle timeout was not redialed: %v", err)
	}
}

func TestKeepaliveNamingNewerGenerationTriggersRedial(t *testing.T) {
	srv, w, _ := fakeIdleWatcher(t, 15*time.Millisecond)
	// The server holds generation 7 but the open stream never carried it.
	srv.SetLatest(rangertest.Even(7, 7, "a", "b"))
	srv.SendKeepalive()
	waitGen(t, w, 7)
	reqs := srv.WatchRequests()
	if len(reqs) < 2 || reqs[1].GetKnownGeneration() != 1 {
		t.Fatalf("watch requests %v: want a redial resuming from generation 1", reqs)
	}
}

func TestWatchSendsKnownJobID(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	w := startWith(t, srv.Config())
	if err := w.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if got := srv.WatchRequests()[0].GetKnownJobId(); got != "" {
		t.Fatalf("first request known_job_id = %q, want empty", got)
	}
	srv.KillStreams()
	if err := srv.WaitWatchRequests(testCtx(t), 2); err != nil {
		t.Fatal(err)
	}
	if r := srv.WatchRequests()[1]; r.GetKnownJobId() != "job-1" || r.GetKnownGeneration() != 1 {
		t.Fatalf("redial request = %v, want known_job_id job-1 at generation 1", r)
	}
}

func TestAssignmentOfADifferentJobIsAdoptedAtALowerGeneration(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(9, 9, "a", "b"))
	var logs strings.Builder
	sw := &syncWriter{w: &logs}
	cfg := srv.Config()
	cfg.Logger = slog.New(slog.NewTextHandler(sw, &slog.HandlerOptions{Level: slog.LevelWarn}))
	w := startWith(t, cfg)
	if err := w.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	type change struct{ old, new uint64 }
	changes := make(chan change, 8)
	w.Subscribe(func(old, cur *keyspace.Assignment) {
		var o uint64
		if old != nil {
			o = old.Generation
		}
		changes <- change{o, cur.Generation}
	})
	if c := <-changes; c != (change{0, 9}) {
		t.Fatalf("first change %+v", c)
	}

	// The job is deleted and recreated: new job_id, generations restart.
	fresh := rangertest.Even(1, 1, "x", "y")
	fresh.JobID = "job-2"
	srv.Publish(fresh)
	if c := <-changes; c != (change{9, 1}) {
		t.Fatalf("change on job reset = %+v, want 9 -> 1", c)
	}
	if cur := w.Current(); cur.JobID != "job-2" || cur.Generation != 1 {
		t.Fatalf("held %s@%d, want job-2@1", cur.JobID, cur.Generation)
	}
	if out := sw.String(); !strings.Contains(out, "different job") {
		t.Fatalf("a job reset was not logged at Warn:\n%s", out)
	}
	// Redials resume with the new job's identity, so the server stays quiet.
	srv.KillStreams()
	if err := srv.WaitWatchRequests(testCtx(t), 2); err != nil {
		t.Fatal(err)
	}
	if r := srv.WatchRequests()[1]; r.GetKnownJobId() != "job-2" || r.GetKnownGeneration() != 1 {
		t.Fatalf("redial after reset = %v", r)
	}
	// An older generation of the same job is still ignored.
	older := rangertest.Even(0, 0, "q")
	older.JobID = "job-2"
	next := rangertest.Even(2, 2, "x", "y", "z")
	next.JobID = "job-2"
	srv.Push(older)
	srv.Push(next)
	if c := <-changes; c != (change{1, 2}) {
		t.Fatalf("change after a stale push = %+v, want 1 -> 2", c)
	}
}

func TestOnChangeWithoutStartLeaksNoGoroutines(t *testing.T) {
	srv := rangertest.New(t)
	w, err := rangerclient.NewWatcher(srv.Config())
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	before := runtime.NumGoroutine()
	for range 50 {
		w.Subscribe(func(_, _ *keyspace.Assignment) {})
	}
	// forge:lint-disable-next-line forge-test-fixed-sleep: negative assertion, goroutines would start asynchronously
	time.Sleep(20 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+2 {
		t.Fatalf("goroutines %d -> %d after 50 Subscribes on a Watcher that never started", before, after)
	}
	w.Close() // and Close without Start is fine
}

func TestAPIKeyOverPlainHTTPToARemoteHostWarns(t *testing.T) {
	warned := func(target string) bool {
		var logs strings.Builder
		_, err := rangerclient.NewWatcher(rangerclient.Config{
			Target: target, APIKey: "secret", Job: rangerclient.Job{Name: "j"},
			Logger: slog.New(slog.NewTextHandler(&syncWriter{w: &logs}, nil)),
		})
		if err != nil {
			t.Fatal(err)
		}
		return strings.Contains(logs.String(), "plain http")
	}
	for target, want := range map[string]bool{
		"http://ranger.example.com:8080": true,
		"http://10.1.2.3:8080":           true,
		"https://ranger.example.com":     false,
		"http://localhost:8080":          false,
		"http://127.0.0.1:8080":          false,
		"http://[::1]:8080":              false,
	} {
		if got := warned(target); got != want {
			t.Errorf("%s: warned = %v, want %v", target, got, want)
		}
	}
	// No key, nothing to leak.
	var logs strings.Builder
	_, _ = rangerclient.NewWatcher(rangerclient.Config{Target: "http://ranger.example.com", Job: rangerclient.Job{Name: "j"},
		Logger: slog.New(slog.NewTextHandler(&syncWriter{w: &logs}, nil))})
	if strings.Contains(logs.String(), "plain http") {
		t.Error("warned without an API key")
	}
}

func TestReadMaxBytesBoundsMessages(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b", "c", "d"))

	tiny := srv.Config()
	tiny.ReadMaxBytes = 16
	w := startWith(t, tiny)
	short, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if err := w.Ready(short); err == nil {
		t.Fatal("a message over ReadMaxBytes was accepted")
	}

	// The default is large and finite; a negative value removes the limit.
	for _, n := range []int{0, -1} {
		cfg := srv.Config()
		cfg.ReadMaxBytes = n
		if err := startWith(t, cfg).Ready(testCtx(t)); err != nil {
			t.Fatalf("ReadMaxBytes %d: %v", n, err)
		}
	}
	if rangerclient.DefaultReadMaxBytes < 16<<20 {
		t.Fatalf("DefaultReadMaxBytes = %d, too small for a large job", rangerclient.DefaultReadMaxBytes)
	}
}

// syncWriter serializes writes so a logger can be shared with the watcher's
// goroutines.
type syncWriter struct {
	mu sync.Mutex
	w  *strings.Builder
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func (s *syncWriter) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.String()
}
