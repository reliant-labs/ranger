package rangerclient_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func startWatcher(t *testing.T, srv *rangertest.Server) *rangerclient.Watcher {
	t.Helper()
	w, err := rangerclient.NewWatcher(srv.Config())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Close)
	return w
}

func waitGen(t *testing.T, w *rangerclient.Watcher, gen uint64) {
	t.Helper()
	ctx := testCtx(t)
	sub := make(chan struct{}, 1)
	cancel := w.Subscribe(func(_, cur *keyspace.Assignment) {
		if cur.Generation >= gen {
			select {
			case sub <- struct{}{}:
			default:
			}
		}
	})
	defer cancel()
	select {
	case <-sub:
	case <-ctx.Done():
		t.Fatalf("watcher never reached generation %d (at %d)", gen, w.Generation())
	}
}

func TestConfigValidation(t *testing.T) {
	for name, cfg := range map[string]rangerclient.Config{
		"no target":  {Job: rangerclient.Job{Name: "j"}},
		"no scheme":  {Target: "localhost:8080", Job: rangerclient.Job{Name: "j"}},
		"no host":    {Target: "http://", Job: rangerclient.Job{Name: "j"}},
		"no job":     {Target: "http://localhost:8080"},
		"bad target": {Target: "http://[::1", Job: rangerclient.Job{Name: "j"}},
	} {
		if _, err := rangerclient.NewWatcher(cfg); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
	if _, err := rangerclient.NewWatcher(rangerclient.Config{Target: "https://r.example.com", Job: rangerclient.Job{Name: "j"}}); err != nil {
		t.Errorf("valid config: %v", err)
	}
}

func TestBackoffDelay(t *testing.T) {
	b := rangerclient.Backoff{Initial: 100 * time.Millisecond, Max: time.Second}
	for attempt, nominal := range []time.Duration{100, 200, 400, 800, 1000, 1000, 1000} {
		nominal *= time.Millisecond
		for range 50 {
			if d := b.Delay(attempt); d < nominal/2 || d > nominal {
				t.Fatalf("attempt %d: delay %v outside [%v, %v]", attempt, d, nominal/2, nominal)
			}
		}
	}
	if d := b.Delay(1 << 20); d > time.Second {
		t.Fatalf("huge attempt: %v", d)
	}
	var zero rangerclient.Backoff
	if d := zero.Delay(0); d <= 0 || d > 500*time.Millisecond {
		t.Fatalf("zero value delay %v", d)
	}
}

func TestWatcherDeliversAndResumes(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	w := startWatcher(t, srv)

	if err := w.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if got := w.Generation(); got != 1 {
		t.Fatalf("generation %d, want 1", got)
	}
	if w.Current().Lookup(0)[0].Task != "a" {
		t.Fatalf("bad current assignment %+v", w.Current())
	}

	srv.Publish(rangertest.Even(2, 1, "a", "b", "c"))
	waitGen(t, w, 2)
	if n := len(w.Current().Ranges); n != 3 {
		t.Fatalf("got %d ranges, want 3", n)
	}

	reqs := srv.WatchRequests()
	if len(reqs) != 1 || reqs[0].GetKnownGeneration() != 0 || reqs[0].GetJob().GetName() != "job" || reqs[0].GetJob().GetNamespace() != "test" {
		t.Fatalf("watch requests %v", reqs)
	}
}

func TestWatcherRedialsAfterStreamEnd(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	w := startWatcher(t, srv)
	ctx := testCtx(t)
	if err := w.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	if err := srv.WaitStreams(ctx, 1); err != nil {
		t.Fatal(err)
	}

	srv.KillStreams()
	if err := srv.WaitWatchRequests(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if err := srv.WaitStreams(ctx, 1); err != nil {
		t.Fatal(err)
	}
	// The redial resumes from the held generation, so the server need not
	// resend it, and a newer one arrives on the new stream.
	if got := srv.WatchRequests()[1].GetKnownGeneration(); got != 1 {
		t.Fatalf("redial known_generation = %d, want 1", got)
	}
	srv.Publish(rangertest.Even(2, 1, "a", "b", "c"))
	waitGen(t, w, 2)
}

func TestWatcherIgnoresStaleGenerations(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(5, 5, "a", "b"))
	w := startWatcher(t, srv)
	ctx := testCtx(t)
	if err := w.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	held := w.Current()

	srv.Push(rangertest.Even(4, 4, "x", "y", "z")) // older
	srv.Push(rangertest.Even(5, 5, "x", "y", "z")) // equal
	srv.Push(rangertest.Even(6, 6, "a", "b", "c")) // newer: also proves ordering
	waitGen(t, w, 6)
	if w.Current() == held || len(w.Current().Ranges) != 3 || w.Current().Lookup(0)[0].Task != "a" {
		t.Fatalf("stale assignment replaced the held one: %+v", w.Current())
	}
	if _, ok := w.Current().Tasks["x"]; ok {
		t.Fatal("task from a stale generation leaked in")
	}
}

func TestWatcherFailStatic(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(3, 3, "a", "b"))
	w := startWatcher(t, srv)
	ctx := testCtx(t)
	if err := w.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	held := w.Current()

	srv.Stop()
	// Give the watcher several backoff cycles (5–20ms each) to fail and retry.
	// forge:lint-disable-next-line forge-test-fixed-sleep: negative assertion — nothing is observable while the server is down, so we give the watcher several backoff cycles
	time.Sleep(150 * time.Millisecond)
	if w.Current() != held {
		t.Fatal("assignment changed or cleared while the server was down")
	}
	if err := w.Ready(ctx); err != nil {
		t.Fatalf("Ready after outage: %v", err)
	}

	if err := srv.Restart(); err != nil {
		t.Fatal(err)
	}
	srv.Publish(rangertest.Even(4, 3, "a", "b", "c"))
	waitGen(t, w, 4)
	last := srv.WatchRequests()
	if got := last[len(last)-1].GetKnownGeneration(); got != 3 {
		t.Fatalf("redial after outage resumed from %d, want 3", got)
	}
}

func TestWatcherAPIKey(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithAPIKey("secret"))
	srv.Publish(rangertest.Even(1, 1, "a"))

	// Wrong key: the watcher keeps retrying and never becomes ready.
	cfg := srv.Config()
	cfg.APIKey = "wrong"
	bad, err := rangerclient.NewWatcher(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := bad.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := bad.Ready(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Ready with bad key = %v, want deadline exceeded", err)
	}

	good := startWatcher(t, srv) // Config() carries the right key
	if err := good.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
}

func TestWatcherReadyAfterClose(t *testing.T) {
	srv := rangertest.New(t) // nothing published: never ready
	w, _ := rangerclient.NewWatcher(srv.Config())
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Ready(context.Background()) }()
	w.Close()
	if err := <-errc; !errors.Is(err, rangerclient.ErrClosed) {
		t.Fatalf("Ready after Close = %v, want ErrClosed", err)
	}
	w.Close() // idempotent
	if err := w.Start(context.Background()); err == nil {
		t.Fatal("Start after Close should fail")
	}
}

func TestWatcherContextCancelStops(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	w, _ := rangerclient.NewWatcher(srv.Config())
	ctx, cancel := context.WithCancel(context.Background())
	if err := w.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	cancel()
	w.Close() // returns only after the goroutine exits
	if w.Current() == nil {
		t.Fatal("assignment lost on close")
	}
}

func TestSubscribeOrderAndInitialCall(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	w := startWatcher(t, srv)
	ctx := testCtx(t)
	if err := w.Ready(ctx); err != nil {
		t.Fatal(err)
	}

	type ev struct{ old, cur uint64 }
	var mu sync.Mutex
	var evs []ev
	done := make(chan struct{})
	cancel := w.Subscribe(func(old, cur *keyspace.Assignment) {
		var o uint64
		if old != nil {
			o = old.Generation
		}
		mu.Lock()
		evs = append(evs, ev{o, cur.Generation})
		mu.Unlock()
		if cur.Generation == 4 {
			close(done)
		}
	})
	defer cancel()
	for g := uint64(2); g <= 4; g++ {
		srv.Publish(rangertest.Even(g, 1, "a", "b"))
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("subscriber never saw generation 4")
	}
	mu.Lock()
	defer mu.Unlock()
	// The first call is the initial one (old nil); it may already cover later
	// generations if they arrived before the callback goroutine first ran.
	if evs[0].old != 0 || evs[0].cur < 1 {
		t.Fatalf("first call %+v, want initial (nil → newest held)", evs[0])
	}
	// Calls may coalesce, but are ordered and chain: each old is the
	// previous new.
	for i := 1; i < len(evs); i++ {
		if evs[i].old != evs[i-1].cur || evs[i].cur <= evs[i].old {
			t.Fatalf("events not ordered/chained: %+v", evs)
		}
	}
}

func TestSlowSubscriberDoesNotBlockStream(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	w := startWatcher(t, srv)
	ctx := testCtx(t)
	if err := w.Ready(ctx); err != nil {
		t.Fatal(err)
	}

	block := make(chan struct{})
	entered := make(chan struct{}, 1)
	var calls []uint64
	var mu sync.Mutex
	cancel := w.Subscribe(func(old, cur *keyspace.Assignment) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-block
		mu.Lock()
		calls = append(calls, cur.Generation)
		mu.Unlock()
	})
	defer cancel()
	<-entered // stuck inside the callback for generation 1

	for g := uint64(2); g <= 20; g++ {
		srv.Publish(rangertest.Even(g, 1, "a", "b"))
	}
	waitGen(t, w, 20) // the stream was not stalled by the stuck subscriber
	if w.Generation() != 20 {
		t.Fatalf("generation %d", w.Generation())
	}

	close(block)
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(calls)
		last := uint64(0)
		if n > 0 {
			last = calls[n-1]
		}
		mu.Unlock()
		if last == 20 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("subscriber never caught up")
		}
		time.Sleep(time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) > 3 {
		t.Fatalf("backlog not coalesced: %v", calls) // 1, then at most the coalesced rest
	}
}

func TestSubscribeCancelAndPanic(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	w := startWatcher(t, srv)
	if err := w.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}

	panicked := make(chan struct{}, 8)
	w.Subscribe(func(_, _ *keyspace.Assignment) {
		panicked <- struct{}{}
		panic("boom")
	})
	<-panicked

	var n int
	var mu sync.Mutex
	cancel := w.Subscribe(func(_, _ *keyspace.Assignment) { mu.Lock(); n++; mu.Unlock() })
	waitGen(t, w, 1)
	cancel()
	cancel()
	srv.Publish(rangertest.Even(2, 1, "a"))
	waitGen(t, w, 2)
	<-panicked // the panicking subscriber survived and is still called
	mu.Lock()
	defer mu.Unlock()
	if n > 1 {
		t.Fatalf("cancelled subscriber called %d times", n)
	}
}

func TestOnApplyRunsBeforeCurrentVisible(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	w, _ := rangerclient.NewWatcher(srv.Config())
	var sawCurrent *keyspace.Assignment
	w.OnApply(func(old, cur *keyspace.Assignment) { sawCurrent = w.Current() })
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if sawCurrent != nil {
		t.Fatal("hook ran after the assignment became visible")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("OnApply after Start must panic")
		}
	}()
	w.OnApply(func(_, _ *keyspace.Assignment) {})
}

func TestWatcherRedial(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	w := startWatcher(t, srv)
	ctx := testCtx(t)
	if err := w.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	if err := srv.WaitStreams(ctx, 1); err != nil {
		t.Fatal(err)
	}
	w.Redial()
	if err := srv.WaitWatchRequests(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if err := srv.WaitStreams(ctx, 1); err != nil {
		t.Fatal(err)
	}
}

func TestWaitGeneration(t *testing.T) {
	srv := rangertest.New(t)
	w := startWatcher(t, srv)
	ctx := testCtx(t)

	// Before any assignment: blocks, then is released by the first one.
	errc := make(chan error, 1)
	go func() { errc <- w.WaitGeneration(ctx, 3) }()
	srv.Publish(rangertest.Even(1, 1, "a"))
	srv.Publish(rangertest.Even(2, 1, "a"))
	select {
	case err := <-errc:
		t.Fatalf("returned at generation %d: %v", w.Generation(), err)
	case <-time.After(20 * time.Millisecond): // forge:lint-disable-line forge-test-fixed-sleep: negative assertion
	}
	srv.Publish(rangertest.Even(3, 1, "a"))
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if w.Generation() < 3 {
		t.Fatalf("generation %d after WaitGeneration(3)", w.Generation())
	}
	// Already satisfied: immediate, including for older generations.
	for _, g := range []uint64{0, 1, 3} {
		if err := w.WaitGeneration(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWaitGenerationContextAndClose(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	w := startWatcher(t, srv)
	if err := w.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- w.WaitGeneration(cctx, 9) }()
	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	go func() { errc <- w.WaitGeneration(context.Background(), 9) }()
	w.Close()
	if err := <-errc; !errors.Is(err, rangerclient.ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
	// After Close, a generation already held is still reported as reached.
	if err := w.WaitGeneration(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
}

func TestWaitGenerationSeesOnApplyState(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	w, _ := rangerclient.NewWatcher(srv.Config())
	var derived atomic.Uint64
	w.OnApply(func(_, cur *keyspace.Assignment) { derived.Store(cur.Generation) })
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	srv.Publish(rangertest.Even(2, 1, "a"))
	if err := w.WaitGeneration(testCtx(t), 2); err != nil {
		t.Fatal(err)
	}
	if derived.Load() != 2 {
		t.Fatal("OnApply state not updated when WaitGeneration returned")
	}
}

type logSink struct {
	mu    sync.Mutex
	lines []string
	wrote chan struct{} // receives a token per line, never blocking the logger
}

func newLogSink() *logSink { return &logSink{wrote: make(chan struct{}, 64)} }

func (l *logSink) Write(p []byte) (int, error) {
	l.mu.Lock()
	l.lines = append(l.lines, string(p))
	l.mu.Unlock()
	select {
	case l.wrote <- struct{}{}:
	default:
	}
	return len(p), nil
}

func (l *logSink) count(sub string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, s := range l.lines {
		if strings.Contains(s, sub) {
			n++
		}
	}
	return n
}

func TestCancelledStartContextWarnsOnce(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	sink := newLogSink()
	cfg := srv.Config()
	cfg.Logger = slog.New(slog.NewTextHandler(sink, &slog.HandlerOptions{Level: slog.LevelWarn}))
	w, _ := rangerclient.NewWatcher(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	if err := w.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-sink.wrote:
	case <-time.After(5 * time.Second):
		t.Fatal("no warning logged after the Start context was cancelled")
	}
	w.Close()
	if n := sink.count("Start context was cancelled"); n != 1 {
		t.Fatalf("warned %d times, want 1; logs %q", n, sink.lines)
	}

	// A normal Close is not a cancelled context: no warning.
	sink2 := newLogSink()
	cfg.Logger = slog.New(slog.NewTextHandler(sink2, &slog.HandlerOptions{Level: slog.LevelWarn}))
	w2, _ := rangerclient.NewWatcher(cfg)
	if err := w2.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := w2.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	w2.Close()
	if n := sink2.count("Start context"); n != 0 {
		t.Fatalf("warned on a clean Close: %q", sink2.lines)
	}
}

// TestWatcherNeverReadoptsAnOldJob (design fix 21): once a watcher moved to
// a recreated job, a lagging distributor's assignment of the deleted job —
// or of any job older than the held one — is never installed again.
func TestWatcherNeverReadoptsAnOldJob(t *testing.T) {
	const (
		oldJob = "01JAAAAAAAAAAAAAAAAAAAAAAA"
		newJob = "01JBBBBBBBBBBBBBBBBBBBBBBB"
		older  = "01J0000000000000000000000A"
	)
	srv := rangertest.New(t)
	a := rangertest.Even(50, 1, "a", "b")
	a.JobID = oldJob
	srv.Publish(a)
	w, err := rangerclient.NewWatcher(srv.Config())
	if err != nil {
		t.Fatal(err)
	}
	var (
		mu        sync.Mutex
		installed []string
	)
	w.OnApply(func(_, cur *keyspace.Assignment) {
		mu.Lock()
		installed = append(installed, cur.JobID)
		mu.Unlock()
	})
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Close)
	waitGen(t, w, 50)

	b := rangertest.Even(3, 1, "a", "b")
	b.JobID = newJob
	srv.Publish(b)
	if err := w.Wait(testCtx(t), func(cur *keyspace.Assignment) bool { return cur.JobID == newJob }); err != nil {
		t.Fatal(err)
	}
	for _, stale := range []struct {
		job string
		gen uint64
	}{{oldJob, 51}, {older, 99}} {
		x := rangertest.Even(stale.gen, 1, "a", "b")
		x.JobID = stale.job
		srv.Push(x)
	}
	// A later generation of the held job proves the stale ones were seen
	// (the stream is ordered) and ignored.
	c := rangertest.Even(4, 1, "a", "b")
	c.JobID = newJob
	srv.Publish(c)
	waitGen(t, w, 4)
	if cur := w.Current(); cur.JobID != newJob || cur.Generation != 4 {
		t.Errorf("held %s generation %d, want %s generation 4", cur.JobID, cur.Generation, newJob)
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []string{oldJob, newJob, newJob}; !slices.Equal(installed, want) {
		t.Errorf("installed job ids %v, want %v (no stale job re-adopted)", installed, want)
	}
}
