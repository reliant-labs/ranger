package rangelet_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/testkit"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

func TestHeartbeatCarriesStartedAt(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	before := time.Now()
	sl := start(t, srv, nil)
	if _, err := srv.WaitHeartbeats(testCtx(t), 3); err != nil {
		t.Fatal(err)
	}
	if sl.StartedAt().Before(before.Add(-time.Second)) || sl.StartedAt().After(time.Now()) {
		t.Fatalf("StartedAt %v is not the creation time", sl.StartedAt())
	}
	for i, hb := range srv.Heartbeats() {
		if got := hb.Request.GetStartedAt().AsTime(); !got.Equal(sl.StartedAt()) {
			t.Fatalf("heartbeat %d started_at = %v, want %v", i, got, sl.StartedAt())
		}
	}
}

func TestSupersededStopsServingHeartbeatingAndDeregistering(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	var logs strings.Builder
	var logMu sync.Mutex
	sl := start(t, srv, func(c *rangelet.Config) {
		c.Logger = errorSink(&logMu, &logs)
	})
	var (
		callMu sync.Mutex
		calls  [][2]int
		called = make(chan struct{}, 8)
	)
	sl.OnChange(func(acq, rel []keyspace.Range) {
		callMu.Lock()
		calls = append(calls, [2]int{len(acq), len(rel)})
		callMu.Unlock()
		called <- struct{}{}
	})
	<-called // initial call: acquired the first half
	if !sl.OwnsKey(keyIn(0, half)) {
		t.Fatal("not serving before supersede")
	}
	h := sl.HandleKey(keyIn(0, half))
	if sl.Err() != nil {
		t.Fatalf("Err before supersede = %v", sl.Err())
	}

	srv.SupersedeHeartbeats(true)
	select {
	case <-sl.Done():
	case <-testCtx(t).Done():
		t.Fatal("Done never closed after a superseded heartbeat")
	}
	if !errors.Is(sl.Err(), rangelet.ErrSuperseded) {
		t.Fatalf("Err = %v, want ErrSuperseded", sl.Err())
	}
	if sl.OwnsKey(keyIn(0, half)) || sl.OwnsString("anything") {
		t.Fatal("a superseded rangelet still claims ownership")
	}
	if h.Continuous() || sl.HandleKey(keyIn(0, half)).Owned() {
		t.Fatal("handles survive supersede")
	}
	if len(sl.OwnedRanges()) != 0 {
		t.Fatalf("OwnedRanges = %v", sl.OwnedRanges())
	}
	<-called // everything released, exactly once
	callMu.Lock()
	if len(calls) != 2 || calls[1][0] != 0 || calls[1][1] != 1 {
		t.Fatalf("OnChange calls %v, want [acquire, release]", calls)
	}
	callMu.Unlock()

	// No more heartbeats, no deregistration, error logged.
	n := len(srv.Heartbeats())
	// forge:lint-disable-next-line forge-test-fixed-sleep: negative assertion, nothing may happen for three heartbeat intervals
	time.Sleep(150 * time.Millisecond)
	if got := len(srv.Heartbeats()); got != n {
		t.Fatalf("%d heartbeats after supersede", got-n)
	}
	if err := sl.Flush(testCtx(t)); !errors.Is(err, rangelet.ErrSuperseded) {
		t.Fatalf("Flush = %v, want ErrSuperseded", err)
	}
	if err := sl.Close(testCtx(t)); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(srv.Deregistrations()) != 0 {
		t.Fatal("a superseded rangelet deregistered, which would remove the newer incarnation")
	}
	logMu.Lock()
	defer logMu.Unlock()
	if !strings.Contains(logs.String(), "superseded") {
		t.Fatalf("no Error log:\n%s", logs.String())
	}
}

func TestHungHeartbeatIsAbandonedAndRetried(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithHeartbeatInterval(30*time.Millisecond))
	srv.Publish(rangertest.Even(1, 1, "a"))
	start(t, srv, nil)
	if _, err := srv.WaitHeartbeats(testCtx(t), 2); err != nil {
		t.Fatal(err)
	}
	srv.HangHeartbeats(true)
	defer srv.ReleaseHangs()
	n := len(srv.Heartbeats())
	// Each call is abandoned at its deadline, so later heartbeats reach the
	// server while earlier ones are still hanging.
	if _, err := srv.WaitHeartbeats(testCtx(t), n+3); err != nil {
		t.Fatalf("heartbeats stopped behind a hung call: %v", err)
	}
}

func TestFlushAndDrainDoNotBlockBehindAHungHeartbeat(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithHeartbeatInterval(300*time.Millisecond))
	srv.Publish(rangertest.Even(1, 1, "a"))
	sl := start(t, srv, nil)
	if _, err := srv.WaitHeartbeats(testCtx(t), 1); err != nil {
		t.Fatal(err)
	}
	srv.HangHeartbeats(true)
	defer srv.ReleaseHangs()

	for name, call := range map[string]func(context.Context) error{"Flush": sl.Flush, "Drain": sl.Drain} {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		began := time.Now()
		err := call(ctx)
		cancel()
		if err == nil {
			t.Fatalf("%s returned nil against a hung server", name)
		}
		if d := time.Since(began); d > 5*time.Second {
			t.Fatalf("%s blocked %v behind a hung heartbeat", name, d)
		}
	}
	// Even with no caller deadline, a heartbeat is bounded by its own.
	began := time.Now()
	if err := sl.Flush(context.Background()); err == nil || time.Since(began) > 5*time.Second {
		t.Fatalf("Flush without a deadline: err=%v after %v", err, time.Since(began))
	}
}

func TestCloseDeregisterIsBoundedWithoutACallerDeadline(t *testing.T) {
	testkit.Slow(t, "waits out the 5s deregister bound")
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	sl := start(t, srv, nil)
	srv.HangDeregistrations(true)
	defer srv.ReleaseHangs()
	done := make(chan error, 1)
	go func() { done <- sl.Close(context.Background()) }() // no deadline
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Close = nil against a hung Deregister")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Close blocked on a hung Deregister despite having no caller deadline")
	}
}

func TestHandleIsNotContinuousAcrossAJobReset(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(5, 1, "a"))
	sl := start(t, srv, nil)
	h := sl.HandleKey(keyIn(0, keyspace.Size))
	if !h.Continuous() {
		t.Fatal("fresh handle not continuous")
	}
	var mu sync.Mutex
	var released []keyspace.Range
	initial := make(chan struct{}, 1)
	sl.OnChange(func(_, rel []keyspace.Range) {
		mu.Lock()
		released = append(released, rel...)
		mu.Unlock()
		select {
		case initial <- struct{}{}:
		default:
		}
	})
	<-initial // otherwise the reset could coalesce into the initial call

	fresh := rangertest.Even(1, 1, "a") // same task keeps the key, but it is a new job
	fresh.JobID = "job-2"
	srv.Publish(fresh)
	if err := waitFor(func() bool { return sl.Assignment().JobID == "job-2" }); err != nil {
		t.Fatal("the new job's assignment was never adopted")
	}
	if sl.Generation() != 1 {
		t.Fatalf("generation %d, want the new job's 1", sl.Generation())
	}
	if h.Continuous() {
		t.Fatal("a handle taken under the old job is still continuous under the new one")
	}
	if !sl.HandleKey(keyIn(0, keyspace.Size)).Continuous() {
		t.Fatal("a fresh handle must be continuous")
	}
	if err := waitFor(func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(released) > 0
	}); err != nil {
		t.Fatalf("a job reset must report the range released and re-acquired: %v", err)
	}
}

func waitFor(cond func() bool) error {
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			return context.DeadlineExceeded
		}
		time.Sleep(time.Millisecond)
	}
	return nil
}

func TestCloseWithoutStart(t *testing.T) {
	srv := rangertest.New(t)
	sl, err := rangelet.New(rangelet.Config{Config: srv.Config(), TaskID: "a", Address: "a:80"})
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		sl.OnChange(func(_, _ []keyspace.Range) {})
	}
	if err := sl.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sl.Done():
	default:
		t.Fatal("Done not closed by Close")
	}
	if err := sl.Start(context.Background()); !errors.Is(err, rangerclient.ErrClosed) {
		t.Fatalf("Start after Close = %v", err)
	}
}

func TestLateLoadSurvivesTwoHarvests(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithHeartbeatInterval(time.Hour))
	srv.Publish(rangertest.Even(1, 1, "a"))
	sl := start(t, srv, nil)
	if err := sl.Flush(testCtx(t)); err != nil { // baseline report
		t.Fatal(err)
	}
	sl.RecordLoadKey(keyIn(0, keyspace.Size), 3)
	publish(t, srv, sl, rangertest.Even(2, 1, "a"))
	for range 2 {
		if err := sl.Flush(testCtx(t)); err != nil {
			t.Fatal(err)
		}
	}
	var total float64
	for _, hb := range srv.Heartbeats() {
		for _, s := range hb.Request.GetLoad().GetRanges() {
			total += s.GetLoad()
		}
	}
	if total != 3 {
		t.Fatalf("reported load %v, want 3: load of a replaced view was lost", total)
	}
}

func errorSink(mu *sync.Mutex, b *strings.Builder) *slog.Logger {
	return slog.New(slog.NewTextHandler(lockedWriter{mu, b}, &slog.HandlerOptions{Level: slog.LevelError}))
}

type lockedWriter struct {
	mu *sync.Mutex
	b  *strings.Builder
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}
