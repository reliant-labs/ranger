package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	tasksv1 "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
	"github.com/reliant-labs/ranger/pkg/slicelet"
)

// keyOwnedBy returns a key that hashes into the first half of the key space
// (task "a" in rangertest.Even) or the second half ("b").
func keyOwnedBy(t *testing.T, second bool) string {
	t.Helper()
	for i := 0; i < 1000; i++ {
		k := "key-" + string(rune('a'+i%26)) + strings.Repeat("x", i/26)
		if (uint64(keyspace.HashString(k)) >= keyspace.Size/2) == second {
			return k
		}
	}
	t.Fatal("no key found")
	return ""
}

// newTestKV starts task "a" of a two-task job whose assignment is already
// published, and returns the cache plus a handler wired to it.
func newTestKV(t *testing.T, fake *rangertest.Server) (*kv, http.Handler) {
	t.Helper()
	sl, err := slicelet.New(slicelet.Config{Config: fake.Config(), TaskID: "a", Address: "a:80"})
	if err != nil {
		t.Fatal(err)
	}
	cache := newKV(sl, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := sl.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sl.Close(context.Background()) })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sl.Ready(ctx); err != nil {
		t.Fatalf("slicelet never got an assignment: %v", err)
	}
	return cache, cache.Handler()
}

func do(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestOwnedKeyRoundTrip(t *testing.T) {
	fake := rangertest.New(t)
	fake.Publish(rangertest.Even(1, 1, "a", "b"))
	_, h := newTestKV(t, fake)
	key := keyOwnedBy(t, false)

	if rec := do(h, http.MethodGet, "/kv/"+key, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("GET before PUT = %d, want 404", rec.Code)
	}
	if rec := do(h, http.MethodPut, "/kv/"+key, "hello"); rec.Code != http.StatusNoContent {
		t.Fatalf("PUT = %d, want 204", rec.Code)
	}
	rec := do(h, http.MethodGet, "/kv/"+key, "")
	if rec.Code != http.StatusOK || rec.Body.String() != "hello" {
		t.Fatalf("GET = %d %q, want 200 \"hello\"", rec.Code, rec.Body.String())
	}
}

func TestNotOwnerIsMisdirectedWithOwnerHint(t *testing.T) {
	fake := rangertest.New(t)
	fake.Publish(rangertest.Even(1, 1, "a", "b"))
	cache, h := newTestKV(t, fake)
	key := keyOwnedBy(t, true)

	for _, method := range []string{http.MethodGet, http.MethodPut} {
		rec := do(h, method, "/kv/"+key, "x")
		if rec.Code != http.StatusMisdirectedRequest {
			t.Fatalf("%s = %d, want 421", method, rec.Code)
		}
		if got := rec.Header().Get(OwnerHeader); got != "b:80" {
			t.Errorf("%s owner hint = %q, want b:80", method, got)
		}
	}
	if n := cache.size(); n != 0 {
		t.Errorf("a misdirected PUT stored %d keys", n)
	}
}

func (k *kv) size() int {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return len(k.data)
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestReleasedRangeDropsKeys(t *testing.T) {
	fake := rangertest.New(t)
	fake.Publish(rangertest.Even(1, 1, "a", "b"))
	cache, h := newTestKV(t, fake)
	key := keyOwnedBy(t, false)
	if rec := do(h, http.MethodPut, "/kv/"+key, "v"); rec.Code != http.StatusNoContent {
		t.Fatalf("PUT = %d", rec.Code)
	}

	// Generation 2 hands the whole key space to b.
	fake.Publish(rangertest.Even(2, 2, "b"))
	if err := cache.sl.WaitGeneration(testCtx(t), 2); err != nil {
		t.Fatal(err)
	}
	// OnChange runs on its own goroutine, so the drop may trail the generation.
	eventually(t, "released keys to be dropped", func() bool { return cache.size() == 0 })
	if rec := do(h, http.MethodGet, "/kv/"+key, ""); rec.Code != http.StatusMisdirectedRequest {
		t.Fatalf("GET after release = %d, want 421", rec.Code)
	}
}

// TestPutLosingOwnershipWhileReadingTheBodyIsRefused is the race Handle
// exists to prevent: ownership of the key is released between the ownership
// check and the write. The stale value must not land, and the client must be
// told to go elsewhere.
func TestPutLosingOwnershipWhileReadingTheBodyIsRefused(t *testing.T) {
	fake := rangertest.New(t)
	fake.Publish(rangertest.Even(1, 1, "a", "b"))
	cache, h := newTestKV(t, fake)
	key := keyOwnedBy(t, false)

	pr, pw := io.Pipe()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPut, "/kv/"+key, pr)
	rec := httptest.NewRecorder()
	served := make(chan struct{})
	go func() { defer close(served); h.ServeHTTP(rec, req) }()

	// The handler is now blocked reading the body, having passed the
	// ownership check. Hand the key space to b, and let the drop callback run.
	if _, err := pw.Write([]byte("half")); err != nil {
		t.Fatal(err)
	}
	fake.Publish(rangertest.Even(2, 2, "b"))
	if err := cache.sl.WaitGeneration(testCtx(t), 2); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the release callback to run", func() bool { return !cache.sl.OwnsString(key) })
	_, _ = pw.Write([]byte("-stale"))
	_ = pw.Close()
	<-served

	if rec.Code != http.StatusMisdirectedRequest {
		t.Fatalf("PUT that lost ownership mid-body = %d, want 421", rec.Code)
	}
	if n := cache.size(); n != 0 {
		t.Fatalf("a write landed after its range was released (%d keys)", n)
	}
}

// TestServeExitsWhenSuperseded: a newer process registered under this task
// ID, so serve must stop serving and fail rather than carry on or deregister.
func TestServeExitsWhenSuperseded(t *testing.T) {
	fake := rangertest.New(t, rangertest.WithHeartbeatInterval(10*time.Millisecond))
	fake.Publish(rangertest.Even(1, 1, "a", "b"))
	sl, err := slicelet.New(slicelet.Config{Config: fake.Config(), TaskID: "a", Address: "a:80"})
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cache := newKV(sl, log)
	l, err := (&net.ListenConfig{}).Listen(testCtx(t), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- serve(context.Background(), sl, cache.Handler(), l, shutdownTimes{drain: time.Minute}, log)
	}()
	if err := sl.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	fake.SupersedeHeartbeats(true)
	select {
	case err := <-done:
		if !errors.Is(err, slicelet.ErrSuperseded) {
			t.Fatalf("serve = %v, want ErrSuperseded", err)
		}
	case <-testCtx(t).Done():
		t.Fatal("serve kept running after being superseded")
	}
	if n := len(fake.Deregistrations()); n != 0 {
		t.Fatalf("a superseded task deregistered (%d), which would evict its replacement", n)
	}
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// TestShutdownDrainsWhileServing is the graceful-stop path a SIGTERM takes:
// the task must keep heartbeating DRAINING and keep serving until Ranger
// publishes a generation without it, and only then stop and deregister.
// Regression: the shutdown signal's context was also the Slicelet's Start
// context, so the signal stopped heartbeats and the assignment watch before
// the drain began, and the task quit at once without waiting for its slices
// to move.
func TestShutdownDrainsWhileServing(t *testing.T) {
	fake := rangertest.New(t, rangertest.WithHeartbeatInterval(10*time.Millisecond))
	fake.Publish(rangertest.Even(1, 1, "a", "b"))
	sl, err := slicelet.New(slicelet.Config{Config: fake.Config(), TaskID: "a", Address: "a:80"})
	if err != nil {
		t.Fatal(err)
	}
	var logs syncBuffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	cache := newKV(sl, log)
	l, err := (&net.ListenConfig{}).Listen(testCtx(t), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	sig, signal := context.WithCancel(context.Background())
	defer signal()
	done := make(chan error, 1)
	go func() { done <- serve(sig, sl, cache.Handler(), l, shutdownTimes{drain: time.Minute}, log) }()
	if err := sl.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}

	signal()
	draining := func() int {
		n := 0
		for _, hb := range fake.Heartbeats() {
			if hb.Request.GetState() == tasksv1.TaskState_TASK_STATE_DRAINING {
				n++
			}
		}
		return n
	}
	// More than the one DRAINING heartbeat Drain sends itself: the loop is
	// still running.
	if err := fake.WaitFor(testCtx(t), func() bool { return draining() >= 3 }); err != nil {
		t.Fatalf("heartbeats stopped after the shutdown signal (%d DRAINING seen): %v", draining(), err)
	}
	resp, err := http.Get("http://" + l.Addr().String() + "/stats") //nolint:noctx // a plain probe of the test server
	if err != nil {
		t.Fatalf("stopped serving before its slices moved: %v", err)
	}
	_ = resp.Body.Close()

	fake.Publish(rangertest.Even(2, 2, "b"))
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-testCtx(t).Done():
		t.Fatal("serve did not return after the slices moved away")
	}
	if n := len(fake.Deregistrations()); n != 1 {
		t.Errorf("deregistrations = %d, want 1", n)
	}
	if out := logs.String(); !strings.Contains(out, "all slices moved away") {
		t.Errorf("shutdown did not wait for the release:\n%s", out)
	}
}

// syncBuffer is a bytes.Buffer safe for the concurrent writes of a logger.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
