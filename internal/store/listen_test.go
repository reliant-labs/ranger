package store_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/testkit"
)

type notice struct {
	job string
	gen uint64
}

// startListener runs ListenAssignments until the test ends and returns its
// notices.
func startListener(t *testing.T, h *harness) <-chan notice {
	t.Helper()
	ctx, cancel := context.WithCancel(h.ctx)
	ch := make(chan notice, 64)
	done := make(chan error, 1)
	go func() {
		done <- h.st.ListenAssignments(ctx, func(job string, gen uint64) { ch <- notice{job, gen} })
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != context.Canceled {
				t.Errorf("ListenAssignments returned %v, want context.Canceled", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("ListenAssignments did not stop after cancel")
		}
	})
	return ch
}

func TestListenReceivesPublish(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "a", testLeaseTTL)
	ch := startListener(t, h)

	// The first signal is the synthetic resync marker, once LISTEN is live.
	if first := testkit.Receive(t, "resync signal", ch, testkit.Within(10*time.Second)); first != (notice{}) {
		t.Fatalf("first notice = %+v, want resync (\"\", 0)", first)
	}

	for g := uint64(1); g <= 3; g++ {
		if _, err := h.st.PublishAssignment(h.ctx, lease, assignment(g, "t0"), 5); err != nil {
			t.Fatal(err)
		}
		want := notice{job, g}
		if got := testkit.Receive(t, fmt.Sprintf("notice for generation %d", g), ch, testkit.Within(10*time.Second)); got != want {
			t.Errorf("notice = %+v, want %+v", got, want)
		}
	}

	// A rejected publish notifies nobody (the NOTIFY rolls back with it).
	if _, err := h.st.PublishAssignment(h.ctx, lease, assignment(2, "t0"), 5); err == nil { // replays an older generation
		t.Fatal("expected conflict")
	}
	select {
	case n := <-ch:
		t.Errorf("unexpected notice after failed publish: %+v", n)
	case <-time.After(300 * time.Millisecond):
	}
}

func TestListenReconnectsAndResyncs(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "a", testLeaseTTL)
	ch := startListener(t, h)
	testkit.Receive(t, "initial resync", ch, testkit.Within(10*time.Second))

	// Kill the LISTEN backend: the store must reconnect and signal resync.
	h.exec(t, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
		WHERE pid <> pg_backend_pid() AND query LIKE 'LISTEN %'`)
	if got := testkit.Receive(t, "resync after reconnect", ch, testkit.Within(15*time.Second)); got != (notice{}) {
		t.Fatalf("after reconnect got %+v, want resync", got)
	}
	if _, err := h.st.PublishAssignment(h.ctx, lease, assignment(1, "t0"), 5); err != nil {
		t.Fatal(err)
	}
	if got := testkit.Receive(t, "notice after reconnect", ch, testkit.Within(10*time.Second)); got != (notice{job, 1}) {
		t.Errorf("notice = %+v", got)
	}
}

func TestListenStopsOnCancel(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(h.ctx)
	done := make(chan error, 1)
	ready := make(chan struct{}, 1)
	go func() {
		done <- h.st.ListenAssignments(ctx, func(string, uint64) {
			select {
			case ready <- struct{}{}:
			default:
			}
		})
	}()
	testkit.Receive(t, "listener ready", ready, testkit.Within(10*time.Second))
	cancel()
	if err := testkit.Receive(t, "listener exit", done, testkit.Within(10*time.Second)); err != context.Canceled {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}
