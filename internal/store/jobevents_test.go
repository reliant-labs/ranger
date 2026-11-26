package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/testkit"

	"github.com/reliant-labs/ranger/internal/store"
)

type jobEvent struct {
	job string
	ev  store.JobEvent
}

func TestJobEventsRoundTrip(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")

	ctx, cancel := context.WithCancel(h.ctx)
	ch := make(chan jobEvent, 16)
	done := make(chan error, 1)
	go func() {
		done <- h.st.ListenJobEvents(ctx, func(j string, ev store.JobEvent) { ch <- jobEvent{j, ev} })
	}()
	t.Cleanup(func() {
		cancel()
		if err := testkit.Receive(t, "listener exit", done, testkit.Within(10*time.Second)); !errors.Is(err, context.Canceled) {
			t.Errorf("ListenJobEvents returned %v, want context.Canceled", err)
		}
	})

	if first := testkit.Receive(t, "resync signal", ch, testkit.Within(10*time.Second)); first != (jobEvent{}) {
		t.Fatalf("first event = %+v, want the resync signal", first)
	}
	for _, ev := range []store.JobEvent{store.JobEventMembership, store.JobEventRebalance} {
		if err := h.st.NotifyJob(h.ctx, job, ev); err != nil {
			t.Fatal(err)
		}
		if got := testkit.Receive(t, string(ev), ch, testkit.Within(10*time.Second)); got != (jobEvent{job, ev}) {
			t.Errorf("event = %+v, want %+v", got, jobEvent{job, ev})
		}
	}
}

func TestNotifyJobRejects(t *testing.T) {
	h := newHarness(t)
	for _, tc := range []struct {
		job string
		ev  store.JobEvent
	}{
		{"", store.JobEventMembership},
		{"a:b", store.JobEventMembership},
		{"job", "explode"},
	} {
		if err := h.st.NotifyJob(h.ctx, tc.job, tc.ev); !errors.Is(err, store.ErrInvalid) {
			t.Errorf("NotifyJob(%q, %q) = %v, want ErrInvalid", tc.job, tc.ev, err)
		}
	}
}
