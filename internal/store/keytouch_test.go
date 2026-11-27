package store

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/testkit"
)

func TestKeyToucherThrottles(t *testing.T) {
	var writes atomic.Int64
	now := time.Unix(1000, 0)
	var nowMu sync.Mutex
	tch := newKeyToucher(func(context.Context, string) error {
		writes.Add(1)
		return nil
	})
	tch.now = func() time.Time { nowMu.Lock(); defer nowMu.Unlock(); return now }
	waitForWrite := func(want int64) {
		t.Helper()
		testkit.Eventually(t, "key touch to finish", func() bool {
			tch.mu.Lock()
			defer tch.mu.Unlock()
			return writes.Load() >= want && !tch.inFlight["abc"]
		})
	}

	for range 100 {
		tch.used("abc")
	}
	waitForWrite(1)
	if n := writes.Load(); n != 1 {
		t.Fatalf("writes within a minute = %d, want 1", n)
	}
	tch.used("") // ignored
	nowMu.Lock()
	now = now.Add(2 * keyTouchEvery)
	nowMu.Unlock()
	tch.used("abc")
	waitForWrite(2)
	if n := writes.Load(); n != 2 {
		t.Errorf("writes after the interval = %d, want 2", n)
	}
}
