package store

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestKeyToucherThrottles(t *testing.T) {
	var (
		writes atomic.Int64
		wg     sync.WaitGroup
	)
	now := time.Unix(1000, 0)
	var nowMu sync.Mutex
	tch := newKeyToucher(func(context.Context, string) error {
		writes.Add(1)
		wg.Done()
		return nil
	})
	tch.now = func() time.Time { nowMu.Lock(); defer nowMu.Unlock(); return now }

	wg.Add(1)
	for range 100 {
		tch.used("abc")
	}
	wg.Wait()
	if n := writes.Load(); n != 1 {
		t.Fatalf("writes within a minute = %d, want 1", n)
	}
	tch.used("") // ignored
	nowMu.Lock()
	now = now.Add(2 * keyTouchEvery)
	nowMu.Unlock()
	wg.Add(1)
	tch.used("abc")
	wg.Wait()
	if n := writes.Load(); n != 2 {
		t.Errorf("writes after the interval = %d, want 2", n)
	}
}
