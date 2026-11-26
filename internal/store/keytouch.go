package store

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

const (
	// keyTouchEvery is how often one process records a key's last use.
	keyTouchEvery = time.Minute
	// keyTouchTimeout bounds one background last-use write.
	keyTouchTimeout = 5 * time.Second
	// keyTouchMaxTracked bounds the per-process memory of when each key was
	// last recorded; past it the table is reset (costing at most one extra
	// write per key).
	keyTouchMaxTracked = 100_000
)

// keyToucher records API key use best-effort: at most once per keyTouchEvery
// per key, on its own goroutine, never failing or delaying the request that
// used the key.
type keyToucher struct {
	write func(ctx context.Context, prefix string) error
	now   func() time.Time

	mu       sync.Mutex
	last     map[string]time.Time
	inFlight map[string]bool
}

func newKeyToucher(write func(ctx context.Context, prefix string) error) *keyToucher {
	return &keyToucher{write: write, now: time.Now, last: map[string]time.Time{}, inFlight: map[string]bool{}}
}

// used notes that the key with prefix authenticated a request, starting a
// background write when the key was not recorded within keyTouchEvery.
func (t *keyToucher) used(prefix string) {
	if prefix == "" {
		return
	}
	now := t.now()
	t.mu.Lock()
	if t.inFlight[prefix] || now.Sub(t.last[prefix]) < keyTouchEvery {
		t.mu.Unlock()
		return
	}
	if len(t.last) >= keyTouchMaxTracked {
		t.last = map[string]time.Time{}
	}
	t.last[prefix] = now
	t.inFlight[prefix] = true
	t.mu.Unlock()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), keyTouchTimeout)
		defer cancel()
		if err := t.write(ctx, prefix); err != nil {
			slog.Default().Debug("recording API key last use failed", "key_prefix", prefix, "error", err)
		}
		t.mu.Lock()
		delete(t.inFlight, prefix)
		t.mu.Unlock()
	}()
}
