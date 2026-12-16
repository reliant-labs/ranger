package drain_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/internal/drain"
)

// task records the order of calls and blocks Ready/WaitReleased as told.
type task struct {
	mu    sync.Mutex
	calls []string

	drainErr, readyErr, releasedErr, closeErr error
	// block makes Ready (or WaitReleased) wait for ctx instead of returning.
	blockReady, blockReleased bool
	closeCtx                  context.Context
}

func (k *task) rec(s string) {
	k.mu.Lock()
	k.calls = append(k.calls, s)
	k.mu.Unlock()
}

func (k *task) order() string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return strings.Join(k.calls, ",")
}

func (k *task) Drain(context.Context) error { k.rec("drain"); return k.drainErr }

func (k *task) Ready(ctx context.Context) error {
	k.rec("ready")
	if k.blockReady {
		<-ctx.Done()
		return ctx.Err()
	}
	return k.readyErr
}

func (k *task) WaitReleased(ctx context.Context) error {
	k.rec("released")
	if k.blockReleased {
		<-ctx.Done()
		return ctx.Err()
	}
	return k.releasedErr
}

func (k *task) Close(ctx context.Context) error {
	k.rec("close")
	k.closeCtx = ctx
	return k.closeErr
}

func logger() (*slog.Logger, *bytes.Buffer) {
	var b bytes.Buffer
	return slog.New(slog.NewTextHandler(&b, nil)), &b
}

func TestRunDrainsWaitsAndLingers(t *testing.T) {
	k := &task{}
	log, _ := logger()
	const linger = 150 * time.Millisecond
	start := time.Now()
	if !drain.Run(context.Background(), k, time.Second, linger, log) {
		t.Fatal("Run = false, want true when every range was released")
	}
	if got := k.order(); got != "drain,ready,released" {
		t.Errorf("calls = %s, want drain,ready,released (Ready before WaitReleased)", got)
	}
	if d := time.Since(start); d < linger {
		t.Errorf("returned after %v, before the %v linger", d, linger)
	}
}

func TestRunLingerEndsWithContext(t *testing.T) {
	k := &task{}
	log, _ := logger()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if !drain.Run(ctx, k, time.Second, time.Hour, log) {
		t.Fatal("Run = false, want true")
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("an hour of linger outlived its context by %v", d)
	}
}

func TestRunTimesOut(t *testing.T) {
	for name, k := range map[string]*task{
		"first assignment never arrives": {blockReady: true},
		"ranges never released":          {blockReleased: true},
	} {
		t.Run(name, func(t *testing.T) {
			log, out := logger()
			start := time.Now()
			if drain.Run(context.Background(), k, 50*time.Millisecond, time.Hour, log) {
				t.Fatal("Run = true, want false on timeout")
			}
			if d := time.Since(start); d > 5*time.Second {
				t.Errorf("Run took %v: it lingered after a timeout", d)
			}
			if !strings.Contains(out.String(), "not all released in time") && !strings.Contains(out.String(), "were not all released in time") {
				t.Errorf("no timeout warning logged:\n%s", out)
			}
		})
	}
}

func TestRunZeroTimeoutSkipsWaitAndLinger(t *testing.T) {
	k := &task{blockReady: true, blockReleased: true}
	log, _ := logger()
	start := time.Now()
	if drain.Run(context.Background(), k, 0, time.Hour, log) {
		t.Fatal("Run = true with a zero timeout")
	}
	if got := k.order(); got != "drain" {
		t.Errorf("calls = %s, want only drain", got)
	}
	if time.Since(start) > 5*time.Second {
		t.Error("a zero timeout waited")
	}
}

func TestRunContinuesAfterADrainError(t *testing.T) {
	k := &task{drainErr: errors.New("boom")}
	log, out := logger()
	if !drain.Run(context.Background(), k, time.Second, 0, log) {
		t.Fatal("Run = false: a failed Drain request must not stop the wait (heartbeats retry it)")
	}
	if !strings.Contains(out.String(), "boom") {
		t.Errorf("the drain error was not logged:\n%s", out)
	}
}

func TestRunReadyErrorCountsAsTimeout(t *testing.T) {
	k := &task{readyErr: errors.New("never ready")}
	log, _ := logger()
	if drain.Run(context.Background(), k, time.Second, time.Hour, log) {
		t.Fatal("Run = true although Ready failed")
	}
	if got := k.order(); got != "drain,ready" {
		t.Errorf("calls = %s: WaitReleased must not run after Ready failed", got)
	}
}

func TestDeregisterIsBoundedAndLogsFailure(t *testing.T) {
	k := &task{closeErr: errors.New("ranger unreachable")}
	log, out := logger()
	drain.Deregister(context.Background(), k, log)
	if k.order() != "close" {
		t.Fatalf("calls = %s", k.order())
	}
	dl, ok := k.closeCtx.Deadline()
	if !ok || time.Until(dl) > drain.CloseTimeout {
		t.Errorf("Close's context deadline = %v, %v; want within %v", dl, ok, drain.CloseTimeout)
	}
	if !strings.Contains(out.String(), "ranger unreachable") {
		t.Errorf("the failure was not logged:\n%s", out)
	}
	k2 := &task{}
	log2, out2 := logger()
	drain.Deregister(context.Background(), k2, log2)
	if strings.Contains(out2.String(), "failed") {
		t.Errorf("a clean deregistration logged a failure:\n%s", out2)
	}
}
