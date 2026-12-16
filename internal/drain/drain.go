// Package drain is the graceful exit of a task that a process runs on an
// application's behalf (`ranger sidecar`, `ranger adapter`): tell Ranger the
// task is leaving, wait until every range it served has moved away, linger
// so routers still on the old generation finish their requests, and only
// then deregister. Every step is bounded. The application keeps serving
// throughout; it is the routers that stop sending it traffic.
package drain

import (
	"context"
	"log/slog"
	"time"
)

// CloseTimeout bounds the final deregistration (and the Drain request
// itself) on top of the drain wait and linger.
const CloseTimeout = 10 * time.Second

// Task is what draining needs of a rangelet.Rangelet.
type Task interface {
	Drain(ctx context.Context) error
	Ready(ctx context.Context) error
	WaitReleased(ctx context.Context) error
	Close(ctx context.Context) error
}

// Run drains t: Drain (DRAINING heartbeats from now on), wait at most
// timeout for the task to serve no range, then linger. It returns false if
// the ranges were not all released in time (the task is still draining; the
// caller proceeds regardless). A zero timeout skips the wait and the linger.
// ctx bounds the whole sequence.
func Run(ctx context.Context, t Task, timeout, linger time.Duration, log *slog.Logger) (released bool) {
	log.InfoContext(ctx, "phase: drain")
	if err := t.Drain(ctx); err != nil {
		log.WarnContext(ctx, "drain request failed; heartbeats will retry it", "err", err)
	}
	if timeout <= 0 {
		return false
	}
	// WaitReleased answers "released" before the first assignment arrives,
	// and registration can precede it: a shutdown in that gap would take an
	// unknown ownership for "everything moved away" and linger behind a
	// release that never happened. So the first assignment is waited for
	// too, inside the same timeout; if it never comes, that is a drain
	// timeout like any other.
	waitCtx, stopWaiting := context.WithTimeout(ctx, timeout)
	err := t.Ready(waitCtx)
	if err == nil {
		err = t.WaitReleased(waitCtx)
	}
	stopWaiting()
	if err != nil {
		log.WarnContext(ctx, "phase: wait released: ranges were not all released in time; deregistering anyway", "timeout", timeout, "err", err)
		return false
	}
	log.InfoContext(ctx, "phase: wait released: all ranges moved away", "lingering", linger)
	// Routers learn of the new generation a moment after we do.
	tm := time.NewTimer(linger)
	defer tm.Stop()
	select {
	case <-tm.C:
	case <-ctx.Done():
	}
	return true
}

// Deregister is the last step of leaving: Close, bounded by CloseTimeout.
func Deregister(ctx context.Context, t Task, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(ctx, CloseTimeout)
	defer cancel()
	log.InfoContext(ctx, "phase: deregister")
	if err := t.Close(ctx); err != nil {
		log.WarnContext(ctx, "deregister failed; ranger will drop the task when its heartbeats stop", "err", err)
	}
}
