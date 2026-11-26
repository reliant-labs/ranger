// Command server is one task of the kvcache example: an in-memory key-value
// cache that joins a Ranger job through an embedded Slicelet and serves only
// the keys Ranger assigned to it.
//
//	GET /kv/{key}   200 value | 404 miss | 421 not the owner
//	PUT /kv/{key}   204       | 421 not the owner
//	GET /stats      this task's generation, key count and owned share
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/slicelet"
)

func main() {
	if err := run(); err != nil {
		slog.Error("kvcache server failed", "err", err)
		os.Exit(1)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func run() error {
	host, _ := os.Hostname()
	var (
		target    = flag.String("ranger", envOr("RANGER_URL", "http://localhost:8080"), "Ranger server base URL (env RANGER_URL)")
		apiKey    = flag.String("api-key", os.Getenv("RANGER_API_KEY"), "Ranger API key (env RANGER_API_KEY)")
		namespace = flag.String("namespace", envOr("RANGER_NAMESPACE", "default"), "job namespace (env RANGER_NAMESPACE)")
		job       = flag.String("job", envOr("RANGER_JOB", "kvcache"), "job name (env RANGER_JOB)")
		taskID    = flag.String("task-id", envOr("TASK_ID", host), "stable task ID (env TASK_ID, default hostname)")
		listen    = flag.String("listen", envOr("LISTEN_ADDR", ":9000"), "HTTP listen address (env LISTEN_ADDR)")
		advertise = flag.String("advertise", os.Getenv("ADVERTISE_ADDR"), "host:port clients use to reach this task (env ADVERTISE_ADDR, default localhost + listen port)")
		capacity  = flag.Float64("capacity", 1, "relative capacity of this task")
		drain     = flag.Duration("drain-wait", 5*time.Second, "how long to wait for slices to move away on shutdown")
		linger    = flag.Duration("linger", time.Second, "how long to keep answering (421 + owner hint) after the slices moved away, so clients still on the old generation are redirected instead of refused")
	)
	flag.Parse()

	log := slog.Default().With("task", *taskID)

	addr := *advertise
	if addr == "" {
		_, port, err := net.SplitHostPort(*listen)
		if err != nil {
			return fmt.Errorf("parse -listen %q: %w", *listen, err)
		}
		addr = net.JoinHostPort("localhost", port)
	}

	sl, err := slicelet.New(slicelet.Config{
		Config: rangerclient.Config{
			Target: *target,
			APIKey: *apiKey,
			Job:    rangerclient.Job{Namespace: *namespace, Name: *job},
			Logger: log,
		},
		TaskID:   *taskID,
		Address:  addr,
		Capacity: *capacity,
	})
	if err != nil {
		return fmt.Errorf("create slicelet: %w", err)
	}
	cache := newKV(sl, log) // registers OnChange before Start, so the first call is not missed

	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", *listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", *listen, err)
	}
	log.Info("serving", "listen", *listen, "advertise", addr, "job", rangerclient.Job{Namespace: *namespace, Name: *job}.String())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// serve returns slicelet.ErrSuperseded if a newer process took over this
	// task ID; main then exits non-zero so a supervisor restarts or alerts.
	return serve(ctx, sl, cache.Handler(), l, shutdownTimes{drain: *drain, linger: *linger}, log)
}

// shutdownTimes bounds a graceful shutdown.
type shutdownTimes struct {
	drain  time.Duration // wait at most this long for the slices to move away
	linger time.Duration // then keep answering this long before stopping
}

// serve runs the task until ctx is done (the shutdown signal), then shuts
// down gracefully: it asks Ranger to move its slices away while it keeps
// serving, waits up to drain for them to leave, lingers so clients that have
// not seen the new generation yet get a 421 naming the new owner rather than
// a refused connection, then stops serving and deregisters.
//
// If Ranger reports that a newer process registered under this task ID
// (sl.Done closes with sl.Err() == slicelet.ErrSuperseded), this process no
// longer owns any key: serve stops serving at once, skips the drain (there is
// nothing to hand off, and deregistering would evict the newer process) and
// returns the error, so the process exits non-zero.
//
// ctx is only the shutdown signal, not the Slicelet's lifetime. Start's
// context stops heartbeats and the assignment watch when it ends, and a drain
// needs both (the DRAINING heartbeats, and the new generation that moves the
// slices away), so the Slicelet runs until Close instead.
func serve(ctx context.Context, sl *slicelet.Slicelet, h http.Handler, l net.Listener, times shutdownTimes, log *slog.Logger) error {
	if err := sl.Start(context.WithoutCancel(ctx)); err != nil {
		return fmt.Errorf("start slicelet: %w", err)
	}

	srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(l) }()

	select {
	case err := <-errc:
		_ = sl.Close(context.WithoutCancel(ctx))
		return fmt.Errorf("http server: %w", err)
	case <-sl.Done():
		if err := sl.Err(); err != nil {
			stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_ = srv.Shutdown(stopCtx)
			_ = sl.Close(stopCtx)
			return err
		}
	case <-ctx.Done():
	}

	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), times.drain+times.linger+10*time.Second)
	defer cancel()
	log.InfoContext(shutdown, "draining")
	if err := sl.Drain(shutdown); err != nil {
		log.WarnContext(shutdown, "drain request failed; heartbeats will retry it", "err", err)
	}
	released, stopWaiting := context.WithTimeout(shutdown, times.drain)
	if err := sl.WaitReleased(released); err != nil {
		log.WarnContext(shutdown, "slices were not all released in time; shutting down anyway", "err", err)
	} else {
		log.InfoContext(shutdown, "all slices moved away")
		// Clients learn of the new generation a moment after we do.
		lingered := time.NewTimer(times.linger)
		select {
		case <-lingered.C:
		case <-shutdown.Done():
			lingered.Stop()
		}
	}
	stopWaiting()

	if err := srv.Shutdown(shutdown); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.WarnContext(shutdown, "http shutdown", "err", err)
	}
	if err := sl.Close(shutdown); err != nil {
		log.WarnContext(shutdown, "close slicelet", "err", err)
	}
	return nil
}
