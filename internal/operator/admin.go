package operator

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"time"
)

const (
	adminReadHeaderTimeout = 5 * time.Second
	adminShutdownTimeout   = 2 * time.Second
)

// ReadyFunc reports whether the operator can take traffic, with a short reason
// shown while it cannot.
type ReadyFunc func() (ready bool, why string)

// AdminHandler serves the operator's admin endpoints:
//
//   - /healthz: the process is up and serving. It never depends on the API
//     server or Ranger, so a Kubernetes outage cannot make the kubelet restart
//     a healthy operator in a loop.
//   - /readyz: the informer caches have synced, or this replica is standing
//     by for the leader-election Lease (a follower is ready: it has nothing to
//     do until the leader dies, and a rollout must not wait on it).
//   - /metrics: the OpenTelemetry Prometheus handler, when metrics is non-nil.
//
// There is deliberately no pprof: the admin port is reachable on the pod IP.
func AdminHandler(ready ReadyFunc, metrics http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		ok, why := true, ""
		if ready != nil {
			ok, why = ready()
		}
		if !ok {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "not ready: "+why+"\n")
			return
		}
		_, _ = io.WriteString(w, "ok\n")
	})
	if metrics != nil {
		mux.Handle("GET /metrics", metrics)
	}
	return mux
}

// serveAdmin serves h on l until ctx ends, then shuts the server down. It
// returns a serve error other than the expected close.
func serveAdmin(ctx context.Context, l net.Listener, h http.Handler) error {
	srv := &http.Server{Handler: h, ReadHeaderTimeout: adminReadHeaderTimeout}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(l) }()
	select {
	case err := <-errc:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), adminShutdownTimeout)
		defer cancel()
		_ = srv.Shutdown(sctx)
		<-errc
		return nil
	}
}
