// Command backend is the UNMODIFIED application of the Envoy example: an
// in-memory cache with no Ranger code at all. It serves whatever reaches it;
// Ranger's only effect, through Envoy and `ranger extproc`, is that each key
// keeps reaching the same backend, so its cache hit rate climbs — the KV-cache
// affinity an LLM inference server wants for a session.
//
//	GET /kv/{key}   the value; a miss "computes" it (sleeps -miss-latency) and caches it
//	PUT /kv/{key}   stores the body
//	GET /stats      {"name", "requests", "hits", "misses", "keys"}
//	GET /healthz    ok
//
// Every response carries X-Served-By (the backend's name) and X-Cache
// (hit | miss), which the load generator and the e2e test read.
package main

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		slog.Error("backend failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	host, _ := os.Hostname()
	var (
		listen      = flag.String("listen", envOr("LISTEN_ADDR", ":8000"), "listen address (env LISTEN_ADDR)")
		name        = flag.String("name", envOr("NAME", host), "name reported in X-Served-By (env NAME)")
		missLatency = flag.Duration("miss-latency", 2*time.Millisecond, "time a cache miss takes to compute")
		maxKeys     = flag.Int("max-keys", 100_000, "cache capacity (least recently used keys are evicted)")
	)
	flag.Parse()
	c := &cache{name: *name, missLatency: *missLatency, max: *maxKeys, items: map[string]*list.Element{}, lru: list.New()}
	srv := &http.Server{Addr: *listen, Handler: c.handler(), ReadHeaderTimeout: 5 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	slog.InfoContext(ctx, "backend listening", "addr", *listen, "name", *name)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

type entry struct {
	key   string
	value []byte
}

type cache struct {
	name        string
	missLatency time.Duration
	max         int

	requests, hits, misses atomic.Int64

	mu    sync.Mutex
	items map[string]*list.Element
	lru   *list.List
}

func (c *cache) get(key string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[key]; ok {
		c.lru.MoveToFront(e)
		return e.Value.(*entry).value, true
	}
	return nil, false
}

func (c *cache) put(key string, v []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[key]; ok {
		e.Value.(*entry).value = v
		c.lru.MoveToFront(e)
		return
	}
	c.items[key] = c.lru.PushFront(&entry{key: key, value: v})
	for c.lru.Len() > c.max {
		old := c.lru.Back()
		c.lru.Remove(old)
		delete(c.items, old.Value.(*entry).key)
	}
}

func (c *cache) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok\n") })
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		c.mu.Lock()
		keys := c.lru.Len()
		c.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"name": c.name, "requests": c.requests.Load(), "hits": c.hits.Load(), "misses": c.misses.Load(), "keys": keys,
		})
	})
	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		c.requests.Add(1)
		key := r.PathValue("key")
		w.Header().Set("X-Served-By", c.name)
		v, ok := c.get(key)
		if ok {
			c.hits.Add(1)
			w.Header().Set("X-Cache", "hit")
		} else {
			c.misses.Add(1)
			w.Header().Set("X-Cache", "miss")
			time.Sleep(c.missLatency)
			v = []byte("value-of-" + key)
			c.put(key, v)
		}
		_, _ = w.Write(v)
	})
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		c.requests.Add(1)
		w.Header().Set("X-Served-By", c.name)
		b, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		c.put(r.PathValue("key"), b)
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}
