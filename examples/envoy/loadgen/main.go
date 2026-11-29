// Command loadgen drives the Envoy example: it sends GET /kv/{key} through
// Envoy with Zipf-skewed keys (a few hot keys, a long tail) and prints, every
// interval, how the requests spread over the backends and each backend's
// cache hit rate. With Ranger routing, the hit rate climbs toward 100% (each
// key keeps reaching the backend that cached it), and as Ranger rebalances by
// measured load the request shares converge even though the key popularity
// is skewed.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

func main() {
	var (
		target      = flag.String("target", envOr("TARGET", "http://localhost:10000"), "Envoy listener base URL (env TARGET)")
		keys        = flag.Uint64("keys", 10_000, "distinct keys")
		zipfS       = flag.Float64("zipf", 1.1, "Zipf exponent s (> 1); higher is more skewed")
		concurrency = flag.Int("concurrency", 16, "concurrent requesters")
		rate        = flag.Float64("rate", 500, "requests per second in total (0 = as fast as possible)")
		interval    = flag.Duration("interval", 5*time.Second, "report interval")
		duration    = flag.Duration("duration", 0, "stop after this long (0 = until interrupted)")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	st := &stats{by: map[string]*counts{}}
	//forge:lint-disable-next-line forge-tracing-raw-http-client: a standalone example load generator outside any traced service
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: *concurrency}}
	var tick <-chan time.Time
	if *rate > 0 {
		t := time.NewTicker(time.Duration(float64(time.Second) / *rate))
		defer t.Stop()
		tick = t.C
	}
	var wg sync.WaitGroup
	for i := range *concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			z := rand.NewZipf(rand.New(rand.NewPCG(uint64(i), uint64(time.Now().UnixNano()))), *zipfS, 1, *keys-1)
			for ctx.Err() == nil {
				if tick != nil {
					select {
					case <-tick:
					case <-ctx.Done():
						return
					}
				}
				st.record(get(ctx, client, fmt.Sprintf("%s/kv/key-%d", strings.TrimRight(*target, "/"), z.Uint64())))
			}
		}()
	}
	report := time.NewTicker(*interval)
	defer report.Stop()
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			st.print(os.Stdout)
			return
		case <-report.C:
			st.print(os.Stdout)
		}
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

type result struct {
	backend string
	hit     bool
	err     bool
}

func get(ctx context.Context, c *http.Client, url string) result {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return result{err: true}
	}
	resp, err := c.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "request failed", "err", err)
		}
		return result{err: true}
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return result{err: true}
	}
	return result{backend: resp.Header.Get("X-Served-By"), hit: resp.Header.Get("X-Cache") == "hit"}
}

type counts struct{ requests, hits int }

// stats counts requests per backend over one report interval.
type stats struct {
	mu     sync.Mutex
	by     map[string]*counts
	errors int
}

func (s *stats) record(r result) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.err {
		s.errors++
		return
	}
	c := s.by[r.backend]
	if c == nil {
		c = &counts{}
		s.by[r.backend] = c
	}
	c.requests++
	if r.hit {
		c.hits++
	}
}

// print writes the interval's spread and resets it.
func (s *stats) print(w io.Writer) {
	s.mu.Lock()
	by, errs := s.by, s.errors
	s.by, s.errors = map[string]*counts{}, 0
	s.mu.Unlock()
	total := 0
	names := make([]string, 0, len(by))
	for n, c := range by {
		total += c.requests
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	_, _ = fmt.Fprintf(&b, "%s  %d requests, %d errors |", time.Now().Format("15:04:05"), total, errs)
	for _, n := range names {
		c := by[n]
		_, _ = fmt.Fprintf(&b, "  %s %4.1f%% (hit %3.0f%%)", n, 100*float64(c.requests)/float64(max(total, 1)), 100*float64(c.hits)/float64(max(c.requests, 1)))
	}
	_, _ = fmt.Fprintln(w, b.String())
}
