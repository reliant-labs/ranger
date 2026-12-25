// Command client is the kvcache example's load generator. It uses a Router to
// route every key to the task that owns it, retries on 421 Misdirected Request
// after waiting for a newer assignment, and prints throughput, misroutes and
// how requests spread across tasks.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/reliant-labs/forge/pkg/observe"

	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/routing"
)

func main() {
	if err := run(); err != nil {
		slog.Error("kvcache client failed", "err", err)
		os.Exit(1)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// stats is one worker's counters, merged at the end so the hot loop shares
// nothing but the Router.
type stats struct {
	ok, misroutes, retried, errs uint64
	perTask                      map[string]uint64
}

// liveCounts counts successful requests per task for the progress lines; the
// workers' own stats are not safe to read while they run.
type liveCounts struct{ m sync.Map } // task ID -> *atomic.Uint64

func (l *liveCounts) add(task string) {
	if l == nil {
		return
	}
	n, ok := l.m.Load(task)
	if !ok {
		n, _ = l.m.LoadOrStore(task, new(atomic.Uint64))
	}
	n.(*atomic.Uint64).Add(1)
}

func (l *liveCounts) snapshot() map[string]uint64 {
	out := map[string]uint64{}
	l.m.Range(func(k, v any) bool {
		out[k.(string)] = v.(*atomic.Uint64).Load()
		return true
	})
	return out
}

// formatShares renders one interval's requests per task as each task's share
// and the busiest task's load over the mean (1.00 is perfectly even). Tasks
// that served nothing in the interval (gone, or drained) are left out.
func formatShares(delta map[string]uint64) string {
	tasks := make([]string, 0, len(delta))
	var total, busiest uint64
	for t, n := range delta {
		if n == 0 {
			continue
		}
		tasks = append(tasks, t)
		total += n
		busiest = max(busiest, n)
	}
	if total == 0 {
		return ""
	}
	sort.Strings(tasks)
	parts := make([]string, 0, len(tasks))
	for _, t := range tasks {
		parts = append(parts, fmt.Sprintf("%s %.0f%%", t, 100*float64(delta[t])/float64(total)))
	}
	mean := float64(total) / float64(len(tasks))
	return fmt.Sprintf("max/mean %.2f  %s", float64(busiest)/mean, strings.Join(parts, " "))
}

func run() error {
	var (
		target      = flag.String("ranger", envOr("RANGER_URL", "http://localhost:8080"), "Ranger server base URL (env RANGER_URL)")
		apiKey      = flag.String("api-key", os.Getenv("RANGER_API_KEY"), "Ranger API key (env RANGER_API_KEY)")
		namespace   = flag.String("namespace", envOr("RANGER_NAMESPACE", "default"), "job namespace (env RANGER_NAMESPACE)")
		job         = flag.String("job", envOr("RANGER_JOB", "kvcache"), "job name (env RANGER_JOB)")
		keys        = flag.Int("keys", 100000, "size of the key population")
		zipf        = flag.Float64("zipf", 0, "Zipf skew exponent (must be > 1, e.g. 1.2); 0 means uniform keys")
		concurrency = flag.Int("concurrency", 16, "concurrent workers")
		duration    = flag.Duration("duration", 30*time.Second, "how long to run (0 = until interrupted)")
		writeRatio  = flag.Float64("write-ratio", 0.1, "fraction of requests that are PUTs")
		report      = flag.Duration("report", 5*time.Second, "interval between throughput lines")
		wait        = flag.Duration("retry-wait", 2*time.Second, "how long a 421 waits for a newer assignment, and is retried while the new owner answers 421 too")
	)
	flag.Parse()
	if *zipf != 0 && *zipf <= 1 {
		return fmt.Errorf("-zipf must be > 1 (or 0 for uniform), got %v", *zipf)
	}
	if *keys < 1 || *concurrency < 1 {
		return fmt.Errorf("-keys and -concurrency must be positive")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	// ctx is the run's deadline, not the Router's lifetime: the Router follows
	// the assignment until the deferred Close, so the end of the run is not
	// reported as a watch that stopped early.
	ck, err := routing.New(routing.Config{Config: rangerclient.Config{
		Target: *target,
		APIKey: *apiKey,
		Job:    rangerclient.Job{Namespace: *namespace, Name: *job},
	}})
	if err != nil {
		return fmt.Errorf("create routing: %w", err)
	}
	if err := ck.Start(context.WithoutCancel(ctx)); err != nil {
		return fmt.Errorf("start routing: %w", err)
	}
	defer ck.Close()
	readyCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = ck.Ready(readyCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("waiting for the first assignment (is the job created and are any servers running?): %w", err)
	}
	fmt.Printf("routing %s at generation %d\n", rangerclient.Job{Namespace: *namespace, Name: *job}, ck.Generation())

	// The default transport keeps only 2 idle connections per host, which would
	// make every worker redial; size the pool to the workers instead.
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = *concurrency
	httpc := observe.NewHTTPClient(observe.HTTPClientOptions{Timeout: 5 * time.Second, Base: tr})
	c := &client{ck: ck, http: httpc, wait: *wait, writeRatio: *writeRatio, live: &liveCounts{}}

	var total atomic.Uint64
	results := make([]*stats, *concurrency)
	var wg sync.WaitGroup
	for i := range results {
		results[i] = &stats{perTask: map[string]uint64{}}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(i) + 1))
			pick := keyPicker(rng, *keys, *zipf)
			for ctx.Err() == nil {
				c.do(ctx, rng, fmt.Sprintf("user:%d", pick()), results[i])
				total.Add(1)
			}
		}(i)
	}

	start := time.Now()
	tick := time.NewTicker(*report)
	defer tick.Stop()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	last, lastAt, lastPer := uint64(0), start, map[string]uint64{}
loop:
	for {
		select {
		case <-tick.C:
			n, now, per := total.Load(), time.Now(), c.live.snapshot()
			delta := make(map[string]uint64, len(per))
			for t, v := range per {
				delta[t] = v - lastPer[t]
			}
			fmt.Printf("%6.1fs  %8.0f req/s  generation %-4d %s\n", now.Sub(start).Seconds(), float64(n-last)/now.Sub(lastAt).Seconds(), ck.Generation(), formatShares(delta))
			last, lastAt, lastPer = n, now, per
		case <-done:
			break loop
		}
	}
	printSummary(results, time.Since(start), ck.Generation())
	return nil
}

// keyPicker returns a function yielding key numbers in [0, n): uniform when
// skew is 0, otherwise Zipf-distributed (a few keys are very hot).
func keyPicker(rng *rand.Rand, n int, skew float64) func() int {
	if skew == 0 {
		return func() int { return rng.Intn(n) }
	}
	z := rand.NewZipf(rng, skew, 1, uint64(n-1))
	return func() int { return int(z.Uint64()) }
}

type client struct {
	ck         *routing.Router
	http       *http.Client
	wait       time.Duration
	writeRatio float64
	live       *liveCounts // nil: no progress counts
}

// retryPause spaces the retries of a request that keeps getting a 421.
const retryPause = 10 * time.Millisecond

// do sends one request. After a 421 it waits for a newer assignment and retries;
// if the new owner answers 421 too, having not heard of the move yet, it keeps
// trying until the retry wait is over.
func (c *client) do(ctx context.Context, rng *rand.Rand, key string, st *stats) {
	method := http.MethodGet
	body := ""
	if rng.Float64() < c.writeRatio {
		method, body = http.MethodPut, "value-of-"+key
	}

	route, ok := c.ck.RouteString(key)
	if !ok {
		st.errs++
		return
	}
	code, err := c.send(ctx, method, route.Address, key, body)
	if err == nil && code == http.StatusMisdirectedRequest {
		st.misroutes++
		st.retried++
		// Our assignment is stale: wait for a newer one, then route again.
		deadline := time.Now().Add(c.wait)
		c.waitNewer(ctx, route.Generation)
		for {
			if route, ok = c.ck.RouteString(key); !ok {
				st.errs++
				return
			}
			code, err = c.send(ctx, method, route.Address, key, body)
			if err != nil || code != http.StatusMisdirectedRequest || ctx.Err() != nil || !time.Now().Before(deadline) {
				break
			}
			time.Sleep(retryPause)
		}
	}
	switch {
	case ctx.Err() != nil:
		// Shutting down: do not count a request the deadline cut short.
	case err != nil || (code != http.StatusOK && code != http.StatusNoContent && code != http.StatusNotFound):
		st.errs++
	default:
		st.ok++
		st.perTask[string(route.TaskID)]++
		c.live.add(string(route.TaskID))
	}
}

func (c *client) send(ctx context.Context, method, addr, key, body string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+"/kv/"+key, strings.NewReader(body))
	if err != nil {
		return 0, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

// waitNewer blocks until the Router holds an assignment newer than gen, up to
// the retry wait. If none arrives the retry goes ahead on what the Router has:
// the 421 may have come from a server that is itself behind.
func (c *client) waitNewer(ctx context.Context, gen uint64) {
	ctx, cancel := context.WithTimeout(ctx, c.wait)
	defer cancel()
	_ = c.ck.WaitGeneration(ctx, gen+1)
}

func printSummary(all []*stats, elapsed time.Duration, gen uint64) {
	var sum stats
	perTask := map[string]uint64{}
	for _, s := range all {
		sum.ok += s.ok
		sum.misroutes += s.misroutes
		sum.retried += s.retried
		sum.errs += s.errs
		for t, n := range s.perTask {
			perTask[t] += n
		}
	}
	fmt.Printf("\n%d ok, %d errors in %.1fs (%.0f req/s), final generation %d\n",
		sum.ok, sum.errs, elapsed.Seconds(), float64(sum.ok)/elapsed.Seconds(), gen)
	fmt.Printf("misroutes (421): %d, retried: %d\n", sum.misroutes, sum.retried)

	tasks := make([]string, 0, len(perTask))
	for t := range perTask {
		tasks = append(tasks, t)
	}
	sort.Strings(tasks)
	fmt.Println("requests per task:")
	var max uint64
	for _, t := range tasks {
		if perTask[t] > max {
			max = perTask[t]
		}
	}
	for _, t := range tasks {
		bar := ""
		if max > 0 {
			bar = strings.Repeat("#", int(40*perTask[t]/max))
		}
		share := 0.0
		if sum.ok > 0 {
			share = 100 * float64(perTask[t]) / float64(sum.ok)
		}
		fmt.Printf("  %-20s %9d  %5.1f%%  %s\n", t, perTask[t], share, bar)
	}
}
