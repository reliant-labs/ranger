//go:build e2e

// Command leaseprobe is the task process of the LEASED-consistency e2e test
// (e2e/jobs/leased_test.go): a Rangelet that joins a job and reports, on
// stdout, the spans of time during which it DEFINITELY served each of a fixed
// set of probe keys. The test runs several, kills, stalls and restarts them,
// and checks that no two processes' spans for one key overlap.
//
// A span is reported as "span <key> <start> <end>" (Unix nanoseconds, the
// host's clock, which every probe on the host shares) and re-reported with a
// later end while it stays open, so a process killed with SIGKILL has
// reported its ownership up to its last flush. start is read just after a
// Handle that owned the key was taken, end just before a Continuous check
// that still held: the process served the key throughout [start, end].
//
// Configuration is by environment: RANGER_TARGET, RANGER_API_KEY, RANGER_JOB
// (namespace/name), TASK_ID, PROBE_KEYS (count). SIGTERM closes the Rangelet
// gracefully (drop the lease, deregister) and exits.
package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

const (
	sampleEvery = time.Millisecond
	flushEvery  = 20 * time.Millisecond
)

type span struct {
	open       bool
	h          rangelet.Handle
	start, end int64
}

func main() {
	ns, name, _ := strings.Cut(os.Getenv("RANGER_JOB"), "/")
	n, err := strconv.Atoi(os.Getenv("PROBE_KEYS"))
	if err != nil || n <= 0 {
		n = 32
	}
	sl, err := rangelet.New(rangelet.Config{
		Config: rangerclient.Config{
			Target: os.Getenv("RANGER_TARGET"),
			APIKey: os.Getenv("RANGER_API_KEY"),
			Job:    rangerclient.Job{Namespace: ns, Name: name},
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Backoff: rangerclient.Backoff{
				Initial: 20 * time.Millisecond, Max: 200 * time.Millisecond,
			},
		},
		TaskID:  os.Getenv("TASK_ID"),
		Address: os.Getenv("TASK_ID") + ":1",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "leaseprobe:", err)
		os.Exit(2)
	}
	if err := sl.Start(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "leaseprobe:", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	out := bufio.NewWriter(os.Stdout)
	var mu sync.Mutex
	emit := func(format string, args ...any) {
		mu.Lock()
		_, _ = fmt.Fprintf(out, format+"\n", args...)
		mu.Unlock()
	}
	emit("ready %d", os.Getpid())

	keys := make([]string, n)
	for i := range keys {
		keys[i] = "probe-" + strconv.Itoa(i)
	}
	spans := make([]span, n)
	flush := func(all bool) {
		for i := range spans {
			if sp := spans[i]; sp.start != 0 && (sp.open || all) {
				emit("span %d %d %d", i, sp.start, sp.end)
			}
		}
		mu.Lock()
		_ = out.Flush()
		mu.Unlock()
	}

	tick := time.NewTicker(sampleEvery)
	defer tick.Stop()
	lastFlush := time.Now()
	for {
		select {
		case <-ctx.Done():
			_ = sl.Close(context.Background())
			for i := range spans {
				spans[i].open = false
			}
			flush(false)
			emit("closed")
			flush(false)
			return
		case <-sl.Done():
			flush(false)
			return
		case <-tick.C:
		}
		for i, k := range keys {
			sp := &spans[i]
			if !sp.open {
				h := sl.HandleString(k)
				if t1 := time.Now().UnixNano(); h.Owned() {
					*sp = span{open: true, h: h, start: t1, end: t1}
				}
				continue
			}
			t2 := time.Now().UnixNano()
			if sp.h.Continuous() {
				sp.end = t2
				continue
			}
			emit("span %d %d %d", i, sp.start, sp.end)
			*sp = span{}
		}
		if time.Since(lastFlush) >= flushEvery {
			flush(false)
			lastFlush = time.Now()
		}
	}
}
