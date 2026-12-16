package adapter_test

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	adapterv1 "github.com/reliant-labs/ranger/gen/ranger/adapter/v1"
	"github.com/reliant-labs/ranger/gen/ranger/adapter/v1/adapterv1connect"
	"github.com/reliant-labs/ranger/internal/adapter"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

// Benchmarks of one Route through the adapter over its unix socket, with a
// gRPC client (connect-go speaking the gRPC protocol, as grpcio does), on an
// assignment of 100k ranges over 1,000 tasks, 3 replicas each. Run:
//
//	go test -run '^$' -bench . -benchtime 20000x ./internal/adapter/
//
// docs/design/adapter.md, "Measured", records the numbers.

func benchAssignment() *keyspace.Assignment {
	const ranges, tasks = 100_000, 1_000
	rs := make([]keyspace.RangeAssignment, ranges)
	for i := range rs {
		rs[i] = rangertest.RangeAssignment(uint64(i)*(keyspace.Size/ranges),
			rangertest.Rep("t"+strconv.Itoa(i%tasks), 1),
			rangertest.Rep("t"+strconv.Itoa((i+1)%tasks), 1),
			rangertest.Rep("t"+strconv.Itoa((i+2)%tasks), 1))
	}
	return rangertest.Assignment(1, rs...)
}

func benchHarness(b *testing.B) *harness {
	b.Helper()
	h := newHarness(b, harnessOpts{mode: adapter.ModeRouter})
	h.fake.Publish(benchAssignment())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := h.router.GetStatus(ctx, &adapterv1.RouterServiceGetStatusRequest{WaitReady: true}); err != nil {
		b.Fatal(err)
	}
	return h
}

func reportPercentiles(b *testing.B, d []time.Duration) {
	slices.Sort(d)
	b.ReportMetric(float64(d[len(d)/2].Nanoseconds()), "p50-ns")
	b.ReportMetric(float64(d[len(d)*99/100].Nanoseconds()), "p99-ns")
}

// BenchmarkRouteUnixSocket: one client, one call at a time.
func BenchmarkRouteUnixSocket(b *testing.B) {
	h := benchHarness(b)
	ctx := context.Background()
	d := make([]time.Duration, 0, b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		if _, err := h.router.Route(ctx, &adapterv1.RouteRequest{Key: text("user:" + strconv.Itoa(i))}); err != nil {
			b.Fatal(err)
		}
		d = append(d, time.Since(start))
	}
	b.StopTimer()
	reportPercentiles(b, d)
}

// BenchmarkRouteUnixSocketParallel: 8 concurrent callers on one connection,
// as a threaded application server would.
func BenchmarkRouteUnixSocketParallel(b *testing.B) {
	h := benchHarness(b)
	ctx := context.Background()
	const workers = 8
	var mu sync.Mutex
	d := make([]time.Duration, 0, b.N)
	var wg sync.WaitGroup
	per := b.N/workers + 1
	b.ResetTimer()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			mine := make([]time.Duration, 0, per)
			for i := 0; i < per; i++ {
				start := time.Now()
				if _, err := h.router.Route(ctx, &adapterv1.RouteRequest{Key: text("u" + strconv.Itoa(w) + ":" + strconv.Itoa(i))}); err != nil {
					b.Error(err)
					return
				}
				mine = append(mine, time.Since(start))
			}
			mu.Lock()
			d = append(d, mine...)
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	b.StopTimer()
	reportPercentiles(b, d)
}

// BenchmarkRouteBatch100: 100 keys per call.
func BenchmarkRouteBatch100(b *testing.B) {
	h := benchHarness(b)
	ctx := context.Background()
	keys := make([]*adapterv1.Key, 100)
	for i := range keys {
		keys[i] = text("user:" + strconv.Itoa(i))
	}
	d := make([]time.Duration, 0, b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		if _, err := h.router.RouteBatch(ctx, &adapterv1.RouteBatchRequest{Keys: keys}); err != nil {
			b.Fatal(err)
		}
		d = append(d, time.Since(start))
	}
	b.StopTimer()
	reportPercentiles(b, d)
}

// BenchmarkRouteConnectJSON: the same call with the Connect protocol and
// JSON, what curl or a plain HTTP client sends.
func BenchmarkRouteConnectJSON(b *testing.B) {
	h := benchHarness(b)
	client := adapterv1connect.NewRouterServiceClient(connect.NewClient(
		connecthttp.NewTransport(unixClient(h.sock), "http://adapter", connecthttp.WithProtoJSON())))
	ctx := context.Background()
	d := make([]time.Duration, 0, b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		if _, err := client.Route(ctx, &adapterv1.RouteRequest{Key: text("user:" + strconv.Itoa(i))}); err != nil {
			b.Fatal(err)
		}
		d = append(d, time.Since(start))
	}
	b.StopTimer()
	reportPercentiles(b, d)
}
