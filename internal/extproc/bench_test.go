package extproc

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
	"github.com/reliant-labs/ranger/pkg/routing"
)

// Benchmarks of the request path, reported in docs/design/envoy.md:
//
//	go test -run '^$' -bench . -benchtime 200000x ./internal/extproc/
//
// The assignment is a realistic large one — 1,000 tasks x 100 ranges each,
// 100k ranges — requests carry ~10 headers, like a browser's, and the route
// records load (the Router reports it every 5s in the background).

const benchTasks, benchRangesPerTask = 1000, 100

func benchAssignment() *keyspace.Assignment {
	n := benchTasks * benchRangesPerTask
	a := &keyspace.Assignment{Generation: 1, Tasks: map[keyspace.TaskID]keyspace.Task{}, Ranges: make([]keyspace.RangeAssignment, n)}
	for i := range benchTasks {
		id := keyspace.TaskID("task-" + strconv.Itoa(i))
		a.Tasks[id] = keyspace.Task{ID: id, Address: fmt.Sprintf("10.%d.%d.%d:8000", i/65536, (i/256)%256, i%256)}
	}
	for i := range n {
		a.Ranges[i] = keyspace.RangeAssignment{
			Start:    uint64(i) * (keyspace.Size / uint64(n)),
			Replicas: []keyspace.Replica{{Task: keyspace.TaskID("task-" + strconv.Itoa((i*7919)%benchTasks))}},
		}
	}
	return a
}

func benchServer(b *testing.B) *Server {
	b.Helper()
	fake := rangertest.New(b)
	f, err := ParseFile([]byte(`
jobs: [{name: test/job}]
routes:
  - name: kv
    job: test/job
    match: {path_prefix: /kv/}
    key: [{header: x-session-id}, {path_segment: 1}]
`))
	if err != nil {
		b.Fatal(err)
	}
	srv, err := New(Options{
		Routes: f, Ranger: fake.Config(), Logger: slog.New(slog.DiscardHandler), ResolveInterval: time.Hour,
		NewRouter: func(cfg routing.Config) (Router, error) {
			cfg.Picker = rendezvousPicker
			// Report load at the production cadence (a job's heartbeat
			// interval), not the fake's 50ms: each report covers every range.
			cfg.ReportInterval = 5 * time.Second
			return routing.New(cfg)
		},
		CheckJob: func(context.Context, string, string) error { return nil }, // the fake has no JobsService
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	b.Cleanup(cancel)
	if err := srv.Start(ctx); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(srv.Close)
	fake.Publish(benchAssignment())
	rctx, rcancel := context.WithTimeout(ctx, 30*time.Second)
	defer rcancel()
	if err := srv.Ready(rctx); err != nil {
		b.Fatal(err)
	}
	return srv
}

func benchHeaders(i int) headers {
	return hdrs(
		":method", "GET",
		":scheme", "http",
		":authority", "kv.example.com",
		":path", "/kv/user-"+strconv.Itoa(i),
		"user-agent", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36",
		"accept", "*/*",
		"accept-encoding", "gzip, deflate, br",
		"x-request-id", "4f1e8c2a-7a0e-4c55-9d6a-0a8f0f0f0f0f",
		"x-forwarded-for", "203.0.113.7",
		"x-session-id", "session-"+strconv.Itoa(i),
	)
}

// reportPercentiles records p50 and p99 of the per-operation durations.
func reportPercentiles(b *testing.B, d []time.Duration) {
	b.Helper()
	if len(d) == 0 {
		return
	}
	slices.Sort(d)
	b.ReportMetric(float64(d[len(d)/2].Nanoseconds()), "p50-ns")
	b.ReportMetric(float64(d[len(d)*99/100].Nanoseconds()), "p99-ns")
}

// BenchmarkDecide is the picker's decision alone: route selection, key
// extraction, hash, range lookup, address resolution.
func BenchmarkDecide(b *testing.B) {
	srv := benchServer(b)
	reqs := make([]headers, 1024)
	for i := range reqs {
		reqs[i] = benchHeaders(i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		if d := srv.proc.decide("", reqs[i%len(reqs)], nil, caller{}, false); d.outcome != outcomeRouted {
			b.Fatalf("not routed: %+v", d)
		}
	}
}

// BenchmarkHandleHeaders adds metrics and building the ext_proc response,
// i.e. everything Process does per request besides gRPC itself.
func BenchmarkHandleHeaders(b *testing.B) {
	srv := benchServer(b)
	reqs := make([]*extprocv3.HttpHeaders, 1024)
	for i := range reqs {
		reqs[i] = &extprocv3.HttpHeaders{Headers: &corev3.HeaderMap{Headers: benchHeaders(i)}, EndOfStream: true}
	}
	ctx := context.Background()
	lat := make([]time.Duration, 0, 1<<20)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		t0 := time.Now()
		if resp := srv.proc.handleHeaders(ctx, "", reqs[i%len(reqs)], nil, caller{}, false); resp.GetRequestHeaders() == nil {
			b.Fatal("not routed")
		}
		if len(lat) < cap(lat) {
			lat = append(lat, time.Since(t0))
		}
	}
	b.StopTimer()
	reportPercentiles(b, lat)
}

// BenchmarkProcessRoundTrip is the full ext_proc exchange over loopback TCP
// as Envoy drives it: one bidi stream per HTTP request on a shared HTTP/2
// connection, the request headers sent and the decision received. Run with
// -cpu to see it under concurrency (RunParallel).
func BenchmarkProcessRoundTrip(b *testing.B) {
	srv := benchServer(b)
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	g := grpc.NewServer()
	srv.Register(g)
	go func() { _ = g.Serve(lis) }()
	b.Cleanup(g.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = conn.Close() })
	client := extprocv3.NewExternalProcessorClient(conn)
	reqs := make([]*extprocv3.ProcessingRequest, 1024)
	for i := range reqs {
		reqs[i] = &extprocv3.ProcessingRequest{Request: &extprocv3.ProcessingRequest_RequestHeaders{
			RequestHeaders: &extprocv3.HttpHeaders{Headers: &corev3.HeaderMap{Headers: benchHeaders(i)}, EndOfStream: true},
		}}
	}
	one := func(ctx context.Context, req *extprocv3.ProcessingRequest) {
		st, err := client.Process(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if err := st.Send(req); err != nil {
			b.Fatal(err)
		}
		resp, err := st.Recv()
		if err != nil || resp.GetRequestHeaders() == nil {
			b.Fatalf("recv: %v %v", resp, err)
		}
		_ = st.CloseSend()
	}
	ctx := context.Background()
	for i := range 1000 { // warm the connection
		one(ctx, reqs[i%len(reqs)])
	}
	lat := make([]time.Duration, 0, 1<<20)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		t0 := time.Now()
		one(ctx, reqs[i%len(reqs)])
		if len(lat) < cap(lat) {
			lat = append(lat, time.Since(t0))
		}
	}
	b.StopTimer()
	reportPercentiles(b, lat)
}
