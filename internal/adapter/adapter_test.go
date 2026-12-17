package adapter_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/reliant-labs/forge/pkg/testkit"

	adapterv1 "github.com/reliant-labs/ranger/gen/ranger/adapter/v1"
	"github.com/reliant-labs/ranger/gen/ranger/adapter/v1/adapterv1connect"
	"github.com/reliant-labs/ranger/internal/adapter"
	"github.com/reliant-labs/ranger/internal/jobinfo"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// harness runs a real Adapter (Run, on a unix socket) against a rangertest
// control plane, with gRPC clients dialing the socket.
type harness struct {
	fake     *rangertest.Server
	a        *adapter.Adapter
	sock     string
	router   adapterv1connect.RouterServiceClient
	rangelet adapterv1connect.RangeletServiceClient
	cancel   context.CancelFunc
	done     chan error
}

type harnessOpts struct {
	mode      adapter.Mode
	info      jobinfo.Info
	infoErr   error
	tweak     func(*adapter.Config)
	fakeOpts  []rangertest.Option
	noStartup bool         // do not wait for the job read
	log       *slog.Logger // nil discards
}

// shortDir returns a fresh directory under /tmp: t.TempDir paths can exceed
// the 107-byte limit of a unix socket path.
func shortDir(t testing.TB) string {
	t.Helper()
	d, err := os.MkdirTemp("", "ra")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(d) })
	return d
}

// unixClient is an HTTP/2-cleartext client dialing sock.
func unixClient(sock string) *http.Client {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	return &http.Client{Transport: &http.Transport{
		Protocols: &p,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", sock)
		},
	}}
}

func newHarness(t testing.TB, o harnessOpts) *harness {
	t.Helper()
	if o.mode == "" {
		o.mode = adapter.ModeRangelet
	}
	fake := rangertest.New(t, o.fakeOpts...)
	info, infoErr := o.info, o.infoErr
	if info.JobID == "" {
		info.JobID = "job-1"
	}
	cfg := adapter.Config{
		Mode:    o.mode,
		Ranger:  fake.Config(),
		TaskID:  "a",
		Address: "a:80",
		// No drain wait by default: the fake never moves ranges away, so
		// every shutdown would sit out the timeout. Drain tests set one.
		JobInfo: func(context.Context) (jobinfo.Info, error) {
			return info, infoErr
		},
	}
	if o.mode == adapter.ModeRouter {
		cfg.TaskID, cfg.Address = "", ""
	}
	if o.tweak != nil {
		o.tweak(&cfg)
	}
	logger := o.log
	if logger == nil {
		logger = quiet
	}
	a, err := adapter.New(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(shortDir(t), "a.sock")
	ctx, cancel := context.WithCancel(context.Background())
	lis, err := adapter.ListenUnix(ctx, sock, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{fake: fake, a: a, sock: sock, cancel: cancel, done: make(chan error, 1)}
	go func() { h.done <- a.Run(ctx, adapter.Listeners{API: []net.Listener{lis}}) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-h.done:
		case <-time.After(20 * time.Second):
			t.Error("adapter did not stop")
		}
	})
	transport := connecthttp.NewTransport(unixClient(sock), "http://adapter", connecthttp.WithGRPC())
	client := connect.NewClient(transport)
	h.router = adapterv1connect.NewRouterServiceClient(client)
	h.rangelet = adapterv1connect.NewRangeletServiceClient(client)
	if !o.noStartup {
		testkit.Eventually(t, "the adapter read the job", func() bool {
			_, err := h.router.Route(context.Background(), &adapterv1.RouteRequest{Key: text("x")})
			return err == nil || !isStarting(err)
		})
	}
	return h
}

func isStarting(err error) bool {
	var ce *connect.Error
	return errors.As(err, &ce) && ce.Code() == connect.CodeUnavailable && ce.Message() == "adapter starting: the job has not been read yet"
}

func text(s string) *adapterv1.Key { return &adapterv1.Key{Value: &adapterv1.Key_Text{Text: s}} }
func raw(b []byte) *adapterv1.Key  { return &adapterv1.Key{Value: &adapterv1.Key_Raw{Raw: b}} }
func slice(k uint64) *adapterv1.Key {
	return &adapterv1.Key{Value: &adapterv1.Key_SliceKey{SliceKey: k}}
}

func code(err error) connect.Code { return connect.CodeOf(err) }

// TestRouteAgreesWithKeyspace: the three key kinds route the same key the
// same way, to the owner of its range, at the published generation.
func TestRouteAgreesWithKeyspace(t *testing.T) {
	h := newHarness(t, harnessOpts{mode: adapter.ModeRouter})
	ctx := context.Background()
	if _, err := h.router.Route(ctx, &adapterv1.RouteRequest{Key: text("k")}); code(err) != connect.CodeUnavailable {
		t.Fatalf("before the first assignment Route = %v, want UNAVAILABLE", err)
	}
	h.fake.Publish(rangertest.Even(3, 1, "a", "b", "c", "d"))
	st, err := h.router.GetStatus(ctx, &adapterv1.RouterServiceGetStatusRequest{WaitReady: true})
	if err != nil || !st.GetReady() || st.GetGeneration() != 3 || st.GetJob() != "test/job" || st.GetPicker() != "rendezvous" {
		t.Fatalf("GetStatus = %v, %v", st, err)
	}
	for _, key := range []string{"", "a", "hello", "user:42", "The quick brown fox jumps over the lazy dog"} {
		want := keyspace.HashString(key)
		owner := h.fake.Latest().Ranges[h.fake.Latest().Find(want)].Replicas[0].Task
		for _, k := range []*adapterv1.Key{text(key), raw([]byte(key)), slice(uint64(want))} {
			r, err := h.router.Route(ctx, &adapterv1.RouteRequest{Key: k})
			if err != nil {
				t.Fatal(err)
			}
			got := r.GetRoute()
			if got.GetSliceKey() != uint64(want) || got.GetTaskId() != string(owner) || got.GetAddress() != string(owner)+":80" ||
				got.GetGeneration() != 3 || len(got.GetReplicas()) != 1 || got.GetReplicas()[0].GetState() != adapterv1.ReplicaState_REPLICA_STATE_ACTIVE {
				t.Fatalf("Route(%v) = %v, want slice key %#x on %s", k, got, uint64(want), owner)
			}
		}
	}
}

func TestKeyValidation(t *testing.T) {
	h := newHarness(t, harnessOpts{mode: adapter.ModeRouter})
	h.fake.Publish(rangertest.Even(1, 1, "a"))
	ctx := context.Background()
	for name, k := range map[string]*adapterv1.Key{
		"no key":            nil,
		"empty oneof":       {},
		"slice key too big": slice(keyspace.Size),
	} {
		if _, err := h.router.Route(ctx, &adapterv1.RouteRequest{Key: k}); code(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: Route = %v, want INVALID_ARGUMENT", name, err)
		}
	}
	big := make([]*adapterv1.Key, adapter.MaxBatch+1)
	for i := range big {
		big[i] = text("k")
	}
	if _, err := h.router.RouteBatch(ctx, &adapterv1.RouteBatchRequest{Keys: big}); code(err) != connect.CodeInvalidArgument {
		t.Errorf("oversized batch: %v, want INVALID_ARGUMENT", err)
	}
	if _, err := h.router.RecordLoad(ctx, &adapterv1.RouterServiceRecordLoadRequest{}); code(err) != connect.CodeFailedPrecondition {
		t.Errorf("RecordLoad without --report-load: %v, want FAILED_PRECONDITION", err)
	}
}

func TestPrehashedJobRefusesRawKeys(t *testing.T) {
	h := newHarness(t, harnessOpts{mode: adapter.ModeRouter, info: jobinfo.Info{Prehashed: true}})
	h.fake.Publish(rangertest.Even(1, 1, "a", "b"))
	ctx := context.Background()
	if _, err := h.router.GetStatus(ctx, &adapterv1.RouterServiceGetStatusRequest{WaitReady: true}); err != nil {
		t.Fatal(err)
	}
	for _, k := range []*adapterv1.Key{text("k"), raw([]byte("k"))} {
		if _, err := h.router.Route(ctx, &adapterv1.RouteRequest{Key: k}); code(err) != connect.CodeInvalidArgument {
			t.Errorf("Route(%v) on a PREHASHED job = %v, want INVALID_ARGUMENT", k, err)
		}
	}
	r, err := h.router.Route(ctx, &adapterv1.RouteRequest{Key: slice(keyspace.Size - 1)})
	if err != nil || r.GetRoute().GetTaskId() != "b" {
		t.Fatalf("Route(slice key) = %v, %v; want task b", r, err)
	}
	if st, _ := h.router.GetStatus(ctx, &adapterv1.RouterServiceGetStatusRequest{}); !st.GetPrehashed() {
		t.Error("GetStatus does not report prehashed")
	}
}

func TestRouteBatchKeepsOrder(t *testing.T) {
	h := newHarness(t, harnessOpts{mode: adapter.ModeRouter})
	h.fake.Publish(rangertest.Even(1, 1, "a", "b"))
	ctx := context.Background()
	if _, err := h.router.GetStatus(ctx, &adapterv1.RouterServiceGetStatusRequest{WaitReady: true}); err != nil {
		t.Fatal(err)
	}
	keys := []*adapterv1.Key{slice(0), slice(keyspace.Size - 1), slice(keyspace.Size / 2), slice(1)}
	resp, err := h.router.RouteBatch(ctx, &adapterv1.RouteBatchRequest{Keys: keys})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"a", "b", "b", "a"}
	for i, r := range resp.GetRoutes() {
		if r.GetTaskId() != want[i] || r.GetSliceKey() != keys[i].GetSliceKey() {
			t.Errorf("routes[%d] = %v, want %s", i, r, want[i])
		}
	}
}

// TestStartsUnavailableUntilJobRead: the API answers UNAVAILABLE while the
// job cannot be read, and serves once it can; a key that may not read the
// job ends Run.
func TestStartsUnavailableUntilJobRead(t *testing.T) {
	gate := make(chan struct{})
	h := newHarness(t, harnessOpts{mode: adapter.ModeRouter, noStartup: true, tweak: func(c *adapter.Config) {
		c.JobInfo = func(ctx context.Context) (jobinfo.Info, error) {
			select {
			case <-gate:
				return jobinfo.Info{JobID: "job-1"}, nil
			default:
				return jobinfo.Info{}, errors.New("control plane unreachable")
			}
		}
	}})
	ctx := context.Background()
	_, err := h.router.Route(ctx, &adapterv1.RouteRequest{Key: text("k")})
	if !isStarting(err) {
		t.Fatalf("Route while starting = %v, want UNAVAILABLE (starting)", err)
	}
	if st, err := h.router.GetStatus(ctx, &adapterv1.RouterServiceGetStatusRequest{}); err != nil || st.GetReady() {
		t.Fatalf("GetStatus while starting = %v, %v; want answered, not ready", st, err)
	}
	close(gate)
	h.fake.Publish(rangertest.Even(1, 1, "a"))
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if st, err := h.router.GetStatus(wctx, &adapterv1.RouterServiceGetStatusRequest{WaitReady: true}); err != nil || !st.GetReady() {
		t.Fatalf("GetStatus(wait_ready) = %v, %v", st, err)
	}
}

func TestJobAccessErrorEndsRun(t *testing.T) {
	h := newHarness(t, harnessOpts{mode: adapter.ModeRouter, noStartup: true, infoErr: errors.Join(jobinfo.ErrAccess, errors.New("bad key"))})
	err := testkit.Receive(t, "Run to end", h.done)
	h.done <- err // for the cleanup
	if !errors.Is(err, jobinfo.ErrAccess) {
		t.Fatalf("Run = %v, want ErrAccess", err)
	}
}

func TestWaitReadyHonoursDeadline(t *testing.T) {
	h := newHarness(t, harnessOpts{mode: adapter.ModeRouter})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := h.router.GetStatus(ctx, &adapterv1.RouterServiceGetStatusRequest{WaitReady: true}); code(err) != connect.CodeDeadlineExceeded {
		t.Fatalf("GetStatus(wait_ready) with no assignment = %v, want DEADLINE_EXCEEDED", err)
	}
}

func TestRangeletServiceOnlyInRangeletMode(t *testing.T) {
	h := newHarness(t, harnessOpts{mode: adapter.ModeRouter})
	if _, err := h.rangelet.Owns(context.Background(), &adapterv1.OwnsRequest{}); code(err) != connect.CodeUnimplemented {
		t.Fatalf("RangeletService in router mode = %v, want UNIMPLEMENTED", err)
	}
}

// TestResponsesAreNeverCompressed: a client that accepts gzip (grpcio does by
// default) still receives uncompressed messages, large ones included — gzip
// on a local socket costs CPU for nothing, and grpcio clients saw rare
// responses arrive as undecoded gzip bytes when it was on.
func TestResponsesAreNeverCompressed(t *testing.T) {
	h := newHarness(t, harnessOpts{mode: adapter.ModeRouter})
	h.fake.Publish(rangertest.Even(1, 1, "a", "b", "c"))
	keys := make([]*adapterv1.Key, 2000) // a response of ~100 kB
	for i := range keys {
		keys[i] = text("k" + strconv.Itoa(i))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := h.router.GetStatus(ctx, &adapterv1.RouterServiceGetStatusRequest{WaitReady: true}); err != nil {
		t.Fatal(err)
	}
	cctx, info := connect.NewClientContext(ctx)
	if _, err := h.router.RouteBatch(cctx, &adapterv1.RouteBatchRequest{Keys: keys}); err != nil {
		t.Fatal(err)
	}
	if info.ReceiveStats.Size < 10_000 || info.ReceiveStats.CompressedSize != 0 {
		t.Fatalf("response stats %+v (encoding %q): want a large, uncompressed message", info.ReceiveStats, info.ResponseEncoding)
	}
}

// threeReplicas is one range held by a, b and c, published with min_replicas
// min.
func threeReplicas(gen uint64, min int) *keyspace.Assignment {
	a := rangertest.Assignment(gen, rangertest.RangeAssignment(0, rangertest.Rep("a", 1), rangertest.Rep("b", 1), rangertest.Rep("c", 1)))
	a.MinReplicas = min
	return a
}

// TestRoutingTableCarriesMinReplicas: the table a client routes from says the
// job's min_replicas, 0 when the assignment carries none.
func TestRoutingTableCarriesMinReplicas(t *testing.T) {
	for _, min := range []int{0, 1, 3} {
		if got := adapter.RoutingTable(threeReplicas(2, min)).GetMinReplicas(); got != uint32(min) {
			t.Errorf("table min_replicas = %d, want %d", got, min)
		}
	}
}

// TestHotPickerRoutesLoadReplicatedRanges: Route spreads one key over a
// load-replicated range's replicas by default, keeps it on one with
// --hot-picker rendezvous, and keeps a range at min_replicas on its rendezvous
// replica whatever the hot picker; GetStatus reports the hot picker.
func TestHotPickerRoutesLoadReplicatedRanges(t *testing.T) {
	read := hotRoutesReader(t)
	for _, tc := range []struct {
		name      string
		hotPicker string
		min       int
		spread    bool
		wantHot   string
		hot       int64 // keys counted by ranger_adapter_hot_routes
	}{
		{"default random", "", 1, true, "random", 300},
		{"rendezvous", adapter.PickerRendezvous, 1, false, "rendezvous", 300},
		{"at min_replicas", "", 3, false, "random", 0},
		{"min_replicas unknown", "", 0, false, "random", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, harnessOpts{mode: adapter.ModeRouter, tweak: func(c *adapter.Config) { c.HotPicker = tc.hotPicker }})
			h.fake.Publish(threeReplicas(2, tc.min))
			ctx := context.Background()
			st, err := h.router.GetStatus(ctx, &adapterv1.RouterServiceGetStatusRequest{WaitReady: true})
			if err != nil || st.GetHotPicker() != tc.wantHot || st.GetPicker() != "rendezvous" {
				t.Fatalf("GetStatus = %v, %v", st, err)
			}
			got := map[string]int{}
			before := read()
			for range 300 {
				r, err := h.router.Route(ctx, &adapterv1.RouteRequest{Key: text("hot-key")})
				if err != nil {
					t.Fatal(err)
				}
				got[r.GetRoute().GetTaskId()]++
			}
			// Hot-picked whatever the hot picker: min_replicas decides.
			if hot, want := read()-before, tc.hot; hot != want {
				t.Errorf("ranger_adapter_hot_routes rose by %d, want %d", hot, want)
			}
			if tc.spread && len(got) != 3 {
				t.Errorf("hot key reached %v, want all three replicas", got)
			}
			if !tc.spread && len(got) != 1 {
				t.Errorf("hot key reached %v, want one replica", got)
			}
		})
	}
}

func TestConfigRejectsUnknownHotPicker(t *testing.T) {
	if _, err := adapter.New(adapter.Config{Mode: adapter.ModeRouter, Ranger: rangertest.New(t).Config(), HotPicker: "uniform"}, quiet); err == nil {
		t.Fatal("an unknown hot picker was accepted")
	}
}

// RouteBatch counts one hot route per key in a load-replicated range, and none
// for a range at min_replicas.
func TestRouteBatchCountsHotRoutes(t *testing.T) {
	read := hotRoutesReader(t)
	for _, tc := range []struct {
		name string
		min  int
		want int64
	}{{"load-replicated", 1, 5}, {"at min_replicas", 3, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, harnessOpts{mode: adapter.ModeRouter})
			h.fake.Publish(threeReplicas(2, tc.min))
			ctx := context.Background()
			if _, err := h.router.GetStatus(ctx, &adapterv1.RouterServiceGetStatusRequest{WaitReady: true}); err != nil {
				t.Fatal(err)
			}
			before := read()
			keys := make([]*adapterv1.Key, 5)
			for i := range keys {
				keys[i] = text("k" + strconv.Itoa(i))
			}
			if _, err := h.router.RouteBatch(ctx, &adapterv1.RouteBatchRequest{Keys: keys}); err != nil {
				t.Fatal(err)
			}
			if got := read() - before; got != tc.want {
				t.Errorf("ranger_adapter_hot_routes rose by %d, want %d", got, tc.want)
			}
		})
	}
}

// The adapter says at startup what its pickers do.
func TestStartupLogsPickers(t *testing.T) {
	for _, tc := range []struct{ hot, want string }{
		{"", "hot_picker=random"},
		{adapter.PickerRendezvous, "hot_picker=rendezvous"},
	} {
		var buf syncBuffer
		newHarness(t, harnessOpts{mode: adapter.ModeRouter, log: slog.New(slog.NewTextHandler(&buf, nil)),
			tweak: func(c *adapter.Config) { c.HotPicker = tc.hot }})
		out := buf.String()
		want := []string{"routing pickers", "picker=rendezvous", tc.want}
		if tc.hot == "" {
			want = append(want, "load-replicated ranges are spread per request; others keep key affinity")
		} else {
			want = append(want, "every range uses rendezvous routing")
		}
		for _, w := range want {
			if !strings.Contains(out, w) {
				t.Errorf("startup log lacks %q:\n%s", w, out)
			}
		}
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

var (
	metricsOnce sync.Once
	metricsRead *sdkmetric.ManualReader
)

// hotRoutesReader installs (once per process) a reader on the global meter
// provider, which the metrics package's instruments delegate to, and returns
// a func reading ranger_adapter_hot_routes.
func hotRoutesReader(t *testing.T) func() int64 {
	t.Helper()
	metricsOnce.Do(func() {
		metricsRead = sdkmetric.NewManualReader()
		otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricsRead)))
	})
	return func() int64 {
		var rm metricdata.ResourceMetrics
		if err := metricsRead.Collect(context.Background(), &rm); err != nil {
			t.Fatal(err)
		}
		var sum int64
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if d, ok := m.Data.(metricdata.Sum[int64]); ok && m.Name == "ranger_adapter_hot_routes" {
					for _, dp := range d.DataPoints {
						sum += dp.Value
					}
				}
			}
		}
		return sum
	}
}
