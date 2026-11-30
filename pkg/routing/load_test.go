package routing_test

import (
	"context"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"

	loadv1 "github.com/reliant-labs/ranger/gen/services/load/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
	"github.com/reliant-labs/ranger/pkg/routing"
)

// slowReports is a Config that reports only when the test flushes: the
// background loop's first report is an hour away.
func slowReports(c *routing.Config) {
	c.ReportLoad = true
	c.ReportInterval = time.Hour
	c.ReporterID = "envoy-0"
}

func ranges(r *loadv1.ReportLoadRequest) map[uint64]float64 {
	out := map[uint64]float64{}
	for _, rg := range r.GetLoad().GetRanges() {
		out[rg.GetStart()] += rg.GetLoad()
	}
	return out
}

func samples(r *loadv1.ReportLoadRequest) map[uint64]uint64 {
	out := map[uint64]uint64{}
	for _, rg := range r.GetLoad().GetRanges() {
		out[rg.GetStart()] += rg.GetSamples()
	}
	return out
}

func readyRouter(t *testing.T, srv *rangertest.Server, mod func(*routing.Config)) *routing.Router {
	t.Helper()
	ck := newRouter(t, srv, mod)
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	return ck
}

func TestRecordLoadReportsPerRange(t *testing.T) {
	srv := rangertest.New(t)
	q := keyspace.Size / 4
	srv.Publish(rangertest.Even(5, 5, "a", "b", "c", "d"))
	ck := readyRouter(t, srv, slowReports)

	// Keys by hash, by bytes and by string land in the range holding them.
	ck.RecordLoadKey(keyspace.Key(1), 2)
	ck.RecordLoadKey(keyspace.Key(q+1), 3)
	ck.RecordLoadKey(keyspace.Key(q+2), 4)
	ck.RecordLoad([]byte("user:42"), 10)
	ck.RecordLoadString("user:42", 10)
	hot := uint64(keyspace.Hash([]byte("user:42"))) / q * q

	if err := flushLoad(t, ck); err != nil {
		t.Fatal(err)
	}
	reps := srv.LoadReports()
	if len(reps) != 1 {
		t.Fatalf("got %d reports, want 1", len(reps))
	}
	req := reps[0].Request
	if req.GetReporterId() != "envoy-0" || req.GetIncarnation() != ck.Incarnation() || ck.Incarnation() == "" {
		t.Errorf("identity = %q/%q (router says %q)", req.GetReporterId(), req.GetIncarnation(), ck.Incarnation())
	}
	if req.GetJob().GetName() != "job" || req.GetLoad().GetGeneration() != 5 {
		t.Errorf("job %v generation %d, want job/5", req.GetJob(), req.GetLoad().GetGeneration())
	}
	want := map[uint64]float64{0: 2, q: 7, 2 * q: 0, 3 * q: 0}
	want[hot] += 20
	got := ranges(req)
	if len(got) != 4 {
		t.Errorf("report covers %d ranges, want every one of 4 (idle as zero): %v", len(got), got)
	}
	for start, w := range want {
		if math.Abs(got[start]-w) > 1e-9 {
			t.Errorf("range %#x load %v, want %v (all: %v)", start, got[start], w, got)
		}
	}
	if s := samples(req); s[q] < 2 || s[0] != 1 {
		t.Errorf("samples = %v, want one per accepted call", s)
	}
	if !req.GetLoad().GetWindowEnd().AsTime().After(req.GetLoad().GetWindowStart().AsTime()) {
		t.Errorf("window %v..%v is empty", req.GetLoad().GetWindowStart(), req.GetLoad().GetWindowEnd())
	}

	// A second report holds only what came after the first.
	ck.RecordLoadKey(keyspace.Key(3*q), 5)
	if err := flushLoad(t, ck); err != nil {
		t.Fatal(err)
	}
	got = ranges(srv.LoadReports()[1].Request)
	if got[3*q] != 5 || got[0] != 0 || got[q] != 0 {
		t.Errorf("second report = %v, want only 5 on the last range", got)
	}
	if a, b := srv.LoadReports()[0].Request.GetLoad().GetWindowEnd().AsTime(), srv.LoadReports()[1].Request.GetLoad().GetWindowStart().AsTime(); !a.Equal(b) {
		t.Errorf("windows are not contiguous: first ends %v, second starts %v", a, b)
	}
}

func TestRecordLoadIgnoresBadCosts(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	ck := readyRouter(t, srv, slowReports)
	for _, c := range []float64{0, -1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		ck.RecordLoadKey(5, c)
	}
	ck.RecordLoadKey(5, 1.5)
	if err := flushLoad(t, ck); err != nil {
		t.Fatal(err)
	}
	req := srv.LoadReports()[0].Request
	if got := ranges(req)[0]; got != 1.5 {
		t.Errorf("load %v, want only the valid 1.5", got)
	}
	if got := samples(req)[0]; got != 1 {
		t.Errorf("samples %d, want 1", got)
	}
}

func TestRecordLoadDisabledIsANoOp(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	ck := readyRouter(t, srv, nil)
	ck.RecordLoad([]byte("k"), 1)
	ck.RecordLoadString("k", 1)
	ck.RecordLoadKey(1, 1)
	if err := flushLoad(t, ck); err != nil {
		t.Fatalf("FlushLoad without ReportLoad = %v, want nil", err)
	}
	if ck.Incarnation() != "" {
		t.Errorf("Incarnation = %q without ReportLoad", ck.Incarnation())
	}
	// A flush is a no-op, and the loop must report nothing either: give it
	// several of the fake's 50ms intervals to (wrongly) do so.
	//forge:lint-disable-next-line forge-test-fixed-sleep: proving a negative — nothing may be sent — needs a fixed observation window
	time.Sleep(150 * time.Millisecond)
	ck.Close()
	if n := len(srv.LoadReports()); n != 0 {
		t.Errorf("%d load reports sent with ReportLoad unset", n)
	}
}

func TestRecordLoadBeforeTheFirstAssignment(t *testing.T) {
	srv := rangertest.New(t) // nothing published
	ck := newRouter(t, srv, slowReports)
	ck.RecordLoadString("k", 1) // nothing to attribute it to; must not panic
	if err := flushLoad(t, ck); err != nil {
		t.Fatalf("FlushLoad before an assignment = %v, want nil", err)
	}
	if n := len(srv.LoadReports()); n != 0 {
		t.Errorf("%d reports before any assignment", n)
	}
}

func TestReportLoopFollowsServerInterval(t *testing.T) {
	// No Config.ReportInterval: the loop starts at the 5s default and adopts
	// the 30ms the server announces in its first reply. A flush stands in for
	// that first report, so the test need not wait 5s.
	srv := rangertest.New(t, rangertest.WithHeartbeatInterval(30*time.Millisecond))
	srv.Publish(rangertest.Even(1, 1, "a"))
	ck := readyRouter(t, srv, func(c *routing.Config) {
		c.ReportLoad = true
		c.ReporterID = "envoy-1"
	})
	if err := flushLoad(t, ck); err != nil {
		t.Fatal(err)
	}
	if n := len(srv.LoadReports()); n != 1 {
		t.Fatalf("%d reports after one flush", n)
	}
	//forge:lint-disable-next-line forge-test-fixed-sleep: proving a negative — nothing may be sent — needs a fixed observation window
	time.Sleep(100 * time.Millisecond)
	if n := len(srv.LoadReports()); n != 1 {
		t.Errorf("the loop reported %d times within 100ms before learning an interval; the default is 5s", n-1)
	}
}

func TestReportLoopReportsInBackground(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(3, 3, "a", "b"))
	ck := readyRouter(t, srv, func(c *routing.Config) {
		c.ReportLoad = true
		c.ReporterID = "envoy-2"
		c.ReportInterval = 30 * time.Millisecond
	})
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				ck.RecordLoadKey(1, 1)
				time.Sleep(time.Millisecond)
			}
		}
	}()
	reps, err := srv.WaitLoadReports(testCtx(t), 3)
	close(stop)
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	var total float64
	for i, r := range reps {
		if r.Request.GetReporterId() != "envoy-2" || r.Request.GetIncarnation() != ck.Incarnation() {
			t.Errorf("report %d identity %q/%q", i, r.Request.GetReporterId(), r.Request.GetIncarnation())
		}
		total += ranges(r.Request)[0]
	}
	if total <= 0 {
		t.Errorf("background reports carried no load: %v", total)
	}
}

func TestFailedReportIsCarriedToTheNext(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	ck := readyRouter(t, srv, slowReports)

	srv.FailLoadReports(connect.NewError(connect.CodeUnavailable, "down"))
	ck.RecordLoadKey(1, 4)
	if err := flushLoad(t, ck); err == nil {
		t.Fatal("a failing server reported success")
	}
	ck.RecordLoadKey(1, 6)
	srv.FailLoadReports(nil)
	if err := flushLoad(t, ck); err != nil {
		t.Fatal(err)
	}
	reps := srv.LoadReports()
	if len(reps) != 2 {
		t.Fatalf("got %d reports, want the failed one and its successor", len(reps))
	}
	first, second := reps[0].Request.GetLoad(), reps[1].Request.GetLoad()
	if got := ranges(reps[1].Request)[0]; got != 10 {
		t.Errorf("retry carried %v, want the failed window's 4 plus 6", got)
	}
	if !second.GetWindowStart().AsTime().Equal(first.GetWindowStart().AsTime()) {
		t.Errorf("carried window starts %v, want the failed window's start %v", second.GetWindowStart().AsTime(), first.GetWindowStart().AsTime())
	}
	// Once sent, it is not sent again.
	if err := flushLoad(t, ck); err != nil {
		t.Fatal(err)
	}
	if got := ranges(srv.LoadReports()[2].Request)[0]; got != 0 {
		t.Errorf("third report carried %v again", got)
	}
}

func TestLoadSurvivesAnAssignmentChange(t *testing.T) {
	srv := rangertest.New(t)
	q := keyspace.Size / 2
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	ck := readyRouter(t, srv, slowReports)

	ck.RecordLoadKey(keyspace.Key(1), 3)
	ck.RecordLoadKey(keyspace.Key(q+1), 5)
	// The layout changes to four ranges before the next report.
	srv.Publish(rangertest.Even(2, 2, "a", "b", "c", "d"))
	waitGen(t, ck, 2)
	ck.RecordLoadKey(keyspace.Key(1), 1)
	if err := flushLoad(t, ck); err != nil {
		t.Fatal(err)
	}
	req := srv.LoadReports()[0].Request
	if req.GetLoad().GetGeneration() != 2 {
		t.Errorf("generation %d, want 2", req.GetLoad().GetGeneration())
	}
	var total float64
	var prev uint64
	for i, rg := range req.GetLoad().GetRanges() {
		total += rg.GetLoad()
		if i > 0 && rg.GetStart() < prev {
			t.Errorf("ranges not sorted/disjoint: %v", req.GetLoad().GetRanges())
		}
		prev = rg.GetEnd()
	}
	if math.Abs(total-9) > 1e-9 {
		t.Errorf("total load %v, want 9 (nothing lost across the change)", total)
	}
	// The 5 recorded on the old second half is spread over the two new
	// ranges inside it by width; the 4 on the first half likewise.
	if got := ranges(req)[q]; math.Abs(got-2.5) > 1e-9 {
		t.Errorf("load on the new range at the old half's start: %v, want 2.5", got)
	}
}

// leasedTable is a LEASED assignment of two ranges at generation gen: the
// low one served by the given replicas, the high one settled on b.
func leasedTable(gen uint64, low ...keyspace.Replica) *keyspace.Assignment {
	a := rangertest.Assignment(gen,
		rangertest.RangeAssignment(0, low...),
		rangertest.RangeAssignment(keyspace.Size/2, rangertest.RepState("b", 1, keyspace.StateActive)))
	a.Leased = true
	return a
}

func TestLoadAcrossALeasedHandoff(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithLeases(time.Minute))
	half := keyspace.Size / 2
	lowKey, highKey := keyspace.Key(1), keyspace.Key(half+1)

	// Settled: a serves the low range (wire state LEASED_ACTIVE).
	srv.Publish(leasedTable(5, rangertest.RepState("a", 1, keyspace.StateActive)))
	ck := readyRouter(t, srv, slowReports)
	ck.RecordLoadKey(lowKey, 3)
	ck.RecordLoadKey(highKey, 1)

	// Handoff begins: a is REVOKING, c PENDING. Load recorded now is counted
	// against the range, not against any replica, and routes go to c alone.
	srv.Publish(leasedTable(6,
		rangertest.RepState("a", 1, keyspace.StateRevoking), rangertest.RepState("c", 6, keyspace.StatePending)))
	waitGen(t, ck, 6)
	rt, ok := ck.RouteKey(lowKey)
	if !ok || rt.TaskID != "c" || len(rt.Replicas) != 1 || rt.Generation != 6 {
		t.Fatalf("route mid-handoff = %+v, %v; want the PENDING task c alone at generation 6", rt, ok)
	}
	ck.RecordLoadKey(lowKey, 5)
	ck.RecordLoadKey(highKey, 2)

	// The handoff completes: c is ACTIVE and a is gone.
	srv.Publish(leasedTable(7, rangertest.RepState("c", 6, keyspace.StateActive)))
	waitGen(t, ck, 7)
	ck.RecordLoadKey(lowKey, 7)
	ck.RecordLoadKey(highKey, 4)

	if err := flushLoad(t, ck); err != nil {
		t.Fatal(err)
	}
	reps := srv.LoadReports()
	if len(reps) != 1 {
		t.Fatalf("got %d reports, want 1", len(reps))
	}
	req := reps[0].Request
	if req.GetLoad().GetGeneration() != 7 {
		t.Errorf("generation %d, want the latest (7)", req.GetLoad().GetGeneration())
	}
	got := ranges(req)
	if len(got) != 2 || got[0] != 15 || got[half] != 7 {
		t.Errorf("report = %v, want the low range's 3+5+7 and the high range's 1+2+4: nothing lost across two generation changes", got)
	}
	if s := samples(req); s[0] != 3 || s[half] != 3 {
		t.Errorf("samples = %v, want 3 per range", s)
	}

	// Nothing is reported twice.
	if err := flushLoad(t, ck); err != nil {
		t.Fatal(err)
	}
	if got := ranges(srv.LoadReports()[1].Request); got[0] != 0 || got[half] != 0 {
		t.Errorf("second report = %v, want zeros", got)
	}
}

// A handoff that also re-splits the ranges keeps its load, attributed by
// key range, and the report's generation is the new table's.
func TestLoadAcrossALeasedHandoffThatSplits(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithLeases(time.Minute))
	half := keyspace.Size / 2
	srv.Publish(leasedTable(1, rangertest.RepState("a", 1, keyspace.StateActive)))
	ck := readyRouter(t, srv, slowReports)
	ck.RecordLoadKey(1, 8)

	// The low range splits in two, its second half handing a -> c.
	q := half / 2
	split := rangertest.Assignment(2,
		rangertest.RangeAssignment(0, rangertest.RepState("a", 1, keyspace.StateActive)),
		rangertest.RangeAssignment(q, rangertest.RepState("a", 1, keyspace.StateRevoking), rangertest.RepState("c", 2, keyspace.StatePending)),
		rangertest.RangeAssignment(half, rangertest.RepState("b", 1, keyspace.StateActive)))
	split.Leased = true
	srv.Publish(split)
	waitGen(t, ck, 2)
	ck.RecordLoadKey(keyspace.Key(q+1), 2)
	if err := flushLoad(t, ck); err != nil {
		t.Fatal(err)
	}
	req := srv.LoadReports()[0].Request
	if req.GetLoad().GetGeneration() != 2 {
		t.Errorf("generation %d, want 2", req.GetLoad().GetGeneration())
	}
	var total float64
	for _, v := range ranges(req) {
		total += v
	}
	if math.Abs(total-10) > 1e-9 {
		t.Errorf("total load %v, want 10 (nothing lost)", total)
	}
	// The 8 recorded on the old low range is spread over its two halves; the
	// 2 recorded afterwards is on the handoff range.
	got := ranges(req)
	if math.Abs(got[0]-4) > 1e-9 || math.Abs(got[q]-6) > 1e-9 || got[half] != 0 {
		t.Errorf("report = %v, want 4 on [0,q), 6 on [q,half), 0 on the high range", got)
	}
}

func TestCloseSendsAFinalReport(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	ck := readyRouter(t, srv, slowReports)
	ck.RecordLoadKey(1, 7)
	ck.Close() // at once: the final flush waits out a window under the server's floor
	reps := srv.LoadReports()
	if len(reps) != 1 || ranges(reps[0].Request)[0] != 7 {
		t.Fatalf("reports after Close = %d (%v), want one carrying 7", len(reps), reps)
	}
	ck.Close() // idempotent; no second flush
	if n := len(srv.LoadReports()); n != 1 {
		t.Errorf("a second Close sent a report: %d", n)
	}
}

func TestCloseFlushIsBounded(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	ck := readyRouter(t, srv, slowReports)
	srv.HangLoadReports(true)
	ck.RecordLoadKey(1, 1)
	done := make(chan struct{})
	go func() { ck.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(8 * time.Second):
		srv.ReleaseHangs()
		t.Fatal("Close hung behind a stalled server")
	}
	srv.ReleaseHangs()
}

func TestReportLoadNeedsValidConfig(t *testing.T) {
	srv := rangertest.New(t)
	for name, mod := range map[string]func(*routing.Config){
		"negative interval": func(c *routing.Config) { c.ReportLoad, c.ReportInterval = true, -time.Second },
		"long reporter id":  func(c *routing.Config) { c.ReportLoad, c.ReporterID = true, strings.Repeat("a", 254) },
	} {
		cfg := routing.Config{Config: srv.Config()}
		mod(&cfg)
		if _, err := routing.New(cfg); err == nil {
			t.Errorf("%s: New accepted it", name)
		}
	}
	// Without ReportLoad the reporting fields are ignored.
	cfg := routing.Config{Config: srv.Config(), ReportInterval: -time.Second, ReporterID: strings.Repeat("a", 999)}
	if _, err := routing.New(cfg); err != nil {
		t.Errorf("reporting fields rejected with ReportLoad unset: %v", err)
	}
}

func TestDefaultReporterIDIsTheHostname(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	ck := readyRouter(t, srv, func(c *routing.Config) { c.ReportLoad, c.ReportInterval = true, time.Hour })
	if err := flushLoad(t, ck); err != nil {
		t.Fatal(err)
	}
	if id := srv.LoadReports()[0].Request.GetReporterId(); id == "" {
		t.Error("reporter id is empty")
	}
}

func TestRecordLoadConcurrent(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b", "c"))
	ck := readyRouter(t, srv, slowReports)
	const workers, each = 8, 5000
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				ck.RecordLoadKey(keyspace.Key(uint64(w*each+i)*1_000_003%keyspace.Size), 1)
			}
		}()
	}
	wg.Wait()
	if err := flushLoad(t, ck); err != nil {
		t.Fatal(err)
	}
	var total float64
	for _, v := range ranges(srv.LoadReports()[0].Request) {
		total += v
	}
	if total != workers*each {
		t.Errorf("total %v, want %d", total, workers*each)
	}
}

func TestRecordLoadDoesNotAllocate(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	ck := readyRouter(t, srv, slowReports)
	key := []byte("user:42")
	if n := testing.AllocsPerRun(1000, func() {
		ck.RecordLoad(key, 1)
		ck.RecordLoadString("user:42", 1)
		ck.RecordLoadKey(7, 1)
	}); n != 0 {
		t.Errorf("RecordLoad allocates %v times per call", n)
	}
}

func BenchmarkRecordLoadParallel(b *testing.B) {
	srv := rangertest.New(b)
	ranges := make([]keyspace.RangeAssignment, 256)
	for i := range ranges {
		ranges[i] = rangertest.RangeAssignment(uint64(i)*(keyspace.Size/256), rangertest.Rep("a", 1))
	}
	srv.Publish(rangertest.Assignment(1, ranges...))
	cfg := routing.Config{Config: srv.Config(), ReportLoad: true, ReportInterval: time.Hour}
	ck, err := routing.New(cfg)
	if err != nil {
		b.Fatal(err)
	}
	if err := ck.Start(context.Background()); err != nil {
		b.Fatal(err)
	}
	defer ck.Close()
	if err := ck.Ready(context.Background()); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		k := uint64(1)
		for pb.Next() {
			k = k*6364136223846793005 + 1442695040888963407
			ck.RecordLoadKey(keyspace.Key(k%keyspace.Size), 1)
		}
	})
}

// recordLog is a slog handler that keeps the records it is given.
type recordLog struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (h *recordLog) Enabled(context.Context, slog.Level) bool { return true }
func (h *recordLog) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.recs = append(h.recs, r)
	h.mu.Unlock()
	return nil
}
func (h *recordLog) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordLog) WithGroup(string) slog.Handler      { return h }

func (h *recordLog) count(level slog.Level, substr string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, r := range h.recs {
		if r.Level == level && strings.Contains(r.Message, substr) {
			n++
		}
	}
	return n
}

func TestPermissionDeniedReportIsExplainedOnce(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	srv.FailLoadReports(connect.NewError(connect.CodePermissionDenied, "role routing may not report load"))
	logs := &recordLog{}
	readyRouter(t, srv, func(c *routing.Config) {
		c.ReportLoad = true
		c.ReporterID = "envoy-0"
		c.ReportInterval = 20 * time.Millisecond
		c.Logger = slog.New(logs)
	})
	// The thinned warning logs the first failure and every 12th: two of them
	// mean at least thirteen refusals, and the hint must still be logged once.
	deadline := time.Now().Add(10 * time.Second)
	for logs.count(slog.LevelWarn, "load report failed") < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the report loop did not keep failing")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if n := logs.count(slog.LevelError, "proxy- or admin-role key"); n != 1 {
		t.Errorf("permission hint logged %d times, want once", n)
	}
}

// flushLoad flushes at once: FlushLoad itself waits out a window shorter
// than the server's 100ms floor, so the load recorded so far is always in
// the report it sends (no sleep here: that is what these tests prove).
func flushLoad(t *testing.T, ck *routing.Router) error {
	t.Helper()
	return ck.FlushLoad(testCtx(t))
}
