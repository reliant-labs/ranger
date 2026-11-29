package rangelet_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"

	tasksv1 "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

const half = keyspace.Size / 2

func testCtx(t testing.TB) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// start creates and starts a rangelet for task "a" and waits for its first
// assignment. The server should have one published already.
func start(t *testing.T, srv *rangertest.Server, mod func(*rangelet.Config)) *rangelet.Rangelet {
	t.Helper()
	cfg := rangelet.Config{Config: srv.Config(), TaskID: "a", Address: "a:80"}
	if mod != nil {
		mod(&cfg)
	}
	sl, err := rangelet.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := sl.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sl.Close(context.Background()) })
	if err := sl.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	return sl
}

// publish sends a and waits until sl has applied it.
func publish(t *testing.T, srv *rangertest.Server, sl *rangelet.Rangelet, a *keyspace.Assignment) {
	t.Helper()
	srv.Publish(a)
	waitGen(t, sl, a.Generation)
}

func waitGen(t *testing.T, sl *rangelet.Rangelet, gen uint64) {
	t.Helper()
	ctx := testCtx(t)
	for sl.Generation() < gen {
		select {
		case <-ctx.Done():
			t.Fatalf("rangelet stuck at generation %d, want %d", sl.Generation(), gen)
		case <-time.After(time.Millisecond):
		}
	}
}

// keyIn returns a key inside [lo, hi).
func keyIn(lo, hi uint64) keyspace.Key { return keyspace.Key(lo + (hi-lo)/2) }

func TestNewValidates(t *testing.T) {
	srv := rangertest.New(t)
	ok := rangelet.Config{Config: srv.Config(), TaskID: "a", Address: "a:80"}
	if _, err := rangelet.New(ok); err != nil {
		t.Fatal(err)
	}
	for name, mod := range map[string]func(*rangelet.Config){
		"no task id":   func(c *rangelet.Config) { c.TaskID = "" },
		"no address":   func(c *rangelet.Config) { c.Address = "" },
		"no target":    func(c *rangelet.Config) { c.Target = "" },
		"neg capacity": func(c *rangelet.Config) { c.Capacity = -1 },
	} {
		c := ok
		mod(&c)
		if _, err := rangelet.New(c); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
}

func TestIncarnationIsRandom128BitHex(t *testing.T) {
	srv := rangertest.New(t)
	cfg := rangelet.Config{Config: srv.Config(), TaskID: "a", Address: "a:80"}
	seen := map[string]bool{}
	for range 20 {
		sl, _ := rangelet.New(cfg)
		inc := sl.Incarnation()
		if len(inc) != 32 || seen[inc] {
			t.Fatalf("bad or repeated incarnation %q", inc)
		}
		seen[inc] = true
	}
}

func TestOwnsAndHandleBasics(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)

	mine, theirs := keyIn(0, half), keyIn(half, keyspace.Size)
	if !sl.OwnsKey(mine) || sl.OwnsKey(theirs) {
		t.Fatal("OwnsKey wrong")
	}
	// Hash-based entry points agree with keyspace.Hash.
	for _, s := range []string{"x", "y", "user:1", "user:2", "alpha", "beta"} {
		want := keyspace.HashString(s) < keyspace.Key(half)
		if sl.OwnsString(s) != want || sl.Owns([]byte(s)) != want {
			t.Errorf("Owns(%q) != %v", s, want)
		}
	}
	h := sl.HandleKey(mine)
	if !h.Owned() || !h.Continuous() || h.Generation() != 1 || h.Key() != mine {
		t.Fatalf("handle %+v", h)
	}
	if sl.HandleKey(theirs).Continuous() {
		t.Fatal("handle for a key we do not own must never be continuous")
	}
	var zero rangelet.Handle
	if zero.Continuous() {
		t.Fatal("zero Handle must not be continuous")
	}
	if got := sl.OwnedRanges(); !slices.Equal(got, []keyspace.Range{{Start: 0, End: half}}) {
		t.Fatalf("OwnedRanges %v", got)
	}
}

func TestBeforeFirstAssignment(t *testing.T) {
	srv := rangertest.New(t) // nothing published
	sl, _ := rangelet.New(rangelet.Config{Config: srv.Config(), TaskID: "a", Address: "a:80"})
	if err := sl.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer sl.Close(context.Background())
	if sl.OwnsKey(0) || sl.HandleKey(0).Continuous() || sl.Generation() != 0 || sl.OwnedRanges() != nil {
		t.Fatal("no assignment yet: nothing owned")
	}
	sl.RecordLoadKey(0, 1) // must not panic
}

// The core of isAssignedContinuously: a handle taken before the task lost
// and regained a key must not survive, even if the task never saw the
// intermediate generation.
func TestHandleContinuousAcrossAwayAndBack(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	k := keyIn(0, half)
	h1 := sl.HandleKey(k)

	// Gen 2: a loses [0,half) to b.
	publish(t, srv, sl, rangertest.Even(2, 2, "b", "a"))
	if sl.OwnsKey(k) || h1.Continuous() {
		t.Fatal("must not own or be continuous after losing the key")
	}
	hLost := sl.HandleKey(k)
	if hLost.Continuous() {
		t.Fatal("a handle taken while not owning is never continuous")
	}

	// Gen 3: a regains it. The server stamps Since = 3 on the regained range.
	publish(t, srv, sl, rangertest.Assignment(3,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 3)),
		rangertest.RangeAssignment(half, rangertest.Rep("a", 2))))
	if !sl.OwnsKey(k) {
		t.Fatal("must own the key again")
	}
	if h1.Continuous() {
		t.Fatal("old handle must stay non-continuous after away-and-back")
	}
	if hLost.Continuous() {
		t.Fatal("handle taken while lost must stay non-continuous")
	}
	h3 := sl.HandleKey(k)
	if !h3.Continuous() {
		t.Fatal("fresh handle must be continuous")
	}

	// Gen 4 keeps the same ownership; fresh and the post-regain handles live on.
	publish(t, srv, sl, rangertest.Assignment(4,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 3)),
		rangertest.RangeAssignment(half, rangertest.Rep("a", 2))))
	if !h3.Continuous() || h1.Continuous() {
		t.Fatal("unrelated generation must not change continuity")
	}
}

// Away and back where the client never sees the middle generation.
func TestHandleContinuousSkippedGeneration(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	k := keyIn(0, half)
	h := sl.HandleKey(k)
	// Generation 2 (a lost the range) is never delivered; generation 3 says a
	// holds it again, since 3.
	publish(t, srv, sl, rangertest.Even(3, 3, "a", "b"))
	if h.Continuous() {
		t.Fatal("handle survived an unobserved away-and-back")
	}
}

func TestHandleContinuousAcrossSplitKeepingOwnership(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	k1, k2 := keyIn(0, half/2), keyIn(half/2, half)
	h1, h2 := sl.HandleKey(k1), sl.HandleKey(k2)

	// Gen 2 splits a's range in two; a keeps both halves, Since preserved.
	publish(t, srv, sl, rangertest.Assignment(2,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 1)),
		rangertest.RangeAssignment(half/2, rangertest.Rep("a", 1)),
		rangertest.RangeAssignment(half, rangertest.Rep("b", 1))))
	if !h1.Continuous() || !h2.Continuous() {
		t.Fatal("split that keeps ownership must keep handles continuous")
	}
	// ...and a merge back.
	publish(t, srv, sl, rangertest.Even(3, 1, "a", "b"))
	if !h1.Continuous() || !h2.Continuous() {
		t.Fatal("merge that keeps ownership must keep handles continuous")
	}
	// Moving only the second half away breaks only that half's handle.
	publish(t, srv, sl, rangertest.Assignment(4,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 1)),
		rangertest.RangeAssignment(half/2, rangertest.Rep("b", 4)),
		rangertest.RangeAssignment(half, rangertest.Rep("b", 1))))
	if !h1.Continuous() || h2.Continuous() {
		t.Fatalf("partial move: h1=%v h2=%v", h1.Continuous(), h2.Continuous())
	}
}

func TestHandleSurvivesGrowingReplicaSet(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	h := sl.HandleKey(keyIn(0, half))
	publish(t, srv, sl, rangertest.Assignment(2,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 1), rangertest.Rep("b", 2)),
		rangertest.RangeAssignment(half, rangertest.Rep("b", 1))))
	if !h.Continuous() {
		t.Fatal("another replica joining must not break continuity")
	}
}

func rangesEqual(a, b []keyspace.Range) bool { return slices.Equal(a, b) }

func TestOnChangeAcquiredReleased(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	cfg := rangelet.Config{Config: srv.Config(), TaskID: "a", Address: "a:80"}
	sl, _ := rangelet.New(cfg)

	type ev struct{ acquired, released []keyspace.Range }
	evs := make(chan ev, 16)
	sl.OnChange(func(acq, rel []keyspace.Range) { evs <- ev{acq, rel} })
	if err := sl.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer sl.Close(context.Background())
	next := func() ev {
		select {
		case e := <-evs:
			return e
		case <-time.After(5 * time.Second):
			t.Fatal("no OnChange call")
			return ev{}
		}
	}
	expect := func(e ev, acq, rel []keyspace.Range) {
		t.Helper()
		if !rangesEqual(e.acquired, acq) || !rangesEqual(e.released, rel) {
			t.Fatalf("OnChange(acquired=%v, released=%v), want (%v, %v)", e.acquired, e.released, acq, rel)
		}
	}
	R := func(s, e uint64) keyspace.Range { return keyspace.Range{Start: s, End: e} }

	// Initial call: everything owned is acquired.
	expect(next(), []keyspace.Range{R(0, half)}, nil)

	// Gen 2: a also takes the first quarter of b's half; two adjacent ranges
	// merge into one acquired range.
	q := keyspace.Size / 4
	srv.Publish(rangertest.Assignment(2,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 1)),
		rangertest.RangeAssignment(half, rangertest.Rep("a", 2)),
		rangertest.RangeAssignment(half+q, rangertest.Rep("b", 1))))
	expect(next(), []keyspace.Range{R(half, half+q)}, nil)

	// Gen 3: a gives away [0,q) and the tail it just got.
	srv.Publish(rangertest.Assignment(3,
		rangertest.RangeAssignment(0, rangertest.Rep("b", 3)),
		rangertest.RangeAssignment(q, rangertest.Rep("a", 1)),
		rangertest.RangeAssignment(half, rangertest.Rep("b", 3)),
		rangertest.RangeAssignment(half+q, rangertest.Rep("b", 1))))
	expect(next(), nil, []keyspace.Range{R(0, q), R(half, half+q)})

	// Gen 4: same ownership: no call at all. Gen 5: lost-and-regained [q,half)
	// is both released and acquired.
	srv.Publish(rangertest.Assignment(4,
		rangertest.RangeAssignment(0, rangertest.Rep("b", 3)),
		rangertest.RangeAssignment(q, rangertest.Rep("a", 1)),
		rangertest.RangeAssignment(half, rangertest.Rep("b", 3))))
	srv.Publish(rangertest.Assignment(5,
		rangertest.RangeAssignment(0, rangertest.Rep("b", 3)),
		rangertest.RangeAssignment(q, rangertest.Rep("a", 5)),
		rangertest.RangeAssignment(half, rangertest.Rep("b", 3))))
	expect(next(), []keyspace.Range{R(q, half)}, []keyspace.Range{R(q, half)})
}

func TestOnChangeInitialCallEvenWhenNothingOwned(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "b", "c"))
	sl := start(t, srv, nil)
	got := make(chan int, 2)
	sl.OnChange(func(acq, rel []keyspace.Range) { got <- len(acq) + len(rel) })
	select {
	case n := <-got:
		if n != 0 {
			t.Fatalf("n=%d", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("initial OnChange never fired")
	}
}

func lastReport(t *testing.T, srv *rangertest.Server, n int) *sharedv1.LoadReport {
	t.Helper()
	hbs, err := srv.WaitHeartbeats(testCtx(t), n)
	if err != nil {
		t.Fatal(err)
	}
	return hbs[n-1].Request.GetLoad()
}

func rangeLoads(r *sharedv1.LoadReport) map[[2]uint64]float64 {
	m := map[[2]uint64]float64{}
	for _, s := range r.GetRanges() {
		m[[2]uint64{s.GetStart(), s.GetEnd()}] = s.GetLoad()
	}
	return m
}

func rangeSamples(r *sharedv1.LoadReport) map[[2]uint64]uint64 {
	m := map[[2]uint64]uint64{}
	for _, s := range r.GetRanges() {
		m[[2]uint64{s.GetStart(), s.GetEnd()}] = s.GetSamples()
	}
	return m
}

func TestRecordLoadAndReport(t *testing.T) {
	srv := rangertest.New(t)
	srv.SetHeartbeatInterval(time.Hour) // heartbeats only when we Flush
	srv.Publish(rangertest.Assignment(1,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 1)),
		rangertest.RangeAssignment(half/2, rangertest.Rep("b", 1)),
		rangertest.RangeAssignment(half, rangertest.Rep("a", 1))))
	sl := start(t, srv, nil)
	if err := sl.Registered(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	// Registered returns on the first (background) heartbeat; drain its
	// window so the explicit one below measures only what we record.
	base := len(srv.Heartbeats())

	k0, kb, k2 := keyIn(0, half/2), keyIn(half/2, half), keyIn(half, keyspace.Size)
	for range 100 {
		sl.RecordLoadKey(k0, 1)
	}
	sl.RecordLoadKey(k2, 2.5)
	sl.RecordLoadKey(k2, 0.5)
	sl.RecordLoadKey(kb, 7) // not ours: misrouted
	sl.RecordLoadKey(k0, -3)
	sl.RecordLoadKey(k0, 0)
	sl.RecordLoadString("whatever", 0)
	if sl.Misrouted() != 1 {
		t.Fatalf("misrouted %d, want 1", sl.Misrouted())
	}

	before := time.Now()
	if err := flushLoad(t, sl); err != nil {
		t.Fatal(err)
	}
	r := lastReport(t, srv, base+1)
	if r.GetGeneration() != 1 {
		t.Fatalf("generation %d", r.GetGeneration())
	}
	if !r.GetWindowEnd().AsTime().After(r.GetWindowStart().AsTime()) || r.GetWindowEnd().AsTime().Before(before) {
		t.Fatalf("bad window %v..%v", r.GetWindowStart().AsTime(), r.GetWindowEnd().AsTime())
	}
	got := rangeLoads(r)
	want := map[[2]uint64]float64{{0, half / 2}: 100, {half, keyspace.Size}: 3}
	if len(got) != len(want) || got[[2]uint64{0, half / 2}] != 100 || got[[2]uint64{half, keyspace.Size}] != 3 {
		t.Fatalf("range loads %v, want %v", got, want)
	}
	// One sample per accepted call: the 100 unit calls and the two split
	// ones; misrouted, non-positive and zero-cost calls are not samples.
	if gs := rangeSamples(r); len(gs) != 2 || gs[[2]uint64{0, half / 2}] != 100 || gs[[2]uint64{half, keyspace.Size}] != 2 {
		t.Fatalf("range samples %v, want 100 and 2", gs)
	}
	// The next report starts from zero: window reset.
	if err := flushLoad(t, sl); err != nil {
		t.Fatal(err)
	}
	for k, l := range rangeLoads(lastReport(t, srv, base+2)) {
		if l != 0 {
			t.Fatalf("window not reset: %v=%v", k, l)
		}
	}
	for k, n := range rangeSamples(lastReport(t, srv, base+2)) {
		if n != 0 {
			t.Fatalf("samples not reset: %v=%v", k, n)
		}
	}
	// And owned-but-idle ranges are still listed (as zero).
	if n := len(lastReport(t, srv, base+2).GetRanges()); n != 2 {
		t.Fatalf("idle report has %d ranges, want 2", n)
	}
}

func TestLoadAcrossGenerationChange(t *testing.T) {
	srv := rangertest.New(t)
	srv.SetHeartbeatInterval(time.Hour)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	if err := sl.Registered(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	base := len(srv.Heartbeats())

	q := keyspace.Size / 4
	sl.RecordLoadKey(keyIn(0, q), 10)    // first quarter, under gen 1
	sl.RecordLoadKey(keyIn(q, half), 20) // second quarter, under gen 1

	// Gen 2 splits a's range at q, and a loses the second quarter.
	publish(t, srv, sl, rangertest.Assignment(2,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 1)),
		rangertest.RangeAssignment(q, rangertest.Rep("b", 2)),
		rangertest.RangeAssignment(half, rangertest.Rep("b", 1))))
	sl.RecordLoadKey(keyIn(0, q), 5) // under gen 2

	if err := flushLoad(t, sl); err != nil {
		t.Fatal(err)
	}
	r := lastReport(t, srv, base+1)
	if r.GetGeneration() != 2 {
		t.Fatalf("generation %d, want 2", r.GetGeneration())
	}
	// Load measured under gen 1's range [0,half) is spread over its pieces by
	// width: half goes to [0,q) and half to [q,half), plus the gen-2 load.
	// Total must be conserved.
	got := rangeLoads(r)
	var total float64
	for _, l := range got {
		total += l
	}
	if total != 35 {
		t.Fatalf("total load %v, want 35 (loads %v)", total, got)
	}
	// [0,q) carries the gen-2 load plus its width share of gen-1's 30.
	if got[[2]uint64{0, q}] != 20 || got[[2]uint64{q, half}] != 15 {
		t.Fatalf("loads %v, want [0,q)=20 [q,half)=15", got)
	}
	// The two gen-1 samples split by width like their load: one each way,
	// plus the gen-2 sample in [0,q).
	if gs := rangeSamples(r); gs[[2]uint64{0, q}] != 2 || gs[[2]uint64{q, half}] != 1 {
		t.Fatalf("samples %v, want [0,q)=2 [q,half)=1", gs)
	}
	var prevEnd uint64
	for _, s := range r.GetRanges() {
		if s.GetStart() < prevEnd || s.GetStart() >= s.GetEnd() {
			t.Fatalf("report ranges not sorted/disjoint: %v", r.GetRanges())
		}
		prevEnd = s.GetEnd()
	}
}

func TestRecordLoadConcurrentExact(t *testing.T) {
	srv := rangertest.New(t)
	srv.SetHeartbeatInterval(time.Hour)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	if err := sl.Registered(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	base := len(srv.Heartbeats())

	const workers, per = 16, 5000
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range per {
				sl.RecordLoadKey(keyspace.Key(uint64(w*per+i)%half), 1)
			}
		}()
	}
	// Reports race with the recording; the grand total must still add up.
	var total float64
	var samples uint64
	stop := make(chan struct{})
	flushed := make(chan struct{})
	go func() {
		defer close(flushed)
		for {
			select {
			case <-stop:
				return
			default:
				_ = sl.Flush(context.Background())
			}
		}
	}()
	wg.Wait()
	close(stop)
	<-flushed
	if err := flushLoad(t, sl); err != nil {
		t.Fatal(err)
	}
	hbs := srv.Heartbeats()
	for _, hb := range hbs[base:] {
		for _, s := range hb.Request.GetLoad().GetRanges() {
			total += s.GetLoad()
			samples += s.GetSamples()
		}
	}
	if total != workers*per {
		t.Fatalf("reported %v, recorded %d", total, workers*per)
	}
	if samples != workers*per {
		t.Fatalf("reported %d samples, recorded %d calls", samples, workers*per)
	}
}

func TestHeartbeatRegistersAndHonorsInterval(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithHeartbeatInterval(20*time.Millisecond))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, func(c *rangelet.Config) {
		c.Capacity = 2.5
		c.Zone = "z1"
		c.Labels = map[string]string{"role": "cache"}
	})

	hbs, err := srv.WaitHeartbeats(testCtx(t), 8)
	if err != nil {
		t.Fatal(err)
	}
	first := hbs[0].Request
	if first.GetTaskId() != "a" || first.GetAddress() != "a:80" || first.GetCapacity() != 2.5 ||
		first.GetZone() != "z1" || first.GetLabels()["role"] != "cache" ||
		first.GetIncarnation() != sl.Incarnation() || first.GetJob().GetName() != "job" ||
		first.GetState() != tasksv1.TaskState_TASK_STATE_ACTIVE {
		t.Fatalf("first heartbeat %v", first)
	}
	// The first heartbeat precedes any assignment; later ones report it.
	if last := hbs[len(hbs)-1].Request; last.GetAppliedGeneration() != 1 {
		t.Fatalf("applied generation %d", last.GetAppliedGeneration())
	}
	// Spacing follows the server's 20ms ±10% jitter: allow generous scheduler
	// slack above, but nothing can be much faster than 18ms.
	var sum time.Duration
	for i := 1; i < len(hbs); i++ {
		d := hbs[i].ReceivedAt.Sub(hbs[i-1].ReceivedAt)
		if d < 15*time.Millisecond {
			t.Fatalf("heartbeats %d..%d only %v apart", i-1, i, d)
		}
		sum += d
	}
	if avg := sum / time.Duration(len(hbs)-1); avg > 60*time.Millisecond {
		t.Fatalf("average heartbeat spacing %v, want ≈20ms", avg)
	}

	// A changed server-side interval takes effect.
	srv.SetHeartbeatInterval(time.Hour)
	n := len(srv.Heartbeats())
	// forge:lint-disable-next-line forge-test-fixed-sleep: negative assertion — no heartbeat may arrive; the window lets at most one already-scheduled beat through
	time.Sleep(100 * time.Millisecond)
	if m := len(srv.Heartbeats()); m > n+1 {
		t.Fatalf("heartbeats kept coming after interval raised: %d → %d", n, m)
	}
}

func TestHeartbeatFailureFailsStaticAndRetries(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithHeartbeatInterval(20*time.Millisecond))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	if err := sl.Registered(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	k := keyIn(0, half)
	h := sl.HandleKey(k)

	srv.FailHeartbeats(connect.NewError(connect.CodeUnavailable, "boom"))
	n := len(srv.Heartbeats())
	if _, err := srv.WaitHeartbeats(testCtx(t), n+3); err != nil { // it keeps trying
		t.Fatal(err)
	}
	if !sl.OwnsKey(k) || !h.Continuous() {
		t.Fatal("ownership must survive heartbeat failures")
	}
	srv.FailHeartbeats(nil)
	n = len(srv.Heartbeats())
	if _, err := srv.WaitHeartbeats(testCtx(t), n+2); err != nil {
		t.Fatal(err)
	}
}

func TestFailedHeartbeatCarriesLoadForward(t *testing.T) {
	srv := rangertest.New(t)
	srv.SetHeartbeatInterval(time.Hour)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	if err := sl.Registered(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	base := len(srv.Heartbeats())
	k := keyIn(0, half)

	sl.RecordLoadKey(k, 4)
	srv.FailHeartbeats(connect.NewError(connect.CodeUnavailable, "down"))
	if err := flushLoad(t, sl); err == nil {
		t.Fatal("want heartbeat error")
	}
	sl.RecordLoadKey(k, 6)
	srv.FailHeartbeats(nil)
	if err := flushLoad(t, sl); err != nil {
		t.Fatal(err)
	}
	r := lastReport(t, srv, base+2)
	if got := rangeLoads(r)[[2]uint64{0, half}]; got != 10 {
		t.Fatalf("carried load %v, want 10", got)
	}
	if got := rangeSamples(r)[[2]uint64{0, half}]; got != 2 {
		t.Fatalf("carried samples %d, want 2", got)
	}
}

func TestStaleStreamTriggersRedial(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithHeartbeatInterval(10*time.Millisecond))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	// The server has gen 2 but the open stream never delivers it.
	srv.SetLatest(rangertest.Even(2, 2, "b", "a"))
	waitGen(t, sl, 2)
	if got := len(srv.WatchRequests()); got < 2 {
		t.Fatalf("expected a redial, saw %d watch requests", got)
	}
}

func TestDrainAndClose(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithHeartbeatInterval(time.Hour))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	if err := sl.Registered(testCtx(t)); err != nil {
		t.Fatal(err)
	}

	if err := sl.Drain(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	hbs := srv.Heartbeats()
	if hbs[len(hbs)-1].Request.GetState() != tasksv1.TaskState_TASK_STATE_DRAINING {
		t.Fatal("Drain must send DRAINING")
	}

	if err := sl.Close(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	ds := srv.Deregistrations()
	if len(ds) != 1 || ds[0].GetTaskId() != "a" || ds[0].GetIncarnation() != sl.Incarnation() || ds[0].GetJob().GetName() != "job" {
		t.Fatalf("deregistrations %v", ds)
	}
	n := len(srv.Heartbeats())
	if err := sl.Close(testCtx(t)); err != nil { // idempotent, no second deregister
		t.Fatal(err)
	}
	if len(srv.Deregistrations()) != 1 || len(srv.Heartbeats()) != n {
		t.Fatal("second Close must do nothing")
	}
	if err := sl.Flush(testCtx(t)); !errors.Is(err, rangerclient.ErrClosed) {
		t.Fatalf("Flush after Close = %v, want ErrClosed", err)
	}
	// Ownership still answers after Close.
	if !sl.OwnsKey(keyIn(0, half)) {
		t.Fatal("ownership must survive Close")
	}
	if err := sl.Start(context.Background()); !errors.Is(err, rangerclient.ErrClosed) {
		t.Fatalf("Start after Close = %v", err)
	}
}

func TestCloseWithServerDownReturnsError(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	if err := sl.Registered(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	srv.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sl.Close(ctx); err == nil {
		t.Fatal("deregister against a dead server should report an error")
	}
	if !sl.OwnsKey(keyIn(0, half)) {
		t.Fatal("still fail-static after failed Close")
	}
}

func TestCloseBeforeStart(t *testing.T) {
	srv := rangertest.New(t)
	sl, _ := rangelet.New(rangelet.Config{Config: srv.Config(), TaskID: "a", Address: "a:80"})
	if err := sl.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(srv.Deregistrations()) != 0 {
		t.Fatal("never-started rangelet must not deregister")
	}
}

func TestStartTwiceFails(t *testing.T) {
	srv := rangertest.New(t)
	sl, _ := rangelet.New(rangelet.Config{Config: srv.Config(), TaskID: "a", Address: "a:80"})
	if err := sl.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer sl.Close(context.Background())
	if err := sl.Start(context.Background()); err == nil {
		t.Fatal("second Start must fail")
	}
}

func TestPrehashedPanicsOnRawKeys(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, func(c *rangelet.Config) { c.Prehashed = true })
	if !sl.OwnsKey(0) {
		t.Fatal("OwnsKey on prehashed rangelet")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("Owns on a prehashed rangelet must panic")
		}
	}()
	sl.Owns([]byte("k"))
}

func TestWaitGeneration(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	ctx := testCtx(t)
	if err := sl.WaitGeneration(ctx, 1); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- sl.WaitGeneration(ctx, 2) }()
	srv.Publish(rangertest.Even(2, 2, "b", "a"))
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	// Ownership already reflects gen 2 when the wait returns.
	if sl.OwnsKey(keyIn(0, half)) || !sl.OwnsKey(keyIn(half, keyspace.Size)) {
		t.Fatal("Owns does not reflect the awaited generation")
	}
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := sl.WaitGeneration(short, 99); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
}

func TestOwnerOf(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Assignment(4,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 1), rangertest.Rep("c", 3)),
		rangertest.RangeAssignment(half, rangertest.Rep("b", 2))))
	sl := start(t, srv, nil)

	got := sl.OwnerOfKey(keyIn(0, half))
	want := []rangelet.Owner{{TaskID: "a", Address: "a:80", Since: 1}, {TaskID: "c", Address: "c:80", Since: 3}}
	if !slices.Equal(got, want) {
		t.Fatalf("OwnerOfKey = %+v, want %+v", got, want)
	}
	if got := sl.OwnerOfKey(keyIn(half, keyspace.Size)); len(got) != 1 || got[0].TaskID != "b" || got[0].Address != "b:80" || got[0].Since != 2 {
		t.Fatalf("OwnerOfKey(other half) = %+v", got)
	}
	for _, s := range []string{"x", "user:1", "beta"} {
		a, b, c := sl.OwnerOfString(s), sl.OwnerOf([]byte(s)), sl.OwnerOfKey(keyspace.HashString(s))
		if !slices.Equal(a, c) || !slices.Equal(b, c) {
			t.Fatalf("variants disagree for %q: %v %v %v", s, a, b, c)
		}
	}

	// Callers must be free to modify the result.
	got[0].Address = "mutated"
	if sl.OwnerOfKey(keyIn(0, half))[0].Address != "a:80" {
		t.Fatal("OwnerOf result aliases internal state")
	}
}

func TestOwnerOfBeforeAssignmentAndPrehashed(t *testing.T) {
	srv := rangertest.New(t)
	sl, _ := rangelet.New(rangelet.Config{Config: srv.Config(), TaskID: "a", Address: "a:80"})
	if sl.OwnerOfKey(0) != nil {
		t.Fatal("no assignment: want nil")
	}
	cfg := srv.Config()
	cfg.Prehashed = true
	ph, _ := rangelet.New(rangelet.Config{Config: cfg, TaskID: "a", Address: "a:80"})
	defer func() {
		if recover() == nil {
			t.Fatal("OwnerOf on a prehashed rangelet must panic")
		}
	}()
	ph.OwnerOf([]byte("k"))
}

func TestWaitReleased(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithHeartbeatInterval(time.Hour))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	ctx := testCtx(t)

	errc := make(chan error, 1)
	go func() { errc <- sl.WaitReleased(ctx) }()
	if err := sl.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	// Ranger moves part of a's range away: still not released.
	srv.Publish(rangertest.Assignment(2,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 1)),
		rangertest.RangeAssignment(half/2, rangertest.Rep("b", 2)),
		rangertest.RangeAssignment(half, rangertest.Rep("b", 1))))
	if err := sl.WaitGeneration(ctx, 2); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errc:
		t.Fatalf("WaitReleased returned with ranges still owned: %v", err)
	case <-time.After(20 * time.Millisecond): // forge:lint-disable-line forge-test-fixed-sleep: negative assertion
	}
	srv.Publish(rangertest.Even(3, 3, "b"))
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if len(sl.OwnedRanges()) != 0 {
		t.Fatal("still owns ranges after WaitReleased")
	}
	// Already released: immediate.
	if err := sl.WaitReleased(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestWaitReleasedContextAndClose(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := sl.WaitReleased(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want deadline exceeded", err)
	}
	errc := make(chan error, 1)
	go func() { errc <- sl.WaitReleased(context.Background()) }()
	if err := sl.Close(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; !errors.Is(err, rangerclient.ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestCancelledStartContextWarnsOnce(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	var mu sync.Mutex
	var buf strings.Builder
	wrote := make(chan struct{}, 64)
	w := writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		n, err := buf.Write(p)
		mu.Unlock()
		select {
		case wrote <- struct{}{}:
		default:
		}
		return n, err
	})
	cfg := srv.Config()
	cfg.Logger = slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelWarn}))
	sl, _ := rangelet.New(rangelet.Config{Config: cfg, TaskID: "a", Address: "a:80"})
	ctx, cancel := context.WithCancel(context.Background())
	if err := sl.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := sl.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-wrote:
	case <-time.After(5 * time.Second):
		t.Fatal("no warning logged after the Start context was cancelled")
	}
	_ = sl.Close(testCtx(t))
	mu.Lock()
	defer mu.Unlock()
	if n := strings.Count(buf.String(), "Start context was cancelled"); n != 1 {
		t.Fatalf("warned %d times, want exactly 1:\n%s", n, buf.String())
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// flushLoad flushes after the shortest window the server accepts has passed
// (the client otherwise carries the window into the next report, and sends no
// load now).
func flushLoad(t *testing.T, sl *rangelet.Rangelet) error {
	t.Helper()
	// forge:lint-disable-next-line forge-test-fixed-sleep: the window must age past the 100ms floor the server enforces; no event signals that
	time.Sleep(120 * time.Millisecond)
	return sl.Flush(testCtx(t))
}
