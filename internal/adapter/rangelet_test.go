package adapter_test

import (
	"context"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"

	"github.com/reliant-labs/forge/pkg/testkit"

	adapterv1 "github.com/reliant-labs/ranger/gen/ranger/adapter/v1"
	"github.com/reliant-labs/ranger/internal/adapter"
	"github.com/reliant-labs/ranger/internal/jobinfo"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

const half = keyspace.Size / 2

var (
	low  = slice(1)                 // in a's half of rangertest.Even(_, _, "a", "b")
	high = slice(keyspace.Size - 1) // in b's half
)

// started returns a rangelet-mode harness whose task "a" has started and
// holds the low half at generation 2, which the router has too.
func started(t *testing.T, o harnessOpts) *harness {
	t.Helper()
	h := newHarness(t, o)
	ctx := context.Background()
	if _, err := h.rangelet.Start(ctx, &adapterv1.StartRequest{}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.rangelet.Start(ctx, &adapterv1.StartRequest{}); err != nil {
		t.Fatalf("Start is not idempotent: %v", err)
	}
	h.fake.Publish(rangertest.Even(2, 1, "a", "b"))
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := h.rangelet.GetStatus(wctx, &adapterv1.RangeletServiceGetStatusRequest{WaitReady: true}); err != nil {
		t.Fatal(err)
	}
	// The router follows the assignment on a watch of its own.
	if _, err := h.router.GetStatus(wctx, &adapterv1.RouterServiceGetStatusRequest{WaitReady: true}); err != nil {
		t.Fatal(err)
	}
	return h
}

func TestRangeletStartRegistersAndOwns(t *testing.T) {
	h := newHarness(t, harnessOpts{})
	ctx := context.Background()
	st, err := h.rangelet.GetStatus(ctx, &adapterv1.RangeletServiceGetStatusRequest{})
	if err != nil || st.GetStarted() || st.GetRegistered() || st.GetTaskId() != "a" || st.GetAddress() != "a:80" || st.GetAdapterIncarnation() == "" {
		t.Fatalf("status before Start = %v, %v", st, err)
	}
	if _, err := h.rangelet.GetStatus(ctx, &adapterv1.RangeletServiceGetStatusRequest{WaitReady: true}); code(err) != connect.CodeFailedPrecondition {
		t.Fatalf("wait_ready before Start = %v, want FAILED_PRECONDITION", err)
	}
	if len(h.fake.Heartbeats()) != 0 {
		t.Fatal("the task registered before Start")
	}
	h2 := started(t, harnessOpts{})
	testkit.Eventually(t, "registered", func() bool {
		st, _ := h2.rangelet.GetStatus(ctx, &adapterv1.RangeletServiceGetStatusRequest{})
		return st.GetRegistered()
	})
	hb := h2.fake.Heartbeats()[0].Request
	if hb.GetTaskId() != "a" || hb.GetAddress() != "a:80" {
		t.Fatalf("heartbeat %v", hb)
	}
	owns, err := h2.rangelet.Owns(ctx, &adapterv1.OwnsRequest{Keys: []*adapterv1.Key{low, high}})
	if err != nil || len(owns.GetOwned()) != 2 || !owns.GetOwned()[0] || owns.GetOwned()[1] || owns.GetGeneration() != 2 {
		t.Fatalf("Owns = %v, %v; want [true false] at 2", owns, err)
	}
	rs, err := h2.rangelet.OwnedRanges(ctx, &adapterv1.OwnedRangesRequest{})
	if err != nil || len(rs.GetRanges()) != 1 || rs.GetRanges()[0].GetStart() != 0 || rs.GetRanges()[0].GetEnd() != half {
		t.Fatalf("OwnedRanges = %v, %v", rs, err)
	}
	st, _ = h2.rangelet.GetStatus(ctx, &adapterv1.RangeletServiceGetStatusRequest{})
	if st.GetOwnedFraction() != 0.5 || !st.GetReady() || st.GetGeneration() != 2 {
		t.Fatalf("status %v", st)
	}
	// RouterService is served in rangelet mode too, for forwarding.
	r, err := h2.router.Route(ctx, &adapterv1.RouteRequest{Key: high})
	if err != nil || r.GetRoute().GetTaskId() != "b" {
		t.Fatalf("Route in rangelet mode = %v, %v", r, err)
	}
}

// TestHandleContinuity: a handle stays continuous while the key stays, and
// turns non-continuous once the key moved away and back, even though the task
// owns the key again; release forgets it.
func TestHandleContinuity(t *testing.T) {
	h := started(t, harnessOpts{})
	ctx := context.Background()
	ah, err := h.rangelet.AcquireHandle(ctx, &adapterv1.AcquireHandleRequest{Key: low})
	if err != nil || !ah.GetOwned() || ah.GetHandleId() == 0 || ah.GetGeneration() != 2 || ah.GetToken().GetJobId() != "job-1" ||
		ah.GetToken().GetGeneration() != 1 || ah.GetExpiresAt() == nil {
		t.Fatalf("AcquireHandle = %v, %v", ah, err)
	}
	other, _ := h.rangelet.AcquireHandle(ctx, &adapterv1.AcquireHandleRequest{Key: high})
	if other.GetOwned() || other.GetHandleId() != 0 || other.GetToken() != nil {
		t.Fatalf("handle of a key not owned = %v", other)
	}
	check := func(id uint64, release bool) *adapterv1.CheckHandleResponse {
		t.Helper()
		r, err := h.rangelet.CheckHandle(ctx, &adapterv1.CheckHandleRequest{HandleId: id, Release: release})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := check(ah.GetHandleId(), false); !r.GetKnown() || !r.GetContinuous() {
		t.Fatalf("fresh handle: %v", r)
	}
	// Away to b, then back to a with a new Since.
	h.fake.Publish(rangertest.Even(3, 3, "b", "b"))
	h.fake.Publish(rangertest.Even(4, 4, "a", "b"))
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	testkit.Eventually(t, "generation 4", func() bool {
		st, _ := h.rangelet.GetStatus(wctx, &adapterv1.RangeletServiceGetStatusRequest{})
		return st.GetGeneration() == 4
	})
	if owns, _ := h.rangelet.Owns(ctx, &adapterv1.OwnsRequest{Keys: []*adapterv1.Key{low}}); !owns.GetOwned()[0] {
		t.Fatal("the key is owned again")
	}
	if r := check(ah.GetHandleId(), true); !r.GetKnown() || r.GetContinuous() {
		t.Fatalf("handle across away-and-back: %v, want known and not continuous", r)
	}
	if r := check(ah.GetHandleId(), false); r.GetKnown() || r.GetContinuous() {
		t.Fatalf("released handle: %v, want unknown", r)
	}
	fresh, _ := h.rangelet.AcquireHandle(ctx, &adapterv1.AcquireHandleRequest{Key: low})
	if fresh.GetToken().GetGeneration() != 4 {
		t.Fatalf("token after the move = %v, want generation 4", fresh.GetToken())
	}
	if _, err := h.rangelet.ReleaseHandles(ctx, &adapterv1.ReleaseHandlesRequest{HandleIds: []uint64{fresh.GetHandleId(), 12345}}); err != nil {
		t.Fatal(err)
	}
	if r := check(fresh.GetHandleId(), false); r.GetKnown() {
		t.Fatal("ReleaseHandles did not forget the handle")
	}
}

func TestHandleTableBounds(t *testing.T) {
	h := started(t, harnessOpts{tweak: func(c *adapter.Config) { c.MaxHandles = 2; c.HandleTTL = 300 * time.Millisecond }})
	ctx := context.Background()
	var ids []uint64
	for range 3 {
		ah, err := h.rangelet.AcquireHandle(ctx, &adapterv1.AcquireHandleRequest{Key: low})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, ah.GetHandleId())
	}
	known := func(id uint64) bool {
		r, err := h.rangelet.CheckHandle(ctx, &adapterv1.CheckHandleRequest{HandleId: id})
		if err != nil {
			t.Fatal(err)
		}
		return r.GetKnown()
	}
	if known(ids[0]) || !known(ids[1]) || !known(ids[2]) {
		t.Fatal("a full table must evict the oldest handle and keep the others")
	}
	testkit.Eventually(t, "handles to expire", func() bool { return !known(ids[1]) && !known(ids[2]) })
}

func TestWatchOwnershipStreamsChanges(t *testing.T) {
	h := newHarness(t, harnessOpts{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := h.rangelet.WatchOwnership(ctx, &adapterv1.WatchOwnershipRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.rangelet.Start(ctx, &adapterv1.StartRequest{}); err != nil {
		t.Fatal(err)
	}
	h.fake.Publish(rangertest.Even(2, 1, "a", "b"))
	first, err := stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if !first.GetInitial() || len(first.GetAcquired()) != 1 || first.GetAcquired()[0].GetEnd() != half || len(first.GetReleased()) != 0 {
		t.Fatalf("first message = %v", first)
	}
	h.fake.Publish(rangertest.Even(3, 1, "b", "b"))
	next, err := stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if next.GetInitial() || len(next.GetReleased()) != 1 || next.GetReleased()[0].GetEnd() != half || len(next.GetAcquired()) != 0 || next.GetGeneration() != 3 {
		t.Fatalf("second message = %v", next)
	}
}

func TestWatchersAreBounded(t *testing.T) {
	h := newHarness(t, harnessOpts{tweak: func(c *adapter.Config) { c.MaxWatchers = 1 }})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s1, err := h.rangelet.WatchOwnership(ctx, &adapterv1.WatchOwnershipRequest{})
	if err != nil {
		t.Fatal(err)
	}
	_ = s1
	testkit.Eventually(t, "the second stream to be refused", func() bool {
		s2, err := h.rangelet.WatchOwnership(ctx, &adapterv1.WatchOwnershipRequest{})
		if err != nil {
			return code(err) == connect.CodeResourceExhausted
		}
		_, err = s2.Receive()
		return code(err) == connect.CodeResourceExhausted
	})
}

// TestRecordLoadReachesHeartbeats: samples recorded through the adapter are
// reported with the task's heartbeats, attributed to the owned range.
func TestRecordLoadReachesHeartbeats(t *testing.T) {
	h := started(t, harnessOpts{})
	ctx := context.Background()
	resp, err := h.rangelet.RecordLoad(ctx, &adapterv1.RangeletServiceRecordLoadRequest{Samples: []*adapterv1.LoadSample{
		{Key: low}, {Key: low, Cost: 2}, {Key: low, Cost: -1},
	}})
	if err != nil || resp.GetAccepted() != 2 {
		t.Fatalf("RecordLoad = %v, %v; want 2 accepted (the negative cost dropped)", resp, err)
	}
	testkit.Eventually(t, "a heartbeat to carry the load", func() bool {
		for _, hb := range h.fake.Heartbeats() {
			for _, e := range hb.Request.GetLoad().GetRanges() {
				if e.GetLoad() >= 3 {
					return true
				}
			}
		}
		return false
	})
}

// TestDrainSharedWithShutdown: Drain(wait) moves the ranges away and
// returns released; Start is refused afterwards; and the shutdown that
// follows only deregisters.
func TestDrainSharedWithShutdown(t *testing.T) {
	h := started(t, harnessOpts{tweak: func(c *adapter.Config) { c.DrainTimeout, c.Linger = 10*time.Second, 10*time.Millisecond }})
	ctx := context.Background()
	// The control plane moves a's range away once it sees DRAINING.
	go func() {
		for {
			for _, hb := range h.fake.Heartbeats() {
				if hb.Request.GetState().String() == "TASK_STATE_DRAINING" {
					h.fake.Publish(rangertest.Even(3, 1, "b", "b"))
					return
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	d, err := h.rangelet.Drain(wctx, &adapterv1.DrainRequest{Wait: true})
	if err != nil || !d.GetReleased() {
		t.Fatalf("Drain = %v, %v; want released", d, err)
	}
	if _, err := h.rangelet.Start(ctx, &adapterv1.StartRequest{}); err != nil {
		t.Fatalf("Start after Start is a no-op even while draining: %v", err)
	}
	st, _ := h.rangelet.GetStatus(ctx, &adapterv1.RangeletServiceGetStatusRequest{})
	if !st.GetDraining() {
		t.Fatal("status does not report draining")
	}
	h.cancel()
	if err := testkit.Receive(t, "Run to end", h.done); err != nil {
		t.Fatalf("Run = %v", err)
	}
	h.done <- nil
	if n := len(h.fake.Deregistrations()); n != 1 {
		t.Fatalf("%d deregistrations, want 1", n)
	}
}

func TestDrainBeforeStartRefusesStart(t *testing.T) {
	h := newHarness(t, harnessOpts{})
	ctx := context.Background()
	d, err := h.rangelet.Drain(ctx, &adapterv1.DrainRequest{Wait: true})
	if err != nil || !d.GetReleased() {
		t.Fatalf("Drain before Start = %v, %v; want released at once", d, err)
	}
	if _, err := h.rangelet.Start(ctx, &adapterv1.StartRequest{}); code(err) != connect.CodeFailedPrecondition {
		t.Fatalf("Start after Drain = %v, want FAILED_PRECONDITION", err)
	}
}

func TestAutoStart(t *testing.T) {
	h := newHarness(t, harnessOpts{tweak: func(c *adapter.Config) { c.AutoStart = true }})
	testkit.Eventually(t, "a heartbeat without Start", func() bool { return len(h.fake.Heartbeats()) > 0 })
}

func TestSupersededEndsRun(t *testing.T) {
	h := started(t, harnessOpts{})
	h.fake.SupersedeHeartbeats(true)
	err := testkit.Receive(t, "Run to end", h.done)
	h.done <- err
	if err == nil {
		t.Fatal("Run returned nil for a superseded task")
	}
	if n := len(h.fake.Deregistrations()); n != 0 {
		t.Fatalf("a superseded task deregistered (%d): it would evict the newer process", n)
	}
}

// TestLeasedWaitOwnsAndToken: in a LEASED job a PENDING replica does not
// own; AcquireHandle{wait} waits out the handoff and returns the fencing
// token of the promotion; without wait it does not.
func TestLeasedWaitOwnsAndToken(t *testing.T) {
	h := newHarness(t, harnessOpts{info: jobinfo.Info{Leased: true}, fakeOpts: []rangertest.Option{rangertest.WithLeases(2 * time.Second)}})
	ctx := context.Background()
	if _, err := h.rangelet.Start(ctx, &adapterv1.StartRequest{}); err != nil {
		t.Fatal(err)
	}
	testkit.Eventually(t, "a heartbeat", func() bool { return len(h.fake.Heartbeats()) > 0 })
	inc := h.fake.Heartbeats()[0].Request.GetIncarnation()
	leased := func(gen uint64, st keyspace.ReplicaState) *keyspace.Assignment {
		a := rangertest.Assignment(gen,
			rangertest.RangeAssignment(0, rangertest.RepState("a", gen, st)),
			rangertest.RangeAssignment(half, rangertest.Rep("b", 1)))
		if st != keyspace.StateActive {
			a.Ranges[0].Replicas = append(a.Ranges[0].Replicas, rangertest.Rep("b", 1))
		}
		a.Leased = true
		task := a.Tasks["a"]
		task.Incarnation = rangertest.Incarnation(a.JobID, "a", inc)
		a.Tasks["a"] = task
		return a
	}
	h.fake.Publish(leased(2, keyspace.StatePending))
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := h.rangelet.GetStatus(wctx, &adapterv1.RangeletServiceGetStatusRequest{WaitReady: true}); err != nil {
		t.Fatal(err)
	}
	if ah, _ := h.rangelet.AcquireHandle(ctx, &adapterv1.AcquireHandleRequest{Key: low}); ah.GetOwned() {
		t.Fatal("a PENDING replica owns its key")
	}
	got := make(chan *adapterv1.AcquireHandleResponse, 1)
	go func() {
		ah, err := h.rangelet.AcquireHandle(wctx, &adapterv1.AcquireHandleRequest{Key: low, Wait: true})
		if err != nil {
			t.Error(err)
		}
		got <- ah
	}()
	// The call must still be waiting: the key is PENDING for this task.
	select {
	case ah := <-got:
		t.Fatalf("AcquireHandle(wait) returned %v before the handoff", ah)
	// forge:lint-disable-next-line forge-test-fixed-sleep: asserting that nothing happens for a while
	case <-time.After(100 * time.Millisecond):
	}
	h.fake.Publish(leased(3, keyspace.StateActive))
	ah := testkit.Receive(t, "the wait to end", got)
	if !ah.GetOwned() || ah.GetToken().GetGeneration() != 3 || ah.GetToken().GetJobId() != "job-1" {
		t.Fatalf("AcquireHandle(wait) = %v; want owned with token generation 3", ah)
	}
	st, _ := h.rangelet.GetStatus(ctx, &adapterv1.RangeletServiceGetStatusRequest{})
	if !st.GetLeased() || st.GetLeaseExpiry() == nil {
		t.Fatalf("status %v: want leased with a lease expiry", st)
	}
	// A key the task is not about to own fails fast with owned=false.
	if ah, err := h.rangelet.AcquireHandle(wctx, &adapterv1.AcquireHandleRequest{Key: high, Wait: true}); err != nil || ah.GetOwned() {
		t.Fatalf("AcquireHandle(wait) of b's key = %v, %v", ah, err)
	}
}

// TestOwnsAnswersComeFromOneGeneration: while assignments flip a's half of
// the key space back and forth, every Owns answer must match the ownership of
// the generation it reports — a batch never mixes two assignments.
func TestOwnsAnswersComeFromOneGeneration(t *testing.T) {
	testkit.Slow(t, "flips the assignment for a few seconds while calling Owns")
	h := started(t, harnessOpts{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	keys := make([]*adapterv1.Key, adapter.MaxBatch)
	for i := range keys {
		keys[i] = slice(uint64(i) * (keyspace.Size / uint64(len(keys))))
	}
	// Even generations: a owns the low half; odd ones: the high half.
	lowIsA := func(gen uint64) bool { return gen%2 == 0 }
	stop := make(chan struct{})
	published := make(chan struct{})
	go func() {
		defer close(published)
		for gen := uint64(3); ; gen++ {
			select {
			case <-stop:
				return
			default:
			}
			if lowIsA(gen) {
				h.fake.Publish(rangertest.Even(gen, gen, "a", "b"))
			} else {
				h.fake.Publish(rangertest.Even(gen, gen, "b", "a"))
			}
			testkit.Eventually(t, "the adapter to apply the generation", func() bool {
				st, _ := h.rangelet.GetStatus(ctx, &adapterv1.RangeletServiceGetStatusRequest{})
				return st.GetGeneration() >= gen
			})
		}
	}()
	defer func() { close(stop); <-published }()
	seen := map[uint64]bool{}
	for n := 0; n < 300 && len(seen) < 20; n++ {
		resp, err := h.rangelet.Owns(ctx, &adapterv1.OwnsRequest{Keys: keys})
		if code(err) == connect.CodeAborted {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		gen := resp.GetGeneration()
		seen[gen] = true
		for i, owned := range resp.GetOwned() {
			wantOwned := (keys[i].GetSliceKey() < half) == lowIsA(gen)
			if owned != wantOwned {
				t.Fatalf("Owns says generation %d but keys[%d] answers owned=%v, which is another generation's answer", gen, i, owned)
			}
		}
	}
	if len(seen) < 3 {
		t.Fatalf("saw only %d generations; the test did not exercise changes", len(seen))
	}
}
