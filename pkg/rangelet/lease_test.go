package rangelet_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

// leasedFor builds a LEASED assignment at gen: task a's replicas on the low
// half and b's on the high half, a's in state st, with a's incarnation set to
// inc (the rangelet's own, unless a test wants another).
func leasedFor(gen uint64, inc string, st keyspace.ReplicaState) *keyspace.Assignment {
	a := rangertest.Assignment(gen,
		rangertest.RangeAssignment(0, rangertest.RepState("a", gen, st)),
		rangertest.RangeAssignment(half, rangertest.Rep("b", 1)))
	if st != keyspace.StateActive {
		// A range needs a replica that is not revoking: give it b too.
		a.Ranges[0].Replicas = append(a.Ranges[0].Replicas, rangertest.Rep("b", 1))
	}
	a.Leased = true
	t := a.Tasks["a"]
	t.Incarnation = rangertest.Incarnation(a.JobID, "a", inc)
	a.Tasks["a"] = t
	return a
}

// waitFor polls cond (the lease and ownership change on background
// goroutines) until it holds or the test context ends.
func waitLeased(t *testing.T, what string, cond func() bool) {
	t.Helper()
	ctx := testCtx(t)
	for !cond() {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", what)
		case <-time.After(time.Millisecond):
		}
	}
}

func TestLeasedOwnsNeedsLeaseStateAndIncarnation(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithLeases(time.Hour))
	srv.Publish(rangertest.Even(1, 1, "a", "b")) // placeholder until we know the incarnation
	sl := start(t, srv, nil)
	lo, hi := keyIn(0, half), keyIn(half, keyspace.Size)

	publish(t, srv, sl, leasedFor(2, sl.Incarnation(), keyspace.StateActive))
	waitLeased(t, "a lease", func() bool { return !sl.LeaseExpiry().IsZero() })
	if !sl.OwnsKey(lo) || sl.OwnsKey(hi) || !sl.Leased() {
		t.Fatalf("active replica with a lease: Owns(lo)=%v Owns(hi)=%v leased=%v", sl.OwnsKey(lo), sl.OwnsKey(hi), sl.Leased())
	}
	h := sl.HandleKey(lo)
	if tok := h.Token(); tok.JobID != "job-1" || tok.Generation != 2 {
		t.Errorf("token = %+v, want job-1 since generation 2", tok)
	}

	publish(t, srv, sl, leasedFor(3, sl.Incarnation(), keyspace.StatePending))
	if sl.OwnsKey(lo) || h.Continuous() {
		t.Error("a pending replica is not served")
	}
	publish(t, srv, sl, leasedFor(4, sl.Incarnation(), keyspace.StateRevoking))
	if sl.OwnsKey(lo) {
		t.Error("a revoking replica is not served")
	}
	publish(t, srv, sl, leasedFor(5, "someone-else", keyspace.StateActive))
	if sl.OwnsKey(lo) {
		t.Error("an assignment naming another incarnation of this task serves nothing")
	}
	publish(t, srv, sl, leasedFor(6, sl.Incarnation(), keyspace.StateActive))
	if !sl.OwnsKey(lo) {
		t.Fatal("active again")
	}

	// A fence above the held generation makes the lease cover nothing.
	srv.SetLeaseFence(7, "")
	if err := sl.Flush(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if sl.OwnsKey(lo) {
		t.Error("a lease fenced above the held generation must not cover it")
	}
	publish(t, srv, sl, leasedFor(7, sl.Incarnation(), keyspace.StateActive))
	if !sl.OwnsKey(lo) {
		t.Error("the fenced generation itself is covered")
	}
	// A lease for another job covers nothing.
	srv.SetLeaseFence(0, "other-job")
	if err := sl.Flush(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if sl.OwnsKey(lo) {
		t.Error("a lease for another job must not cover this one")
	}
}

func TestLeasedLapseReleasesAndRenewalReacquires(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithLeases(300*time.Millisecond), rangertest.WithHeartbeatInterval(50*time.Millisecond))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	var (
		mu     sync.Mutex
		events []string
	)
	sl := start(t, srv, func(c *rangelet.Config) {})
	sl.OnChange(func(acq, rel []keyspace.Range) {
		mu.Lock()
		defer mu.Unlock()
		if len(rel) > 0 {
			events = append(events, "released")
		}
		if len(acq) > 0 {
			events = append(events, "acquired")
		}
	})
	lo := keyIn(0, half)
	publish(t, srv, sl, leasedFor(2, sl.Incarnation(), keyspace.StateActive))
	waitLeased(t, "ownership", func() bool { return sl.OwnsKey(lo) })
	h := sl.HandleKey(lo)

	srv.WithholdLeases(true)
	waitLeased(t, "the lease to lapse", func() bool { return !sl.OwnsKey(lo) })
	if h.Continuous() {
		t.Error("a handle must not be continuous across a lapsed lease")
	}
	if len(sl.OwnedRanges()) != 0 {
		t.Errorf("OwnedRanges with no lease = %v", sl.OwnedRanges())
	}
	srv.WithholdLeases(false)
	waitLeased(t, "renewal", func() bool { return sl.OwnsKey(lo) })
	if h.Continuous() {
		t.Error("renewal after a lapse starts a new lease epoch; old handles stay broken")
	}
	waitLeased(t, "OnChange to report the lapse and the renewal", func() bool {
		mu.Lock()
		defer mu.Unlock()
		n := len(events)
		return n >= 2 && events[n-2] == "released" && events[n-1] == "acquired"
	})
}

func TestLeasedAcknowledgesAtOnce(t *testing.T) {
	// A heartbeat interval far longer than the test: only the kick can send
	// the second heartbeat.
	srv := rangertest.New(t, rangertest.WithLeases(time.Hour), rangertest.WithHeartbeatInterval(time.Hour))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	if err := sl.Registered(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	base := len(srv.Heartbeats())
	revoking := leasedFor(2, sl.Incarnation(), keyspace.StateRevoking)
	revoking.PublishID = "pid-2"
	srv.Publish(revoking)
	hbs, err := srv.WaitHeartbeats(testCtx(t), base+1)
	if err != nil {
		t.Fatal(err)
	}
	last := hbs[len(hbs)-1].Request
	if !last.GetLeaseAware() {
		t.Error("heartbeats must say lease_aware")
	}
	if last.GetAppliedGeneration() != 2 || last.GetAppliedPublishId() != "pid-2" {
		t.Errorf("the acknowledgement reports generation %d publish_id %q, want 2 and pid-2 (design fix 25)",
			last.GetAppliedGeneration(), last.GetAppliedPublishId())
	}
}

// reportedLoad sums the load of every report in hbs.
func reportedLoad(hbs []rangertest.Heartbeat) float64 {
	var sum float64
	for _, hb := range hbs {
		for _, r := range hb.Request.GetLoad().GetRanges() {
			sum += r.GetLoad()
		}
	}
	return sum
}

// TestLeasedAckNotHeldBehindFlush: a Flush waits out a load window shorter
// than the server's 100ms floor, but it must not hold the heartbeat slot
// while it does. A LEASED assignment arriving meanwhile is acknowledged at
// once — the handoff waits on that acknowledgement — and the Flush's own
// heartbeat still reports everything recorded before it.
func TestLeasedAckNotHeldBehindFlush(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithLeases(time.Hour), rangertest.WithHeartbeatInterval(time.Hour))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	if err := sl.Registered(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	ackedGen := func(gen uint64) func() bool {
		return func() bool {
			for _, hb := range srv.Heartbeats() {
				if hb.Request.GetAppliedGeneration() == gen {
					return true
				}
			}
			return false
		}
	}
	publish(t, srv, sl, leasedFor(2, sl.Incarnation(), keyspace.StateActive))
	if err := sl.Flush(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	// The window restarted at that heartbeat, so a Flush now has most of
	// 100ms to wait out.
	base := len(srv.Heartbeats())
	sl.RecordLoadKey(keyIn(0, half), 1)
	flushed := make(chan error, 1)
	go func() { flushed <- sl.Flush(testCtx(t)) }()
	srv.Publish(leasedFor(3, sl.Incarnation(), keyspace.StateRevoking))
	if err := srv.WaitFor(testCtx(t), ackedGen(3)); err != nil {
		t.Fatal("generation 3 was never acknowledged")
	}
	var first rangertest.Heartbeat
	for _, hb := range srv.Heartbeats()[base:] {
		if hb.Request.GetAppliedGeneration() == 3 {
			first = hb
			break
		}
	}
	if first.Request.GetLoad() != nil {
		t.Error("generation 3 was first acknowledged by the Flush's heartbeat: the acknowledgement queued behind the Flush's window wait")
	}
	if err := <-flushed; err != nil {
		t.Fatal(err)
	}
	if got := reportedLoad(srv.Heartbeats()[base:]); got != 1 {
		t.Errorf("load reported after the Flush = %v, want 1 (nothing lost or doubled)", got)
	}
}

// TestDrainDoesNotWaitOutTheWindow: Drain starts a handoff, so it sends
// DRAINING at once instead of sitting out the 100ms window floor; a window
// too short to report is kept for the next heartbeat.
func TestDrainDoesNotWaitOutTheWindow(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithHeartbeatInterval(time.Hour))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	if err := sl.Registered(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	base := len(srv.Heartbeats())
	prev := srv.Heartbeats()[base-1].ReceivedAt
	sl.RecordLoadKey(keyIn(0, half), 1)
	if err := sl.Drain(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	hbs := srv.Heartbeats()[base:]
	if len(hbs) != 1 || hbs[0].Request.GetState().String() != "TASK_STATE_DRAINING" {
		t.Fatalf("Drain sent %d heartbeats, want one DRAINING", len(hbs))
	}
	// Unless the machine stalled past the floor on its own, the DRAINING
	// heartbeat went out before the window was reportable.
	if hbs[0].Request.GetLoad() != nil && hbs[0].ReceivedAt.Sub(prev) < 150*time.Millisecond {
		t.Errorf("Drain's heartbeat carried a report %v after the previous one: it waited out the window", hbs[0].ReceivedAt.Sub(prev))
	}
	if err := sl.Flush(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if got := reportedLoad(srv.Heartbeats()[base:]); got != 1 {
		t.Errorf("load reported by Drain and the next Flush = %v, want 1", got)
	}
}

func TestLeasedWaitOwns(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithLeases(time.Hour))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	lo, hi := keyIn(0, half), keyIn(half, keyspace.Size)
	publish(t, srv, sl, leasedFor(2, sl.Incarnation(), keyspace.StatePending))
	waitLeased(t, "a lease", func() bool { return !sl.LeaseExpiry().IsZero() })

	if _, err := sl.WaitOwnsKey(testCtx(t), hi); !errors.Is(err, rangelet.ErrNotOwner) {
		t.Errorf("WaitOwns on a key of another task = %v, want ErrNotOwner", err)
	}
	ctx, cancel := context.WithTimeout(testCtx(t), 20*time.Millisecond)
	defer cancel()
	if _, err := sl.WaitOwnsKey(ctx, lo); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("WaitOwns on a pending range must wait, got %v", err)
	}
	done := make(chan error, 1)
	go func() {
		h, err := sl.WaitOwnsKey(testCtx(t), lo)
		if err == nil && !h.Continuous() {
			err = errors.New("returned handle is not continuous")
		}
		done <- err
	}()
	srv.Publish(leasedFor(3, sl.Incarnation(), keyspace.StateActive))
	if err := <-done; err != nil {
		t.Errorf("WaitOwns across the promotion: %v", err)
	}
}

func TestLeasedCloseDropsLeaseBeforeDeregistering(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithLeases(time.Hour))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	lo := keyIn(0, half)
	publish(t, srv, sl, leasedFor(2, sl.Incarnation(), keyspace.StateActive))
	waitLeased(t, "ownership", func() bool { return sl.OwnsKey(lo) })
	srv.HangDeregistrations(true)
	defer srv.ReleaseHangs()
	closed := make(chan struct{})
	go func() {
		_ = sl.Close(context.Background())
		close(closed)
	}()
	if err := srv.WaitDeregistrations(testCtx(t), 1); err != nil {
		t.Fatal(err)
	}
	if sl.OwnsKey(lo) || !sl.LeaseExpiry().IsZero() {
		t.Error("the lease must be dropped before Deregister is sent")
	}
	srv.ReleaseHangs()
	<-closed
}

func TestLeasedJobRefusesUnawareHeartbeat(t *testing.T) {
	// rangertest refuses heartbeats without lease_aware under WithLeases;
	// the SDK always sends it, so a plain registration succeeds.
	srv := rangertest.New(t, rangertest.WithLeases(time.Hour))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	if err := sl.Registered(testCtx(t)); err != nil {
		t.Fatal(err)
	}
}

// TestLeasedWaitOwnsAcrossIncarnations (design fix 20): a restarted
// process whose task id is ACTIVE under its predecessor's incarnation waits
// (it will be PENDING, then ACTIVE, under its own) instead of failing with
// ErrNotOwner; a superseded zombie stops waiting at its next heartbeat.
func TestLeasedWaitOwnsAcrossIncarnations(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithLeases(time.Hour))
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	sl := start(t, srv, nil)
	lo := keyIn(0, half)
	publish(t, srv, sl, leasedFor(2, "predecessor", keyspace.StateActive))
	waitLeased(t, "a lease", func() bool { return !sl.LeaseExpiry().IsZero() })

	done := make(chan error, 1)
	go func() {
		_, err := sl.WaitOwnsKey(testCtx(t), lo)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("a restarted process must wait for its own replica, got %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	srv.Publish(leasedFor(3, sl.Incarnation(), keyspace.StateActive))
	if err := <-done; err != nil {
		t.Fatalf("WaitOwns after the promotion: %v", err)
	}

	// Now the roles reverse: a newer process owns the id and this one is a
	// zombie. It waits only until a heartbeat says it was superseded.
	publish(t, srv, sl, leasedFor(4, "successor", keyspace.StatePending))
	go func() {
		_, err := sl.WaitOwnsKey(context.Background(), lo)
		done <- err
	}()
	srv.SupersedeHeartbeats(true)
	if err := sl.Flush(testCtx(t)); !errors.Is(err, rangelet.ErrSuperseded) {
		t.Fatalf("Flush = %v, want ErrSuperseded", err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, rangerclient.ErrClosed) && !errors.Is(err, rangelet.ErrNotOwner) {
			t.Errorf("zombie WaitOwns = %v, want ErrClosed or ErrNotOwner", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a superseded zombie kept waiting")
	}
}
