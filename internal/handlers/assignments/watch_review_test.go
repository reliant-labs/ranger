// WatchAssignment delta behaviour the review of PR #39 asked for: what the
// stream believes the caller holds across a restore, the periodic resync,
// and a caller several generations behind.
package assignments_test

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/testkit"

	pb "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/internal/distributor"
	assignments "github.com/reliant-labs/ranger/internal/handlers/assignments"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// snapshot is the feed's current model.
func (f *contentFeed) snapshot() *keyspace.Assignment {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.model.Clone()
}

// restore makes a (a copy) the store's latest, numbered gen, and notifies:
// a history restored from a backup.
func (f *contentFeed) restore(notify func(string, uint64), a *keyspace.Assignment, gen uint64) {
	f.mu.Lock()
	f.model = a.Clone()
	f.model.Generation = gen
	f.mu.Unlock()
	notify(testJobID, gen)
}

// expectFull reads the next message and requires a full assignment of gen,
// which the caller ignores when it is not newer than what it holds (the SDK
// rule).
func (c *client) expectFull(gen uint64) {
	c.t.Helper()
	msg := receiveEvent(c.t, c.stream)
	if msg.GetAssignment().GetGeneration() != gen {
		c.t.Fatalf("got %v, want a full assignment of generation %d", msg, gen)
	}
	if gen > c.cur.Generation {
		a, err := keyspace.FromProto(msg.GetAssignment())
		if err != nil {
			c.t.Fatal(err)
		}
		c.cur, c.digest = a, a.Digest()
		c.fulls++
	}
}

// expectDelta reads the next message and requires a delta to gen, applied.
func (c *client) expectDelta(gen uint64) {
	c.t.Helper()
	msg := receiveEvent(c.t, c.stream)
	if msg.GetDelta().GetGeneration() != gen {
		c.t.Fatalf("got %v, want a delta to generation %d", msg, gen)
	}
	a, d, err := keyspace.ApplyDelta(c.cur, c.digest, msg.GetDelta())
	if err != nil {
		c.t.Fatalf("apply delta: %v", err)
	}
	c.cur, c.digest = a, d
	c.deltas++
}

// TestWatchAssignment_RestoreKeepsWhatCallerHolds (review test gap c): a
// caller ignores a lower generation of the job it holds, so the stream must
// not believe it took one. After a restore to generation 2 and a publish of
// 4 on top of it, a caller still holding 3 gets 4 whole, not a delta from 2.
func TestWatchAssignment_RestoreKeepsWhatCallerHolds(t *testing.T) {
	t.Parallel()
	f := newContentFeed(t)
	d, notify := startContent(t, f, nil)
	c := dial(t, watchClient(t, d), &pb.WatchAssignmentRequest{AcceptDeltas: true})
	c.next(true)
	f.publish(t, notify)
	c.expectDelta(2)
	two := f.snapshot()
	f.publish(t, notify)
	c.expectDelta(3)

	f.restore(notify, two, 2)
	c.expectFull(2) // ignored: the caller holds 3
	// The leader publishes above anything a task applied.
	f.mu.Lock()
	f.model.Generation = 3
	f.mu.Unlock()
	f.publish(t, notify)
	c.expectFull(4)
}

// TestWatchAssignment_NothingSentForWhatCallerHolds (review n1): when the
// history comes back to the assignment the caller holds, nothing is sent;
// the next generation is a delta from it.
func TestWatchAssignment_NothingSentForWhatCallerHolds(t *testing.T) {
	t.Parallel()
	f := newContentFeed(t)
	d, notify := startContent(t, f, nil)
	c := dial(t, watchClient(t, d), &pb.WatchAssignmentRequest{AcceptDeltas: true})
	c.next(true)
	f.publish(t, notify)
	c.expectDelta(2)
	two := f.snapshot()
	f.publish(t, notify)
	c.expectDelta(3)
	three := f.snapshot()

	f.restore(notify, two, 2)
	c.expectFull(2) // ignored
	f.restore(notify, three, 3)
	// Installed on its own, not coalesced with the next publish.
	testkit.Eventually(t, "the distributor to install generation 3 again", func() bool {
		a, err := d.Latest(t.Context(), testJobID)
		return err == nil && a.GetGeneration() == 3
	}, testkit.Within(wait))
	f.publish(t, notify)
	c.expectDelta(4)
	if c.fulls != 1 {
		t.Errorf("%d full assignments applied, want only the first", c.fulls)
	}
}

// TestWatchAssignment_ResyncCountResetsAfterFull (review test gap e): after
// the periodic full assignment, deltas resume.
func TestWatchAssignment_ResyncCountResetsAfterFull(t *testing.T) {
	testkit.Slow(t, "publishes 67 generations through the distributor")
	t.Parallel()
	f := newContentFeed(t)
	d, notify := startContent(t, f, nil)
	c := dial(t, watchClient(t, d), &pb.WatchAssignmentRequest{AcceptDeltas: true})
	c.next(true)
	for range distributor.ResyncAfter {
		c.expectDelta(f.publish(t, notify))
	}
	c.expectFull(f.publish(t, notify))
	c.expectDelta(f.publish(t, notify))
	c.expectDelta(f.publish(t, notify))
}

// TestWatchAssignment_ResyncAcrossStreams (review m3): the periodic full
// assignment counts the caller's deltas across streams, from
// deltas_since_full.
func TestWatchAssignment_ResyncAcrossStreams(t *testing.T) {
	t.Parallel()
	f := newContentFeed(t)
	d, notify := startContent(t, f, nil)
	first := dial(t, watchClient(t, d), &pb.WatchAssignmentRequest{AcceptDeltas: true})
	first.next(true)
	const before = 40
	c := dial(t, watchClient(t, d), &pb.WatchAssignmentRequest{
		AcceptDeltas: true, KnownJobId: first.cur.JobID, KnownGeneration: first.cur.Generation,
		KnownDigest: first.digest[:], DeltasSinceFull: before,
	})
	c.cur, c.digest = first.cur, first.digest
	for range distributor.ResyncAfter - before {
		c.expectDelta(f.publish(t, notify))
	}
	c.expectFull(f.publish(t, notify))
}

// gate holds new requests while closed, so a test can keep a watcher from
// redialing until the server has moved on.
type gate struct {
	base  http.RoundTripper
	mu    sync.Mutex
	open  chan struct{}
	dials atomic.Int32
}

func newGate() *gate {
	g := &gate{base: http.DefaultTransport, open: make(chan struct{})}
	close(g.open)
	return g
}

func (g *gate) RoundTrip(r *http.Request) (*http.Response, error) {
	g.mu.Lock()
	open := g.open
	g.mu.Unlock()
	select {
	case <-open:
	case <-r.Context().Done():
		return nil, r.Context().Err()
	}
	g.dials.Add(1)
	return g.base.RoundTrip(r)
}

func (g *gate) shut() {
	g.mu.Lock()
	g.open = make(chan struct{})
	g.mu.Unlock()
}

func (g *gate) release() {
	g.mu.Lock()
	close(g.open)
	g.mu.Unlock()
}

// TestWatchAssignment_SDKBehindInstallsOnce (review m4): a Go watcher several
// generations behind is sent the path of deltas to the newest and installs
// once: its hooks see one change, as with a full assignment.
func TestWatchAssignment_SDKBehindInstallsOnce(t *testing.T) {
	t.Parallel()
	f := newContentFeed(t)
	d, notify := startContent(t, f, nil)
	srv, _ := assignments.NewTestAssignmentsServer(t, assignments.WithAssignmentsDeps(assignments.Deps{Store: jobStore(), Distributor: d}))
	g := newGate()
	w, err := rangerclient.NewWatcher(rangerclient.Config{
		Target: srv.URL, Job: rangerclient.Job{Name: "web"}, HTTPClient: &http.Client{Transport: g},
		Logger: testkit.DiscardLogger(), Backoff: rangerclient.Backoff{Initial: 5 * time.Millisecond, Max: 20 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	type change struct{ old, new uint64 }
	var mu sync.Mutex
	var changes []change
	w.OnApply(func(old, cur *keyspace.Assignment) {
		mu.Lock()
		defer mu.Unlock()
		if old != nil {
			changes = append(changes, change{old.Generation, cur.Generation})
		}
	})
	if err := w.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Close)
	ctx, cancel := context.WithTimeout(t.Context(), wait)
	defer cancel()
	if err := w.WaitGeneration(ctx, 1); err != nil {
		t.Fatal(err)
	}

	// The watcher loses its stream and cannot redial while three
	// generations are published, each installed by the distributor.
	g.shut()
	srv.CloseClientConnections()
	testkit.Eventually(t, "the stream to end", func() bool { return d.Watchers() == 0 }, testkit.Within(wait))
	for range 3 {
		gen := f.publish(t, notify)
		testkit.Eventually(t, "the distributor to install the generation", func() bool {
			a, err := d.Latest(ctx, testJobID)
			return err == nil && a.GetGeneration() == gen
		}, testkit.Within(wait))
	}
	g.release()
	if err := w.WaitGeneration(ctx, 4); err != nil {
		t.Fatal(err)
	}
	if got := w.Current().Digest(); got != f.snapshot().Digest() {
		t.Fatal("the watcher does not hold the store's assignment")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(changes) != 1 || changes[0] != (change{1, 4}) {
		t.Errorf("hooks saw %v, want one change 1 -> 4", changes)
	}
	// By the path of deltas, not by refusing it and fetching the whole
	// assignment on another dial.
	if n := g.dials.Load(); n != 2 {
		t.Errorf("%d dials, want 2 (the first and the one after the stream was lost)", n)
	}
}
