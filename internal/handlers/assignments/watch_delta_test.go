// WatchAssignment with delta-encoded updates (docs/design/delta-watch.md),
// over a real distributor fed by a store of real assignments.
package assignments_test

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/reliant-labs/forge/pkg/testkit"

	pb "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/distributor"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// contentFeed is a store whose latest assignment of testJobID is a real
// one: 8 tasks × 32 ranges, each generation moving a few ranges.
type contentFeed struct {
	*distributor.MockStore
	mu     sync.Mutex
	model  *keyspace.Assignment
	listen chan func(string, uint64)
}

func newContentFeed(t *testing.T) *contentFeed {
	t.Helper()
	a := &keyspace.Assignment{JobID: testJobID, JobName: "web", Generation: 1, Tasks: map[keyspace.TaskID]keyspace.Task{}}
	for i := range 8 {
		id := keyspace.TaskID(fmt.Sprintf("t%d", i))
		a.Tasks[id] = keyspace.Task{ID: id, Address: fmt.Sprintf("10.0.0.%d:80", i)}
	}
	const n = 256
	for i := range n {
		a.Ranges = append(a.Ranges, keyspace.RangeAssignment{Start: uint64(i) * (keyspace.Size / n),
			Replicas: []keyspace.Replica{{Task: keyspace.TaskID(fmt.Sprintf("t%d", i%8)), Since: 1}}})
	}
	f := &contentFeed{MockStore: &distributor.MockStore{}, model: a, listen: make(chan func(string, uint64), 1)}
	f.LatestAssignmentFunc = func(_ context.Context, job string) (*sharedv1.Assignment, store.AssignmentMeta, error) {
		p := f.wire(t)
		return p, store.AssignmentMeta{JobID: job, Generation: p.GetGeneration()}, nil
	}
	f.LatestGenerationsFunc = func(_ context.Context, ids []string) (map[string]uint64, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		out := map[string]uint64{}
		for _, id := range ids {
			out[id] = f.model.Generation
		}
		return out, nil
	}
	f.ListenAssignmentsFunc = func(ctx context.Context, fn func(string, uint64)) error {
		f.listen <- fn
		<-ctx.Done()
		return ctx.Err()
	}
	return f
}

func (f *contentFeed) wire(t *testing.T) *sharedv1.Assignment {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, err := f.model.ToProto()
	if err != nil {
		t.Error(err)
	}
	return p
}

// publish moves a few ranges in a new generation and notifies.
func (f *contentFeed) publish(t *testing.T, notify func(string, uint64)) uint64 {
	f.mu.Lock()
	a := f.model.Clone()
	a.Generation++
	for k := range 4 {
		i := (int(a.Generation)*37 + k*61) % len(a.Ranges)
		a.Ranges[i].Replicas = []keyspace.Replica{{Task: keyspace.TaskID(fmt.Sprintf("t%d", (i+int(a.Generation))%8)), Since: a.Generation}}
	}
	f.model = a
	f.mu.Unlock()
	notify(testJobID, a.Generation)
	return a.Generation
}

// startContent runs a distributor over f.
func startContent(t *testing.T, f *contentFeed, cfg *config.RangerConfig) (distributor.Service, func(string, uint64)) {
	t.Helper()
	d, err := distributor.New(distributor.Deps{Store: f, Config: cfg, Logger: testkit.DiscardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		testkit.Receive(t, "distributor exit", done, testkit.Within(wait))
	})
	return d, testkit.Receive(t, "listener registration", f.listen, testkit.Within(wait))
}

// client is what a watcher holds, following one stream.
type client struct {
	t      *testing.T
	stream assignmentsv1connect.AssignmentsServiceWatchAssignmentClientStream
	cur    *keyspace.Assignment
	digest keyspace.Digest
	fulls  int
	deltas int
}

func dial(t *testing.T, c assignmentsv1connect.AssignmentsServiceClient, req *pb.WatchAssignmentRequest) *client {
	t.Helper()
	req.Job = ref()
	stream, err := c.WatchAssignment(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	return &client{t: t, stream: stream}
}

// next reads one assignment or delta and applies it, failing on anything
// that does not verify.
func (c *client) next(accept bool) {
	c.t.Helper()
	msg := receiveEvent(c.t, c.stream)
	switch {
	case msg.GetAssignment() != nil:
		a, err := keyspace.FromProto(msg.GetAssignment())
		if err != nil {
			c.t.Fatal(err)
		}
		c.cur, c.digest = a, a.Digest()
		c.fulls++
		got := msg.GetAssignmentDigest()
		if !accept && got != nil {
			c.t.Fatalf("a client that does not accept deltas was sent a digest")
		}
		if accept && !bytes.Equal(got, c.digest[:]) {
			c.t.Fatalf("assignment digest %x, want %x", got, c.digest)
		}
	case msg.GetDelta() != nil:
		if !accept {
			c.t.Fatalf("a client that does not accept deltas was sent one")
		}
		a, d, err := keyspace.ApplyDelta(c.cur, c.digest, msg.GetDelta())
		if err != nil {
			c.t.Fatalf("apply delta: %v", err)
		}
		c.cur, c.digest = a, d
		c.deltas++
	default:
		c.t.Fatalf("got %v, want an assignment or a delta", msg)
	}
}

// TestWatchAssignment_DeltasMixedClients: on one job, a client that predates
// deltas keeps getting full assignments with no digest, while one that
// accepts them gets a full assignment with its digest, then deltas; both end
// on the store's assignment exactly.
func TestWatchAssignment_DeltasMixedClients(t *testing.T) {
	t.Parallel()
	f := newContentFeed(t)
	d, notify := startContent(t, f, nil)
	c := watchClient(t, d)
	oldClient := dial(t, c, &pb.WatchAssignmentRequest{})
	newClient := dial(t, c, &pb.WatchAssignmentRequest{AcceptDeltas: true})
	oldClient.next(false)
	newClient.next(true)
	for range 3 {
		gen := f.publish(t, notify)
		oldClient.next(false)
		newClient.next(true)
		if oldClient.cur.Generation != gen || newClient.cur.Generation != gen {
			t.Fatalf("clients at %d and %d, want %d", oldClient.cur.Generation, newClient.cur.Generation, gen)
		}
	}
	want, err := keyspace.FromProto(f.wire(t))
	if err != nil {
		t.Fatal(err)
	}
	if newClient.digest != want.Digest() || oldClient.digest != want.Digest() {
		t.Error("a client does not hold the store's assignment")
	}
	if oldClient.fulls != 4 || newClient.fulls != 1 || newClient.deltas != 3 {
		t.Errorf("old client: %d full; new client: %d full, %d deltas; want 4; 1, 3", oldClient.fulls, newClient.fulls, newClient.deltas)
	}
}

// TestWatchAssignment_DeltaResume: a watcher redialing with the digest it
// holds gets deltas from there; one whose digest the server does not know
// (another assignment under the same generation, after a restore) gets the
// full assignment.
func TestWatchAssignment_DeltaResume(t *testing.T) {
	t.Parallel()
	f := newContentFeed(t)
	d, notify := startContent(t, f, nil)
	c := watchClient(t, d)
	first := dial(t, c, &pb.WatchAssignmentRequest{AcceptDeltas: true})
	first.next(true)
	held, heldDigest := first.cur, first.digest
	// Two generations pass while it is away.
	testkit.Eventually(t, "the watch to subscribe", func() bool { return d.Watchers() == 1 }, testkit.Within(wait))
	f.publish(t, notify)
	first.next(true)
	f.publish(t, notify)
	first.next(true)

	resumed := dial(t, c, &pb.WatchAssignmentRequest{AcceptDeltas: true, KnownJobId: held.JobID, KnownGeneration: held.Generation, KnownDigest: heldDigest[:]})
	resumed.cur, resumed.digest = held, heldDigest
	resumed.next(true)
	resumed.next(true)
	if resumed.deltas != 2 || resumed.fulls != 0 || resumed.digest != first.digest {
		t.Errorf("resumed: %d deltas, %d full, digest match %v; want 2 deltas reaching the latest", resumed.deltas, resumed.fulls, resumed.digest == first.digest)
	}

	wrong := heldDigest
	wrong[0] ^= 1
	stranger := dial(t, c, &pb.WatchAssignmentRequest{AcceptDeltas: true, KnownJobId: held.JobID, KnownGeneration: held.Generation, KnownDigest: wrong[:]})
	stranger.next(true)
	if stranger.fulls != 1 || stranger.digest != first.digest {
		t.Errorf("unknown digest: %d full, want 1 full assignment of the latest", stranger.fulls)
	}
}

// TestWatchAssignment_DeltasDisabled: with ranger.disable_watch_deltas a
// client that accepts deltas is served like one that does not.
func TestWatchAssignment_DeltasDisabled(t *testing.T) {
	t.Parallel()
	f := newContentFeed(t)
	d, notify := startContent(t, f, &config.RangerConfig{DisableWatchDeltas: true})
	cl := dial(t, watchClient(t, d), &pb.WatchAssignmentRequest{AcceptDeltas: true})
	cl.next(false)
	f.publish(t, notify)
	cl.next(false)
	if cl.fulls != 2 {
		t.Errorf("%d full assignments, want 2", cl.fulls)
	}
}
