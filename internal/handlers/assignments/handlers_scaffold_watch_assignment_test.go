// WatchAssignment tests, over a real distributor fed by a fake store.
package assignments_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/testkit"

	pb "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/distributor"
	assignments "github.com/reliant-labs/ranger/internal/handlers/assignments"
	"github.com/reliant-labs/ranger/internal/store"
)

const wait = 5 * time.Second

// feed is a store of assignment generations: set moves the latest one and
// notify tells the running distributor, as Postgres NOTIFY would.
type feed struct {
	*distributor.MockStore
	mu      sync.Mutex
	gen     uint64
	deleted bool
	listen  chan func(string, uint64)
}

func newFeed(gen uint64) *feed {
	f := &feed{MockStore: &distributor.MockStore{}, gen: gen, listen: make(chan func(string, uint64), 1)}
	f.LatestAssignmentFunc = func(_ context.Context, job string) (*sharedv1.Assignment, store.AssignmentMeta, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.gen == 0 {
			return nil, store.AssignmentMeta{}, store.ErrNotFound
		}
		return &sharedv1.Assignment{JobId: job, Generation: f.gen}, store.AssignmentMeta{JobID: job, Generation: f.gen}, nil
	}
	f.LatestGenerationsFunc = func(_ context.Context, ids []string) (map[string]uint64, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		out := map[string]uint64{}
		for _, id := range ids {
			if !f.deleted {
				out[id] = f.gen
			}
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

// publish makes gen the latest generation and notifies the distributor.
func (f *feed) publish(t *testing.T, notify func(string, uint64), gen uint64) {
	t.Helper()
	f.mu.Lock()
	f.gen = gen
	f.mu.Unlock()
	notify(testJobID, gen)
}

// remove deletes the job and tells the distributor to resync.
func (f *feed) remove(notify func(string, uint64)) {
	f.mu.Lock()
	f.deleted = true
	f.mu.Unlock()
	notify("", 0)
}

// startDistributor runs a real distributor over f until the test ends.
func startDistributor(t *testing.T, f *feed, cfg ...*config.RangerConfig) (distributor.Service, func(string, uint64)) {
	t.Helper()
	var rc *config.RangerConfig
	if len(cfg) > 0 {
		rc = cfg[0]
	}
	d, err := distributor.New(distributor.Deps{Store: f, Config: rc, Logger: testkit.DiscardLogger()})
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

func watchClient(t *testing.T, d distributor.Service, opts ...assignments.TestOption) assignmentsv1connect.AssignmentsServiceClient {
	t.Helper()
	opts = append([]assignments.TestOption{assignments.WithAssignmentsDeps(assignments.Deps{Store: jobStore(), Distributor: d})}, opts...)
	_, c := assignments.NewTestAssignmentsServer(t, opts...)
	return c
}

// receiveEvent returns the next message on the stream, failing on any error.
func receiveEvent(t *testing.T, s assignmentsv1connect.AssignmentsServiceWatchAssignmentClientStream) *pb.WatchAssignmentResponse {
	t.Helper()
	type result struct {
		r   *pb.WatchAssignmentResponse
		err error
	}
	got := make(chan result, 1)
	go func() {
		r, err := s.Receive()
		got <- result{r, err}
	}()
	res := testkit.Receive(t, "stream message", got, testkit.Within(wait))
	if res.err != nil {
		t.Fatalf("Receive: %v", res.err)
	}
	return res.r
}

// receive returns the generation of the next assignment on the stream,
// failing on any error or on a keepalive.
func receive(t *testing.T, s assignmentsv1connect.AssignmentsServiceWatchAssignmentClientStream) uint64 {
	t.Helper()
	r := receiveEvent(t, s)
	if r.GetAssignment() == nil {
		t.Fatalf("got %v, want an assignment", r)
	}
	return r.GetAssignment().GetGeneration()
}

func TestWatchAssignment_Auth(t *testing.T) {
	t.Parallel()
	for _, p := range principals {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			d, _ := startDistributor(t, newFeed(2))
			ctx, cancel := context.WithTimeout(t.Context(), wait)
			defer cancel()
			stream, err := watchClient(t, d, p.opts...).WatchAssignment(ctx, &pb.WatchAssignmentRequest{Job: ref()})
			if err == nil {
				defer stream.Close()
				_, err = stream.Receive()
			}
			assertCode(t, err, p.wantRead)
			if p.wantRead != 0 && d.Watchers() != 0 {
				t.Errorf("a refused caller subscribed: %d watchers", d.Watchers())
			}
		})
	}
}

func TestWatchAssignment_InitialSend(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		known   uint64
		knownID string
		want    uint64 // first generation received
		quiet   bool   // nothing is sent for the cached assignment; want comes from the next publish
	}{
		{"nothing known", 0, "", 5, false},
		{"older known", 4, "", 5, false},
		{"equal known: nothing until the next publish", 5, "", 6, true},
		{"newer known: nothing until a newer publish", 9, "", 10, true},
		{"same job id, equal known: nothing", 5, testJobID, 6, true},
		{"same job id, older known", 4, testJobID, 5, false},
		{"recreated job, lower generation than known", 9, "job-old", 5, false},
		{"recreated job, equal generation", 5, "job-old", 5, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFeed(5)
			d, notify := startDistributor(t, f)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stream, err := watchClient(t, d).WatchAssignment(ctx, &pb.WatchAssignmentRequest{Job: ref(), KnownGeneration: tc.known, KnownJobId: tc.knownID})
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			if tc.quiet {
				// Prove nothing was sent for the cached generation: the
				// distributor holds a watcher, then the next publish is the
				// first message.
				testkit.Eventually(t, "the watch to subscribe", func() bool { return d.Watchers() == 1 }, testkit.Within(wait))
				f.publish(t, notify, tc.want)
			}
			if got := receive(t, stream); got != tc.want {
				t.Errorf("first generation = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestWatchAssignment_StreamsEveryNewerGeneration(t *testing.T) {
	t.Parallel()
	f := newFeed(1)
	d, notify := startDistributor(t, f)
	stream, err := watchClient(t, d).WatchAssignment(t.Context(), &pb.WatchAssignmentRequest{Job: ref()})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if got := receive(t, stream); got != 1 {
		t.Fatalf("first generation = %d, want 1", got)
	}
	last := uint64(1)
	for _, gen := range []uint64{2, 3} {
		f.publish(t, notify, gen)
		// A watcher may skip generations it was too slow to read, but never
		// goes backwards and always reaches the newest one.
		for last < gen {
			got := receive(t, stream)
			if got <= last || got > gen {
				t.Fatalf("received generation %d after %d, want in (%d, %d]", got, last, last, gen)
			}
			last = got
		}
	}
}

func TestWatchAssignment_NoAssignmentYet(t *testing.T) {
	t.Parallel()
	f := newFeed(0)
	d, notify := startDistributor(t, f)
	stream, err := watchClient(t, d).WatchAssignment(t.Context(), &pb.WatchAssignmentRequest{Job: ref()})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	testkit.Eventually(t, "the watch to subscribe", func() bool { return d.Watchers() == 1 }, testkit.Within(wait))
	f.publish(t, notify, 1)
	if got := receive(t, stream); got != 1 {
		t.Errorf("first generation = %d, want 1", got)
	}
}

func TestWatchAssignment_ClientCancelEndsTheWatch(t *testing.T) {
	t.Parallel()
	d, _ := startDistributor(t, newFeed(1))
	ctx, cancel := context.WithCancel(t.Context())
	stream, err := watchClient(t, d).WatchAssignment(ctx, &pb.WatchAssignmentRequest{Job: ref()})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	receive(t, stream)
	if d.Watchers() != 1 {
		t.Fatalf("watchers = %d, want 1", d.Watchers())
	}
	cancel()
	testkit.Eventually(t, "the subscription to close", func() bool { return d.Watchers() == 0 }, testkit.Within(wait))
}

func TestWatchAssignment_ErrorsBeforeStreaming(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		job  *sharedv1.JobRef
		dist func() distributor.Service
		want connect.Code
	}{
		{"empty name", &sharedv1.JobRef{}, nil, connect.CodeInvalidArgument},
		{"unknown job", &sharedv1.JobRef{Name: "nope"}, nil, connect.CodeNotFound},
		{"subscribe fails", ref(), func() distributor.Service {
			return &distributor.MockService{SubscribeFunc: func(context.Context, string, string) (*distributor.Subscription, error) {
				return nil, errors.New("boom")
			}}
		}, connect.CodeInternal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var d distributor.Service = &distributor.MockService{}
			if tc.dist != nil {
				d = tc.dist()
			}
			stream, err := watchClient(t, d).WatchAssignment(t.Context(), &pb.WatchAssignmentRequest{Job: tc.job})
			if err == nil {
				defer stream.Close()
				_, err = stream.Receive()
			}
			if errors.Is(err, io.EOF) {
				err = nil
			}
			assertCode(t, err, tc.want)
		})
	}
}

// The distributor is the authority: when the history goes BACKWARDS (a
// database restore) a connected watcher is sent the lower generation, and
// when the job id changes it is sent that too.
func TestWatchAssignment_SendsWhateverTheDistributorHoldsNow(t *testing.T) {
	t.Parallel()
	f := newFeed(7)
	d, notify := startDistributor(t, f)
	stream, err := watchClient(t, d).WatchAssignment(t.Context(), &pb.WatchAssignmentRequest{Job: ref()})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if got := receive(t, stream); got != 7 {
		t.Fatalf("first generation = %d, want 7", got)
	}
	f.publish(t, notify, 3) // restored from an older backup
	if got := receive(t, stream); got != 3 {
		t.Fatalf("after the restore received %d, want 3", got)
	}
	f.publish(t, notify, 4)
	if got := receive(t, stream); got != 4 {
		t.Fatalf("after the restore received %d, want 4", got)
	}
}

func TestWatchAssignment_DeletedJobEndsWithNotFound(t *testing.T) {
	t.Parallel()
	f := newFeed(3)
	d, notify := startDistributor(t, f)
	stream, err := watchClient(t, d).WatchAssignment(t.Context(), &pb.WatchAssignmentRequest{Job: ref()})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	receive(t, stream)

	f.remove(notify)
	errc := make(chan error, 1)
	go func() {
		_, err := stream.Receive()
		errc <- err
	}()
	err = testkit.Receive(t, "the stream to end", errc, testkit.Within(wait))
	assertCode(t, err, connect.CodeNotFound)
	if err == nil || !strings.Contains(err.Error(), "job was deleted") {
		t.Errorf("error = %v, want it to say the job was deleted", err)
	}
	testkit.Eventually(t, "the subscription to close", func() bool { return d.Watchers() == 0 }, testkit.Within(wait))
}

func TestWatchAssignment_KeepaliveWhenQuiet(t *testing.T) {
	t.Parallel()
	const interval = 30 * time.Millisecond
	cfg := &config.Config{Ranger: &config.RangerConfig{WatchKeepaliveInterval: durationpb.New(interval)}}
	f := newFeed(4)
	d, notify := startDistributor(t, f)
	stream, err := watchClient(t, d, assignments.WithConfig(cfg)).WatchAssignment(t.Context(), &pb.WatchAssignmentRequest{Job: ref()})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if got := receive(t, stream); got != 4 {
		t.Fatalf("first generation = %d, want 4", got)
	}
	for range 3 {
		r := receiveEvent(t, stream)
		ka := r.GetKeepalive()
		if ka == nil {
			t.Fatalf("got %v on a quiet stream, want a keepalive", r)
		}
		if ka.GetLatestGeneration() != 4 || ka.GetInterval().AsDuration() != interval {
			t.Errorf("keepalive = %v, want latest 4 and interval %v", ka, interval)
		}
	}
	// A publish is still delivered between keepalives, and the keepalive
	// then reports the new latest generation.
	f.publish(t, notify, 5)
	for {
		r := receiveEvent(t, stream)
		if a := r.GetAssignment(); a != nil {
			if a.GetGeneration() != 5 {
				t.Fatalf("received generation %d, want 5", a.GetGeneration())
			}
			break
		}
	}
	if ka := receiveEvent(t, stream).GetKeepalive(); ka.GetLatestGeneration() != 5 {
		t.Errorf("keepalive after the publish = %v, want latest 5", ka)
	}
}

func TestWatchAssignment_PerPrincipalCap(t *testing.T) {
	t.Parallel()
	f := newFeed(1)
	d, _ := startDistributor(t, f, &config.RangerConfig{MaxWatchesPerPrincipal: 2})
	c := watchClient(t, d, assignments.WithPrincipal(dataplanePrincipal(testJobID)))

	open := func() (*assignmentsv1connect.AssignmentsServiceWatchAssignmentClientStream, error) {
		stream, err := c.WatchAssignment(t.Context(), &pb.WatchAssignmentRequest{Job: ref()})
		if err != nil {
			return nil, err
		}
		if _, err := stream.Receive(); err != nil {
			stream.Close()
			return nil, err
		}
		return &stream, nil
	}
	first, err := open()
	if err != nil {
		t.Fatal(err)
	}
	second, err := open()
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	_, err = open()
	assertCode(t, err, connect.CodeResourceExhausted)

	first.Close()
	testkit.Eventually(t, "the closed watch to release its slot", func() bool { return d.Watchers() == 1 }, testkit.Within(wait))
	third, err := open()
	if err != nil {
		t.Fatalf("after closing a watch: %v", err)
	}
	third.Close()
}

// Subscribe is called with the caller's credential, so the cap is per key.
func TestWatchAssignment_SubscribesWithThePrincipalKey(t *testing.T) {
	t.Parallel()
	got := make(chan string, 1)
	d := &distributor.MockService{SubscribeFunc: func(_ context.Context, _, principal string) (*distributor.Subscription, error) {
		got <- principal
		return nil, errors.New("stop")
	}}
	stream, err := watchClient(t, d, assignments.WithPrincipal(dataplanePrincipal(testJobID))).WatchAssignment(t.Context(), &pb.WatchAssignmentRequest{Job: ref()})
	if err == nil {
		defer stream.Close()
		_, _ = stream.Receive()
	}
	if p := testkit.Receive(t, "Subscribe", got, testkit.Within(wait)); p != "key:abcd1234" {
		t.Errorf("principal = %q, want key:abcd1234", p)
	}
}
