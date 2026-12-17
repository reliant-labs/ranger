package rangerclient_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/testkit"

	assignmentsv1 "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

// scripted is a WatchAssignment server whose every stream runs script: the
// way to send what no well-behaved server (the real one, rangertest) sends.
type scripted struct {
	assignmentsv1connect.UnimplementedAssignmentsServiceHandler
	script func(ctx context.Context, req *assignmentsv1.WatchAssignmentRequest, out assignmentsv1connect.AssignmentsServiceWatchAssignmentServerStream) error

	mu    sync.Mutex
	dials []*assignmentsv1.WatchAssignmentRequest
}

func (s *scripted) WatchAssignment(ctx context.Context, req *assignmentsv1.WatchAssignmentRequest, out assignmentsv1connect.AssignmentsServiceWatchAssignmentServerStream) error {
	s.mu.Lock()
	s.dials = append(s.dials, req)
	s.mu.Unlock()
	if err := out.SendHeaders(); err != nil {
		return err
	}
	return s.script(ctx, req, out)
}

func (s *scripted) requests() []*assignmentsv1.WatchAssignmentRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*assignmentsv1.WatchAssignmentRequest(nil), s.dials...)
}

// startScripted serves script and returns a Config for job test/job there.
func startScripted(t *testing.T, script func(context.Context, *assignmentsv1.WatchAssignmentRequest, assignmentsv1connect.AssignmentsServiceWatchAssignmentServerStream) error) (*scripted, rangerclient.Config) {
	t.Helper()
	s := &scripted{script: script}
	srv := connect.NewServer()
	assignmentsv1connect.RegisterAssignmentsServiceHandler(srv, s)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	hs := httptest.NewServer(mux)
	t.Cleanup(func() { hs.CloseClientConnections(); hs.Close() })
	return s, rangerclient.Config{
		Target: hs.URL, Job: rangerclient.Job{Namespace: "test", Name: "job"}, Logger: testkit.DiscardLogger(),
		Backoff: rangerclient.Backoff{Initial: 5 * time.Millisecond, Max: 20 * time.Millisecond},
	}
}

// sendFull sends a whole, with its digest when the caller accepts deltas.
func sendFull(out assignmentsv1connect.AssignmentsServiceWatchAssignmentServerStream, a *keyspace.Assignment, accept bool) error {
	p, err := a.ToProto()
	if err != nil {
		return err
	}
	resp := &assignmentsv1.WatchAssignmentResponse{Event: &assignmentsv1.WatchAssignmentResponse_Assignment{Assignment: p}}
	if accept {
		d := a.Digest()
		resp.AssignmentDigest = d[:]
	}
	return out.Send(resp)
}

// sendDelta sends a valid delta from generation(from) to generation(to).
func sendDelta(out assignmentsv1connect.AssignmentsServiceWatchAssignmentServerStream, from, to uint64, more bool) error {
	base, target := generation(from), generation(to)
	d, err := keyspace.NewDelta(base, target, base.Digest(), target.Digest())
	if err != nil {
		return err
	}
	return out.Send(&assignmentsv1.WatchAssignmentResponse{Event: &assignmentsv1.WatchAssignmentResponse_Delta{Delta: d}, MoreFollows: more})
}

// TestWatcherBrokenOffPathIsRejected (re-review N1): a server that announces
// more deltas of a path and then sends something else breaks the path off.
// The watcher discards it and redials for a full assignment, from which it
// keeps up, and a server that keeps doing so has deltas turned off for good
// rather than being redialed from the same base forever.
func TestWatcherBrokenOffPathIsRejected(t *testing.T) {
	var mu sync.Mutex
	latest := uint64(1)
	s, cfg := startScripted(t, func(ctx context.Context, req *assignmentsv1.WatchAssignmentRequest, out assignmentsv1connect.AssignmentsServiceWatchAssignmentServerStream) error {
		mu.Lock()
		gen := latest
		mu.Unlock()
		accept := req.GetAcceptDeltas()
		if err := sendFull(out, generation(gen), accept); err != nil {
			return err
		}
		if accept {
			// The next generation as a valid delta that announces more,
			// then a keepalive in place of the rest.
			mu.Lock()
			latest++
			mu.Unlock()
			if err := sendDelta(out, gen, gen+1, true); err != nil {
				return err
			}
			ka := &assignmentsv1.Keepalive{LatestGeneration: gen, Interval: durationpb.New(time.Hour)}
			if err := out.Send(&assignmentsv1.WatchAssignmentResponse{Event: &assignmentsv1.WatchAssignmentResponse_Keepalive{Keepalive: ka}}); err != nil {
				return err
			}
		}
		<-ctx.Done()
		return nil
	})
	w, rec := watch(t, nil, cfg)
	ctx := testCtx(t)
	if err := w.WaitGeneration(ctx, 4); err != nil {
		t.Fatalf("watcher at generation %d after %d dials: %v", w.Generation(), len(s.requests()), err)
	}
	sameAs(t, w, generation(4))
	if w.AcceptsDeltas() {
		t.Error("still asking for deltas after three broken-off paths")
	}
	reqs := s.requests()
	if len(reqs) != 4 || reqs[3].GetAcceptDeltas() {
		t.Errorf("%d dials (the last asking for deltas: %v), want 4: three that each got a broken path, then one for full assignments only", len(reqs), reqs[len(reqs)-1].GetAcceptDeltas())
	}
	for i, req := range reqs[1:] {
		if len(req.GetKnownDigest()) != 0 {
			t.Errorf("dial %d still asks for deltas from the base of the path it discarded", i+2)
		}
	}
	rec.all(t, generation(1), generation(2), generation(3), generation(4))
}

// TestWatcherPathTooLongIsRejected (re-review nit 1): a watcher buffers at
// most keyspace.MaxDeltaPath deltas of a path, far more than the server's
// chain holds; a longer one is discarded for a full assignment.
func TestWatcherPathTooLongIsRejected(t *testing.T) {
	const long = keyspace.MaxDeltaPath + 1
	var once sync.Once
	s, cfg := startScripted(t, func(ctx context.Context, req *assignmentsv1.WatchAssignmentRequest, out assignmentsv1connect.AssignmentsServiceWatchAssignmentServerStream) error {
		first := false
		once.Do(func() { first = true })
		if !first {
			// After the path: generation 1+long, whole.
			if err := sendFull(out, generation(1+long), req.GetAcceptDeltas()); err != nil {
				return err
			}
			<-ctx.Done()
			return nil
		}
		if err := sendFull(out, generation(1), true); err != nil {
			return err
		}
		// A valid path of long deltas, every one but the last announcing
		// more.
		for g := uint64(1); g <= long; g++ {
			if err := sendDelta(out, g, g+1, g < long); err != nil {
				return err
			}
		}
		<-ctx.Done()
		return nil
	})
	w, _ := watch(t, nil, cfg)
	if err := w.WaitGeneration(testCtx(t), 1+long); err != nil {
		t.Fatal(err)
	}
	if n := len(s.requests()); n != 2 {
		t.Errorf("%d dials, want 2: the path of %d deltas must be discarded for a full assignment", n, long)
	}
}

// TestWatcherIgnoredFullEndsStreak (re-review nit 2): a full assignment the
// watcher ignores — here, of the job it left when the job was recreated —
// still verifies, so it ends the streak of rejected deltas; three rounds of
// one rejected delta each must not turn deltas off.
func TestWatcherIgnoredFullEndsStreak(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(generation(1))
	w, _ := watch(t, srv, srv.Config())
	waitGen(t, w, 1)
	recreated := func(gen uint64) *keyspace.Assignment {
		a := generation(gen)
		a.JobID = "job-2"
		return a
	}
	publish(t, srv, recreated(1))
	if err := w.Wait(testCtx(t), func(a *keyspace.Assignment) bool { return a.JobID == "job-2" }); err != nil {
		t.Fatal(err)
	}
	// Every redial is now answered with the old job's assignment, which the
	// watcher ignores (it left that job).
	srv.SetLatest(generation(7))
	for round := range 3 {
		// Only the live stream may take the base-less delta.
		if err := srv.WaitStreams(testCtx(t), 1); err != nil {
			t.Fatal(err)
		}
		dials := len(srv.WatchRequests())
		fulls, _ := srv.AssignmentsSent()
		srv.SendBaselessDeltas(1)
		srv.Push(recreated(uint64(2 + round)))
		if err := srv.WaitFor(testCtx(t), func() bool {
			f, _ := srv.AssignmentsSent()
			return len(srv.WatchRequests()) > dials && f > fulls
		}); err != nil {
			t.Fatalf("round %d: no redial answered by a full assignment: %v", round, err)
		}
	}
	if w.Current().JobID != "job-2" {
		t.Fatalf("watcher re-adopted the job it left")
	}
	if !w.AcceptsDeltas() {
		t.Error("deltas turned off although every rejected delta was followed by a full assignment that verified")
	}
}
