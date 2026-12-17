package rangertest

import (
	"net/http"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	assignmentsv1 "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// TestDeltaThatCannotBeComputedFallsBackToFull (review m6): when no delta
// can be computed from what the watcher holds, the fake sends the full
// assignment with its digest, as the real server does, instead of ending the
// stream.
func TestDeltaThatCannotBeComputedFallsBackToFull(t *testing.T) {
	s := New(t)
	// The watcher's base, remembered under its digest, is one no delta can
	// start from (its first range does not start at 0).
	base := Even(1, 1, "a", "b")
	base.Ranges[0].Start = 5
	baseDigest := base.Digest()
	s.remember(baseDigest, base)
	latest := Even(2, 1, "a", "b")
	s.Publish(latest)

	c := assignmentsv1connect.NewAssignmentsServiceClient(connect.NewClient(connecthttp.NewTransport(http.DefaultClient, s.URL())))
	stream, err := c.WatchAssignment(t.Context(), &assignmentsv1.WatchAssignmentRequest{
		Job: &sharedv1.JobRef{Namespace: "test", Name: "job"}, AcceptDeltas: true,
		KnownJobId: base.JobID, KnownGeneration: 1, KnownDigest: baseDigest[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	got := make(chan *assignmentsv1.WatchAssignmentResponse, 1)
	errs := make(chan error, 1)
	go func() {
		msg, err := stream.Receive()
		if err != nil {
			errs <- err
			return
		}
		got <- msg
	}()
	select {
	case err := <-errs:
		t.Fatalf("stream ended: %v", err)
	case msg := <-got:
		want := latest.Digest()
		if msg.GetAssignment().GetGeneration() != 2 || string(msg.GetAssignmentDigest()) != string(want[:]) {
			t.Fatalf("got %v, want the full assignment of generation 2 with its digest", msg)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("nothing received")
	}
}
