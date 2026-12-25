package rangertest

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	assignmentsv1 "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// TestStopWhileClientsRedial: a watch the server accepts while it is
// stopping does not hold Stop up. The clients redial without backoff, so
// that some dial lands at every point of Stop.
func TestStopWhileClientsRedial(t *testing.T) {
	s := New(t)
	transport := &http.Transport{DisableKeepAlives: true}
	c := assignmentsv1connect.NewAssignmentsServiceClient(connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: transport}, s.URL())))
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	// Cancelling ends every watch, which also frees a Stop that is stuck.
	defer wg.Wait()
	defer cancel()
	for range 8 {
		wg.Go(func() {
			for ctx.Err() == nil {
				stream, err := c.WatchAssignment(ctx, &assignmentsv1.WatchAssignmentRequest{Job: &sharedv1.JobRef{Namespace: "test", Name: "job"}})
				if err == nil {
					_, _ = stream.Receive() // nothing is published: returns when the stream ends
					_ = stream.Close()
				}
				time.Sleep(100 * time.Microsecond)
			}
		})
	}

	for i := range 100 {
		time.Sleep(2 * time.Millisecond) // let watches open
		stopped := make(chan struct{})
		wg.Go(func() {
			s.Stop()
			close(stopped)
		})
		select {
		case <-stopped:
		case <-time.After(3 * time.Second):
			t.Fatalf("Stop %d is still blocked after 3s", i+1)
		}
		if err := s.Restart(); err != nil {
			t.Fatal(err)
		}
	}
}
