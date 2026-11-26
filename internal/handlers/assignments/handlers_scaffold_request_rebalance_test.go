// RequestRebalance tests.
package assignments_test

import (
	"context"
	"errors"
	"testing"

	connect "connectrpc.com/connect/v2"

	pb "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/internal/distributor"
	"github.com/reliant-labs/ranger/internal/store"
)

func TestRequestRebalance_Auth(t *testing.T) {
	t.Parallel()
	for _, p := range principals {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			var job string
			var ev store.JobEvent
			st.NotifyJobFunc = func(_ context.Context, j string, e store.JobEvent) error { job, ev = j, e; return nil }
			_, err := newClient(t, st, &distributor.MockService{}, p.opts...).RequestRebalance(t.Context(), &pb.RequestRebalanceRequest{Job: ref()})
			assertCode(t, err, p.wantAdmin)
			if p.wantAdmin == 0 {
				if job != testJobID || ev != store.JobEventRebalance {
					t.Errorf("NotifyJob(%q, %q), want (%q, %q)", job, ev, testJobID, store.JobEventRebalance)
				}
			} else if st.CallCount("NotifyJob") != 0 {
				t.Errorf("a refused caller notified the job")
			}
		})
	}
}

func TestRequestRebalance_Errors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		job       string
		notifyErr error
		want      connect.Code
	}{
		{"notify fails", "web", errors.New("pg down"), connect.CodeInternal},
		{"unknown job", "nope", nil, connect.CodeNotFound},
		{"empty name", "", nil, connect.CodeInvalidArgument},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			st.NotifyJobFunc = func(context.Context, string, store.JobEvent) error { return tc.notifyErr }
			r := ref()
			r.Name = tc.job
			_, err := newClient(t, st, &distributor.MockService{}).RequestRebalance(t.Context(), &pb.RequestRebalanceRequest{Job: r})
			assertCode(t, err, tc.want)
		})
	}
}
