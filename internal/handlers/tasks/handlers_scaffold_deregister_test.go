// Deregister tests: authorization, validation and the membership wake-up.
package tasks_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"

	pb "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

func validDeregister() *pb.DeregisterRequest {
	return &pb.DeregisterRequest{Job: &sharedv1.JobRef{Name: "web"}, TaskId: "pod-a", Incarnation: "inc-1"}
}

func TestDeregister_Auth(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		ctx  func(*testing.T) context.Context
		want connect.Code
	}{
		{"admin", adminCtx, 0},
		{"dataplane for this job", func(t *testing.T) context.Context { return dataplaneCtx(t, testJobID) }, 0},
		{"dataplane for another job", func(t *testing.T) context.Context { return dataplaneCtx(t, "job-2") }, connect.CodePermissionDenied},
		{"routing for this job", func(t *testing.T) context.Context { return routingCtx(t, testJobID) }, connect.CodePermissionDenied},
		{"routing for every job", func(t *testing.T) context.Context { return routingCtx(t, "") }, connect.CodePermissionDenied},
		{"token without admin role", viewerCtx, connect.CodePermissionDenied},
		{"anonymous", func(*testing.T) context.Context { return context.Background() }, connect.CodeUnauthenticated},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			st.DeregisterFunc = func(context.Context, string, string, string, time.Duration) (bool, error) { return false, nil }
			_, err := newSvc(t, st).Deregister(tc.ctx(t), validDeregister())
			assertCode(t, err, tc.want)
			if tc.want != 0 && st.CallCount("Deregister") != 0 {
				t.Errorf("a refused caller reached Store.Deregister")
			}
		})
	}
}

func TestDeregister_Validation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*pb.DeregisterRequest)
		want   connect.Code
	}{
		{"empty job name", func(r *pb.DeregisterRequest) { r.Job.Name = "" }, connect.CodeInvalidArgument},
		{"empty task_id", func(r *pb.DeregisterRequest) { r.TaskId = "" }, connect.CodeInvalidArgument},
		{"long task_id", func(r *pb.DeregisterRequest) { r.TaskId = strings.Repeat("a", 254) }, connect.CodeInvalidArgument},
		{"empty incarnation", func(r *pb.DeregisterRequest) { r.Incarnation = "" }, connect.CodeInvalidArgument},
		{"long incarnation", func(r *pb.DeregisterRequest) { r.Incarnation = strings.Repeat("a", 129) }, connect.CodeInvalidArgument},
		{"unknown job", func(r *pb.DeregisterRequest) { r.Job.Name = "nope" }, connect.CodeNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			req := validDeregister()
			tc.mutate(req)
			_, err := newSvc(t, st).Deregister(adminCtx(t), req)
			assertCode(t, err, tc.want)
			if st.CallCount("Deregister") != 0 {
				t.Errorf("an invalid request reached the store")
			}
		})
	}
}

func TestDeregister_Notifies(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		removed    bool
		notifyErr  error
		wantNotify bool
	}{
		{"removed", true, nil, true},
		{"already gone", false, nil, false},
		{"removed, notify fails", true, errors.New("pg down"), true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			var gotJob, gotTask, gotInc string
			st.DeregisterFunc = func(_ context.Context, job, task, inc string, _ time.Duration) (bool, error) {
				gotJob, gotTask, gotInc = job, task, inc
				return tc.removed, nil
			}
			var ev store.JobEvent
			st.NotifyJobFunc = func(_ context.Context, _ string, e store.JobEvent) error { ev = e; return tc.notifyErr }
			resp, err := newSvc(t, st).Deregister(adminCtx(t), validDeregister())
			if err != nil || resp == nil {
				t.Fatalf("Deregister = %v, %v; want an empty response", resp, err)
			}
			if gotJob != testJobID || gotTask != "pod-a" || gotInc != "inc-1" {
				t.Errorf("Store.Deregister(%q, %q, %q)", gotJob, gotTask, gotInc)
			}
			if n := st.CallCount("NotifyJob"); (n == 1) != tc.wantNotify || n > 1 {
				t.Errorf("NotifyJob called %d times, want notify=%v", n, tc.wantNotify)
			} else if tc.wantNotify && ev != store.JobEventMembership {
				t.Errorf("event = %q, want membership", ev)
			}
		})
	}
}

func TestDeregister_StoreFailure(t *testing.T) {
	t.Parallel()
	st := jobStore()
	st.DeregisterFunc = func(context.Context, string, string, string, time.Duration) (bool, error) {
		return false, errors.New("boom")
	}
	_, err := newSvc(t, st).Deregister(adminCtx(t), validDeregister())
	assertCode(t, err, connect.CodeInternal)
}
