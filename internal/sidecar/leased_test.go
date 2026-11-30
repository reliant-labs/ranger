package sidecar_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/gen/services/jobs/v1/jobsv1connect"
	tasksv1 "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/sidecar"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

func waitResult(t *testing.T, h *harness) error {
	t.Helper()
	select {
	case err := <-h.result:
		h.result <- err
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("sidecar did not exit")
		return nil
	}
}

func TestLeasedJobIsRefusedBeforeRegistering(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "t1"))
	a := newApp(t, true)
	h := run(t, srv, func(c *sidecar.Config) {
		c.AppReadyURL = a.URL
		c.AppReadyInterval = 5 * time.Millisecond
		c.CheckJob = func(context.Context) (bool, error) { return true, nil }
	})
	err := waitResult(t, h)
	if !errors.Is(err, sidecar.ErrLeasedJob) {
		t.Fatalf("Run = %v, want ErrLeasedJob", err)
	}
	if msg := err.Error(); !containsAll(msg, "test/job", "Go SDK", "EVENTUAL") {
		t.Fatalf("error is not actionable: %q", msg)
	}
	if n := len(srv.Heartbeats()); n != 0 {
		t.Fatalf("a LEASED job was registered for (%d heartbeats)", n)
	}
	if n := len(srv.Deregistrations()); n != 0 {
		t.Fatalf("%d deregistrations for a task that never registered", n)
	}
}

func TestEventualJobProceedsAfterTheCheck(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "t1"))
	var checks atomic.Int32
	h := run(t, srv, func(c *sidecar.Config) {
		c.CheckJob = func(context.Context) (bool, error) { checks.Add(1); return false, nil }
	})
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })
	if checks.Load() != 1 {
		t.Fatalf("job checked %d times, want once", checks.Load())
	}
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

func TestTransientCheckFailureRetriesWithoutRegistering(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "t1"))
	var calls, registeredEarly atomic.Int32
	h := run(t, srv, func(c *sidecar.Config) {
		c.CheckJob = func(context.Context) (bool, error) {
			if calls.Add(1) < 4 {
				if len(srv.Heartbeats()) != 0 {
					registeredEarly.Add(1)
				}
				return false, errors.New("control plane unreachable")
			}
			return false, nil
		}
	})
	wait(t, "/readyz 200 after the check succeeds", func() bool { return h.readyz(t) == http.StatusOK })
	if calls.Load() != 4 || registeredEarly.Load() != 0 {
		t.Fatalf("calls=%d registeredEarly=%d, want 4 and 0", calls.Load(), registeredEarly.Load())
	}
	if n := h.logs.count("cannot read the job's consistency mode"); n != 3 {
		t.Fatalf("logged %d retries, want 3", n)
	}
}

func TestUnreadableJobStopsWithCtxAndRegistersNothing(t *testing.T) {
	srv := rangertest.New(t)
	h := run(t, srv, func(c *sidecar.Config) {
		c.CheckJob = func(context.Context) (bool, error) { return false, errors.New("not found yet") }
	})
	wait(t, "a retry", func() bool { return h.logs.count("cannot read the job's consistency mode") >= 2 })
	if err := h.stop(t); err != nil {
		t.Fatalf("Run = %v, want nil on shutdown", err)
	}
	if len(srv.Heartbeats()) != 0 || len(srv.Deregistrations()) != 0 {
		t.Fatal("a sidecar that could not read the job touched ranger")
	}
}

func TestCheckAccessErrorIsFinal(t *testing.T) {
	srv := rangertest.New(t)
	var calls atomic.Int32
	h := run(t, srv, func(c *sidecar.Config) {
		c.CheckJob = func(context.Context) (bool, error) {
			calls.Add(1)
			return false, errors.Join(sidecar.ErrJobAccess, errors.New("bad key"))
		}
	})
	err := waitResult(t, h)
	if !errors.Is(err, sidecar.ErrJobAccess) || calls.Load() != 1 {
		t.Fatalf("Run = %v after %d checks, want ErrJobAccess after exactly one", err, calls.Load())
	}
	if len(srv.Heartbeats()) != 0 {
		t.Fatal("registered despite an unreadable job")
	}
}

func TestLeasedAssignmentAfterRegistrationExitsAndDeregisters(t *testing.T) {
	srv := rangertest.New(t, rangertest.WithLeases(time.Minute))
	srv.Publish(rangertest.Even(1, 1, "t1"))
	h := run(t, srv, func(c *sidecar.Config) {
		c.DrainTimeout = time.Hour // a drain would show: the test would time out
		c.Linger = time.Hour
	})
	wait(t, "/readyz 200", func() bool { return h.readyz(t) == http.StatusOK })

	// The job was deleted and recreated as LEASED under the same name.
	a := rangertest.Even(2, 2, "t1")
	a.JobID = "job-2"
	srv.Publish(rangertest.Leased(a, map[string]keyspace.ReplicaState{"t1": keyspace.StateActive}))

	err := waitResult(t, h)
	if !errors.Is(err, sidecar.ErrLeasedJob) {
		t.Fatalf("Run = %v, want ErrLeasedJob", err)
	}
	if n := len(srv.Deregistrations()); n != 1 {
		t.Fatalf("deregistrations = %d, want 1", n)
	}
	for _, hb := range srv.Heartbeats() {
		if hb.Request.GetState() == tasksv1.TaskState_TASK_STATE_DRAINING {
			t.Fatal("drained before leaving a LEASED job: nothing it serves is exclusive")
		}
	}
}

// jobsFake serves JobsService.GetJobStatus with a fixed consistency mode.
type jobsFake struct {
	jobsv1connect.UnimplementedJobsServiceHandler
	mode   sharedv1.ConsistencyMode
	err    error
	gotKey atomic.Value
}

func (f *jobsFake) GetJobStatus(ctx context.Context, _ *jobsv1.GetJobStatusRequest) (*jobsv1.GetJobStatusResponse, error) {
	if info, ok := connect.CallInfoForServerContext(ctx); ok {
		f.gotKey.Store(info.RequestHeader().Get(rangerclient.APIKeyHeader))
	}
	if f.err != nil {
		return nil, f.err
	}
	return &jobsv1.GetJobStatusResponse{Job: &jobsv1.Job{Spec: &jobsv1.JobSpec{Consistency: f.mode}}}, nil
}

func serveJobs(t *testing.T, f *jobsFake) string {
	t.Helper()
	srv := connect.NewServer()
	jobsv1connect.RegisterJobsServiceHandler(srv, f)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	hs := httptest.NewServer(mux)
	t.Cleanup(hs.Close)
	return hs.URL
}

func TestDefaultJobCheck(t *testing.T) {
	for _, tc := range []struct {
		name       string
		fake       *jobsFake
		wantLeased bool
		wantErr    string // "" none; "access" ErrJobAccess; "other" a retryable error
	}{
		{name: "leased", fake: &jobsFake{mode: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED}, wantLeased: true},
		{name: "eventual", fake: &jobsFake{mode: sharedv1.ConsistencyMode_CONSISTENCY_MODE_EVENTUAL}},
		{name: "unspecified is eventual", fake: &jobsFake{}},
		{name: "unauthenticated", fake: &jobsFake{err: connect.NewError(connect.CodeUnauthenticated, "bad key")}, wantErr: "access"},
		{name: "permission denied", fake: &jobsFake{err: connect.NewError(connect.CodePermissionDenied, "no")}, wantErr: "access"},
		{name: "not found is retried", fake: &jobsFake{err: connect.NewError(connect.CodeNotFound, "no job")}, wantErr: "other"},
		{name: "unavailable is retried", fake: &jobsFake{err: connect.NewError(connect.CodeUnavailable, "down")}, wantErr: "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := sidecar.NewJobCheck(sidecar.Config{Target: serveJobs(t, tc.fake), APIKey: "k", Name: "job"})
			leased, err := check(testCtx(t))
			if tc.fake.gotKey.Load() != "k" {
				t.Fatalf("API key header = %v, want k", tc.fake.gotKey.Load())
			}
			switch tc.wantErr {
			case "":
				if err != nil || leased != tc.wantLeased {
					t.Fatalf("check = %v, %v; want leased=%v", leased, err, tc.wantLeased)
				}
			case "access":
				if !errors.Is(err, sidecar.ErrJobAccess) {
					t.Fatalf("err = %v, want ErrJobAccess", err)
				}
			default:
				if err == nil || errors.Is(err, sidecar.ErrJobAccess) {
					t.Fatalf("err = %v, want a retryable error", err)
				}
			}
		})
	}
}

func TestRunWithDefaultCheckRefusesLeasedJob(t *testing.T) {
	url := serveJobs(t, &jobsFake{mode: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED})
	srv := rangertest.New(t)
	h := run(t, srv, func(c *sidecar.Config) {
		c.CheckJob = nil
		c.Target = url
	})
	if err := waitResult(t, h); !errors.Is(err, sidecar.ErrLeasedJob) {
		t.Fatalf("Run = %v, want ErrLeasedJob", err)
	}
	if len(srv.Heartbeats()) != 0 {
		t.Fatal("registered for a LEASED job")
	}
}

func containsAll(s string, subs ...string) bool {
	for _, sub := range subs {
		if !strings.Contains(s, sub) {
			return false
		}
	}
	return true
}
