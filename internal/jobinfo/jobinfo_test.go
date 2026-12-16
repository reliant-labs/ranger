package jobinfo_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/gen/services/jobs/v1/jobsv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/jobinfo"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// jobs is a JobsService whose GetJobStatus is a func, recording the request
// and the X-API-Key it came with.
type jobs struct {
	jobsv1connect.UnimplementedJobsServiceHandler
	mu   sync.Mutex
	get  func(n int) (*jobsv1.GetJobStatusResponse, error)
	n    int
	keys []string
	refs []*sharedv1.JobRef
}

func (j *jobs) GetJobStatus(ctx context.Context, req *jobsv1.GetJobStatusRequest) (*jobsv1.GetJobStatusResponse, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if info, ok := connect.CallInfoForServerContext(ctx); ok {
		j.keys = append(j.keys, info.RequestHeader().Get(rangerclient.APIKeyHeader))
	}
	j.refs = append(j.refs, req.GetJob())
	j.n++
	return j.get(j.n)
}

func (j *jobs) calls() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.n
}

func serve(t *testing.T, j *jobs) string {
	t.Helper()
	srv := connect.NewServer()
	jobsv1connect.RegisterJobsServiceHandler(srv, j)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	hs := httptest.NewServer(mux)
	t.Cleanup(hs.Close)
	return hs.URL
}

func status(id string, c sharedv1.ConsistencyMode, h sharedv1.HashFunction) *jobsv1.GetJobStatusResponse {
	return &jobsv1.GetJobStatusResponse{Job: &jobsv1.Job{Id: id, Spec: &jobsv1.JobSpec{Consistency: c, Hash: h}}}
}

func TestNewMapsTheJobSpec(t *testing.T) {
	for name, tc := range map[string]struct {
		c    sharedv1.ConsistencyMode
		h    sharedv1.HashFunction
		want jobinfo.Info
	}{
		"leased":    {sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED, sharedv1.HashFunction_HASH_FUNCTION_XXH64_63, jobinfo.Info{JobID: "job-7", Leased: true}},
		"prehashed": {sharedv1.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED, sharedv1.HashFunction_HASH_FUNCTION_PREHASHED, jobinfo.Info{JobID: "job-7", Prehashed: true}},
		"plain":     {sharedv1.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED, sharedv1.HashFunction_HASH_FUNCTION_UNSPECIFIED, jobinfo.Info{JobID: "job-7"}},
	} {
		t.Run(name, func(t *testing.T) {
			j := &jobs{get: func(int) (*jobsv1.GetJobStatusResponse, error) { return status("job-7", tc.c, tc.h), nil }}
			fetch := jobinfo.New(jobinfo.Source{Target: serve(t, j), APIKey: "secret", Namespace: "ns", Name: "cache"})
			got, err := fetch(context.Background())
			if err != nil || got != tc.want {
				t.Fatalf("fetch = %+v, %v; want %+v", got, err, tc.want)
			}
			if len(j.keys) != 1 || j.keys[0] != "secret" {
				t.Errorf("X-API-Key sent = %q, want [secret]", j.keys)
			}
			if r := j.refs[0]; r.GetNamespace() != "ns" || r.GetName() != "cache" {
				t.Errorf("job ref = %v, want ns/cache", r)
			}
		})
	}
}

func TestNewSendsNoKeyWhenEmpty(t *testing.T) {
	j := &jobs{get: func(int) (*jobsv1.GetJobStatusResponse, error) { return status("j", 0, 0), nil }}
	if _, err := jobinfo.New(jobinfo.Source{Target: serve(t, j), Name: "x"})(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(j.keys) != 1 || j.keys[0] != "" {
		t.Errorf("X-API-Key sent = %q, want none", j.keys)
	}
}

func TestNewClassifiesErrors(t *testing.T) {
	for code, access := range map[connect.Code]bool{
		connect.CodeUnauthenticated:  true,
		connect.CodePermissionDenied: true,
		connect.CodeNotFound:         false,
		connect.CodeUnavailable:      false,
		connect.CodeInternal:         false,
	} {
		t.Run(code.String(), func(t *testing.T) {
			j := &jobs{get: func(int) (*jobsv1.GetJobStatusResponse, error) { return nil, connect.NewError(code, "no") }}
			_, err := jobinfo.New(jobinfo.Source{Target: serve(t, j), Name: "x"})(context.Background())
			if err == nil {
				t.Fatal("no error")
			}
			if got := errors.Is(err, jobinfo.ErrAccess); got != access {
				t.Errorf("errors.Is(err, ErrAccess) = %v, want %v (err %v)", got, access, err)
			}
			if access && connect.CodeOf(err) != code {
				t.Errorf("the connect code was lost: %v", err)
			}
		})
	}
}

var fast = rangerclient.Backoff{Initial: time.Millisecond, Max: 5 * time.Millisecond}

func TestWaitRetriesTransientErrors(t *testing.T) {
	j := &jobs{get: func(n int) (*jobsv1.GetJobStatusResponse, error) {
		if n < 3 {
			return nil, connect.NewError(connect.CodeUnavailable, "starting")
		}
		return status("job-9", sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED, 0), nil
	}}
	fetch := jobinfo.New(jobinfo.Source{Target: serve(t, j), Name: "x"})
	got, err := jobinfo.Wait(context.Background(), fetch, fast, "default/x", "cannot read the job yet", quiet)
	if err != nil || got.JobID != "job-9" || !got.Leased {
		t.Fatalf("Wait = %+v, %v", got, err)
	}
	if j.calls() != 3 {
		t.Errorf("fetched %d times, want 3", j.calls())
	}
}

func TestWaitStopsOnAccessErrors(t *testing.T) {
	j := &jobs{get: func(int) (*jobsv1.GetJobStatusResponse, error) {
		return nil, connect.NewError(connect.CodePermissionDenied, "wrong job")
	}}
	fetch := jobinfo.New(jobinfo.Source{Target: serve(t, j), Name: "x"})
	_, err := jobinfo.Wait(context.Background(), fetch, fast, "default/x", "x", quiet)
	if !errors.Is(err, jobinfo.ErrAccess) {
		t.Fatalf("Wait = %v, want ErrAccess", err)
	}
	if j.calls() != 1 {
		t.Errorf("fetched %d times, want 1: no retry fixes a refused key", j.calls())
	}
}

func TestWaitStopsWhenContextEnds(t *testing.T) {
	j := &jobs{get: func(int) (*jobsv1.GetJobStatusResponse, error) {
		return nil, connect.NewError(connect.CodeUnavailable, "down")
	}}
	fetch := jobinfo.New(jobinfo.Source{Target: serve(t, j), Name: "x"})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := jobinfo.Wait(ctx, fetch, rangerclient.Backoff{Initial: time.Hour, Max: time.Hour}, "default/x", "x", quiet)
		done <- err
	}()
	for j.calls() == 0 {
		time.Sleep(time.Millisecond) // forge:lint-disable-line forge-test-fixed-sleep: polling for the first call
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Wait = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not return after its context ended (it was sitting out the backoff)")
	}
}

func TestLabel(t *testing.T) {
	if got := jobinfo.Label("", "cache"); got != "default/cache" {
		t.Errorf("Label(\"\", cache) = %q", got)
	}
	if got := jobinfo.Label("prod", "cache"); got != "prod/cache" {
		t.Errorf("Label(prod, cache) = %q", got)
	}
}
