// Package jobinfo reads the facts about a job that a process acting for an
// application must know before it registers or routes: whether the job is
// LEASED and whether its keys are PREHASHED. `ranger sidecar` refuses LEASED
// jobs on it; `ranger adapter` refuses raw keys on a PREHASHED job on it.
//
// It is one JobsService.GetJobStatus call, which every key that can follow
// a job may make. Errors that no retry fixes (the key is missing, wrong or
// not valid for the job) wrap ErrAccess; anything else — the control plane
// unreachable or overloaded, the job not created yet — is retried by Wait
// with backoff, so a caller neither proceeds blind nor crash-loops.
package jobinfo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/reliant-labs/forge/pkg/observe"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/gen/services/jobs/v1/jobsv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// ErrAccess is wrapped by a fetch error no retry can fix: the API key is
// missing, wrong or not valid for the job.
var ErrAccess = errors.New("the API key cannot read the job")

const (
	// fetchTimeout bounds one GetJobStatus call (and is the default HTTP
	// client's timeout).
	fetchTimeout = 10 * time.Second
	// statusReadMax bounds the GetJobStatus response (it lists every task).
	statusReadMax = 16 << 20
)

// Info is what a job's spec says about how to talk about its keys.
type Info struct {
	// JobID is the job's id: it changes when the job is deleted and
	// recreated under its name.
	JobID string
	// Leased is true for a CONSISTENCY_MODE_LEASED job.
	Leased bool
	// Prehashed is true for a HASH_FUNCTION_PREHASHED job: applications
	// pass ready-made key-space positions, never raw keys.
	Prehashed bool
}

// Fetch reads a job's Info once.
type Fetch func(ctx context.Context) (Info, error)

// Source names the job and the credential to read it with.
type Source struct {
	// Target is the Ranger server base URL.
	Target string
	// APIKey is sent as X-API-Key; empty sends none.
	APIKey string
	// Namespace and Name identify the job.
	Namespace, Name string
	// HTTPClient carries the call. Nil uses a client with a 10s timeout.
	HTTPClient *http.Client
}

// New returns a Fetch for src: one GetJobStatus call per invocation.
// Unauthenticated and PermissionDenied wrap ErrAccess.
func New(src Source) Fetch {
	hc := src.HTTPClient
	if hc == nil {
		hc = observe.NewHTTPClient(observe.HTTPClientOptions{Timeout: fetchTimeout})
	}
	var interceptors []connect.ClientInterceptor
	if src.APIKey != "" {
		key := src.APIKey
		interceptors = append(interceptors, func(next connect.ClientFunc) connect.ClientFunc {
			return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
				if info, ok := connect.CallInfoForClientContext(ctx); ok {
					info.RequestHeader().Set(rangerclient.APIKeyHeader, key)
				}
				return next(ctx, spec)
			}
		})
	}
	client := jobsv1connect.NewJobsServiceClient(connect.NewClient(
		connecthttp.NewTransport(hc, src.Target, connecthttp.WithReadMaxBytes(statusReadMax)), interceptors...))
	ref := &sharedv1.JobRef{Namespace: src.Namespace, Name: src.Name}
	return func(ctx context.Context) (Info, error) {
		ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
		defer cancel()
		resp, err := client.GetJobStatus(ctx, &jobsv1.GetJobStatusRequest{Job: ref})
		if err != nil {
			switch connect.CodeOf(err) {
			case connect.CodeUnauthenticated, connect.CodePermissionDenied:
				return Info{}, fmt.Errorf("%w: %w", ErrAccess, err)
			}
			return Info{}, err
		}
		spec := resp.GetJob().GetSpec()
		return Info{
			JobID:     resp.GetJob().GetId(),
			Leased:    spec.GetConsistency() == sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED,
			Prehashed: spec.GetHash() == sharedv1.HashFunction_HASH_FUNCTION_PREHASHED,
		}, nil
	}
}

// Wait calls fetch until it succeeds. An error wrapping ErrAccess is final;
// any other is logged (as `what`, e.g. "cannot read the job's consistency
// mode yet; not registering") and retried with backoff. It returns ctx's
// error when ctx ends first.
func Wait(ctx context.Context, fetch Fetch, backoff rangerclient.Backoff, label, what string, log *slog.Logger) (Info, error) {
	for attempt := 0; ; attempt++ {
		info, err := fetch(ctx)
		if err == nil {
			return info, nil
		}
		if ctx.Err() != nil {
			return Info{}, ctx.Err()
		}
		if errors.Is(err, ErrAccess) {
			return Info{}, err
		}
		delay := backoff.Delay(attempt)
		log.WarnContext(ctx, what, "job", label, "err", err, "retry_in", delay)
		t := time.NewTimer(delay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return Info{}, ctx.Err()
		}
	}
}

// Label formats a job as "namespace/name", "default/name" for an empty
// namespace.
func Label(namespace, name string) string {
	if namespace == "" {
		namespace = "default"
	}
	return namespace + "/" + name
}
