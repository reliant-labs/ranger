package assigner

import (
	"context"
	"fmt"
	"runtime/debug"

	"github.com/reliant-labs/ranger/internal/metrics"
)

// guarded runs fn, turning a panic into an error. Balancers and load
// sources are extension points, and the runner is a bare goroutine that no
// RPC middleware covers: an unrecovered panic in either would take every
// job on the process down with it. The panic is counted under component
// ("balancer", "check_result" or "load_source") and its stack logged; the
// caller treats the error like any other failure and the previous
// assignment stands.
func (r *runner) guarded(ctx context.Context, component string, fn func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			metrics.RecordPanic(ctx, component)
			r.s.deps.Logger.ErrorContext(ctx, "assigner: recovered a panic; the step is skipped",
				"job_id", r.jobID, "job", r.label, "component", component, "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
			err = fmt.Errorf("%s panicked: %v", component, p)
		}
	}()
	return fn()
}
