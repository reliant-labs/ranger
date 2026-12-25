package assigner

import (
	"context"
	"log/slog"
	"time"

	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
)

// awaitMinTasks reports whether the job's first assignment is still being held
// for spec.min_tasks, having armed the check that publishes it at the latest.
//
// Only a job that has never been assigned waits: one with a previous
// assignment, or whose tasks have applied one (a database restored to before
// it), is never held back. The clock starts with the first eligible task and
// nothing that happens to the tasks restarts it, so tasks in a crash loop
// cannot hold the assignment past the timeout. It is this runner's, so a new
// leader starts its own.
func (r *runner) awaitMinTasks(ctx context.Context, log *slog.Logger, st jobspec.Settings, eligible []store.Task) bool {
	r.setAwaiting(0, time.Time{})
	if st.MinTasks == 0 || r.prev != nil || r.highWater > 0 {
		return false
	}
	now := r.s.now()
	if r.awaitSince.IsZero() {
		if len(eligible) == 0 {
			return false // nothing to assign yet, and no clock to start
		}
		r.awaitSince = now
		log.InfoContext(ctx, "assigner: holding the first assignment for min_tasks",
			"min_tasks", st.MinTasks, "eligible_tasks", len(eligible), "timeout", st.MinTasksTimeout)
	}
	if len(eligible) >= st.MinTasks {
		return false
	}
	deadline := r.awaitSince.Add(st.MinTasksTimeout)
	if left := deadline.Sub(now); left > 0 {
		r.recheckIn = left
		r.setAwaiting(len(eligible), deadline)
		r.outcome(metrics.StepAwaitingMin)
		return true
	}
	if len(eligible) > 0 && !r.awaitTimedOut {
		r.awaitTimedOut = true
		metrics.RecordMinTasksTimeout(ctx, r.label)
		log.WarnContext(ctx, "assigner: min_tasks_timeout passed; the first assignment goes ahead short of min_tasks",
			"min_tasks", st.MinTasks, "eligible_tasks", len(eligible), "timeout", st.MinTasksTimeout)
	}
	return false
}

// setAwaiting records what the next lease renewal reports about the wait; a
// zero publishBy means there is none.
func (r *runner) setAwaiting(have int, publishBy time.Time) {
	r.statusMu.Lock()
	defer r.statusMu.Unlock()
	r.status.awaitingHave, r.status.awaitingUntil = have, publishBy
}
