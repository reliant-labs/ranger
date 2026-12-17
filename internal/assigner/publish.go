package assigner

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Defaults for a RangerConfig whose field is unset.
const (
	defaultMaxAssignmentBytes = 32 << 20
	defaultMinPublishInterval = 2 * time.Second
)

// movesNoKeys reports whether next differs from prev only in the task table
// (incarnations, addresses, since stamps): the same range starts, each served
// by the same tasks in the same replica states. Such a generation re-routes nobody's keys, so the
// publish rate limit applies to it.
func movesNoKeys(prev, next *keyspace.Assignment) bool {
	if prev == nil || len(prev.Ranges) != len(next.Ranges) {
		return false
	}
	for i := range prev.Ranges {
		a, b := prev.Ranges[i], next.Ranges[i]
		if a.Start != b.Start || len(a.Replicas) != len(b.Replicas) {
			return false
		}
		for j := range a.Replicas {
			if a.Replicas[j].Task != b.Replicas[j].Task || a.Replicas[j].State != b.Replicas[j].State {
				return false
			}
		}
	}
	return true
}

// deferPublish reports whether next must wait: it moves no keys and the
// previous generation was published less than min_membership_publish_interval
// ago. A flapping task would otherwise publish (and fan out) a whole new
// assignment per heartbeat. The runner re-checks when the interval is up.
// A resync is never deferred: the store is behind and watchers are stale.
func (r *runner) deferPublish(ctx context.Context, log *slog.Logger, next *keyspace.Assignment) bool {
	if r.regressed || r.lastPublish.IsZero() || !movesNoKeys(r.prev, next) {
		return false
	}
	interval := positive(r.s.deps.Config.GetMinMembershipPublishInterval().AsDuration(), defaultMinPublishInterval)
	wait := interval - r.s.now().Sub(r.lastPublish)
	if wait <= 0 {
		return false
	}
	metrics.RecordPublishDeferred(ctx)
	log.DebugContext(ctx, "assigner: task-table-only change deferred by the minimum publish interval", "wait", wait)
	r.recheckIn = wait
	return true
}

// publish writes next under the lease, unless it would exceed the size
// budget: an assignment the assignments service cannot send is worse than a
// stale one, so it is refused loudly and the previous generation stands.
func (r *runner) publish(ctx context.Context, next *keyspace.Assignment, historyLimit int, detail string) error {
	log := r.s.deps.Logger.With("job_id", r.jobID, "job", r.label)
	pa, err := next.ToProto()
	if err != nil {
		r.outcome(metrics.StepRejected)
		log.ErrorContext(ctx, "assigner: assignment cannot be encoded; nothing published", "generation", next.Generation, "error", err)
		r.lastFP = ""
		return nil
	}
	size := proto.Size(pa)
	budget := positive64(int64(r.s.deps.Config.GetMaxAssignmentBytes()), defaultMaxAssignmentBytes)
	if int64(size) > budget {
		r.outcome(metrics.StepRejected)
		metrics.RecordOversize(ctx)
		log.ErrorContext(ctx, "assigner: assignment exceeds the size budget; NOT published, the previous generation stands (raise max_assignment_bytes and assignments_send_max_bytes, or reduce ranges per task)",
			"generation", next.Generation, "bytes", size, "budget", budget, "tasks", len(next.Tasks), "ranges", len(next.Ranges))
		r.lastFP = ""
		return nil
	}
	lease := r.currentLease()
	_, err = r.s.deps.Store.PublishAssignment(ctx, lease, pa, historyLimit)
	switch {
	case errors.Is(err, store.ErrFenced):
		metrics.RecordFenced(ctx)
		log.WarnContext(ctx, "assigner: publish fenced: the job's lease lapsed or another replica leads it now; stepping down", "generation", next.Generation, "epoch", lease.Epoch)
		return errFenced
	case errors.Is(err, store.ErrConflict):
		// Someone published meanwhile (a previous leader's last write):
		// reload and decide again at the next trigger.
		r.outcome(metrics.StepConflict)
		log.WarnContext(ctx, "assigner: generation conflict; reloading the latest assignment", "generation", next.Generation, "error", err)
		r.prevLoaded, r.lastFP = false, ""
		return nil
	case err != nil:
		r.outcome(metrics.StepPublishError)
		if ctx.Err() == nil {
			log.ErrorContext(ctx, "assigner: publish failed", "generation", next.Generation, "error", err)
		}
		// It may have committed with its acknowledgement lost: reload.
		r.prevLoaded, r.lastFP = false, ""
		return nil
	}
	r.outcome(metrics.StepPublished)
	r.prev = next
	r.highWater = max(r.highWater, next.Generation)
	r.regressed = false
	r.lastPublish = r.s.now()
	metrics.RecordPublished(ctx, r.label, metrics.AssignmentStats{
		Generation: next.Generation, Imbalance: next.Stats.Imbalance, KeyChurn: next.Stats.KeyChurn,
		Ranges: len(next.Ranges), Reason: next.Stats.Reason, Bytes: size,
	})
	log.InfoContext(ctx, "assigner: published assignment",
		"generation", next.Generation, "reason", next.Stats.Reason, "tasks", len(next.Tasks), "ranges", len(next.Ranges),
		"bytes", size, "imbalance", next.Stats.Imbalance, "key_churn", next.Stats.KeyChurn, "balancer", next.Stats.Balancer, "detail", detail)
	return nil
}

func positive64(v, def int64) int64 {
	if v <= 0 {
		return def
	}
	return v
}
