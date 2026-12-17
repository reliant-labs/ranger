package assigner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// nextGeneration is the generation the next publish takes: above the latest
// this runner published or loaded, and above anything a task claims to have
// applied. The store accepts any generation above the latest stored one, so
// skipping ahead is always legal; going backwards never is.
func (r *runner) nextGeneration() uint64 {
	g := r.highWater
	if r.prev != nil {
		g = max(g, r.prev.Generation)
	}
	return g + 1
}

// observeApplied raises the generation floor to a generation tasks report
// having applied. A task can only have applied a generation that was once
// published, so one above everything stored means the history was lost (a
// database restored to an older state), or the job was deleted and recreated
// while the old incarnation's tasks kept heartbeating (which costs one
// harmless skip-ahead). Either way the next publish must clear it, and a
// leader whose own assignment is now below it republishes at once rather
// than waiting for a balancer change that may never come.
func (r *runner) observeApplied(applied uint64, log *slog.Logger) {
	if applied <= r.highWater {
		return
	}
	if r.prev != nil && applied > r.prev.Generation {
		log.Warn("assigner: tasks report a generation above this job's latest; republishing above it",
			"applied", applied, "latest", r.prev.Generation)
		r.regressed = true
	}
	r.highWater = applied
}

// checkRegress is the poll-time backstop for a restore under a live leader:
// when the store's latest generation is below the one this runner holds, the
// store lost history this leader had published. Watchers on other replicas
// serve whatever the store says, so republish above everything seen.
func (r *runner) checkRegress(ctx context.Context, log *slog.Logger) {
	if r.prev == nil {
		return
	}
	meta, err := r.s.deps.Store.LatestAssignmentMeta(ctx, r.jobID)
	var latest uint64
	switch {
	case errors.Is(err, store.ErrNotFound):
	case err != nil:
		if ctx.Err() == nil {
			log.WarnContext(ctx, "assigner: latest generation check failed", "error", err)
		}
		return
	default:
		latest = meta.Generation
	}
	// Same number, other content (a LEASED publish_id differs) is a
	// regression too: after a restore the stored latest can reuse the number
	// of an assignment this leader holds (design fix 29).
	reused := latest == r.prev.Generation && r.prev.PublishID != "" && meta.PublishID != r.prev.PublishID
	if latest > r.prev.Generation || (latest == r.prev.Generation && !reused) {
		return
	}
	log.WarnContext(ctx, "assigner: the store's history is behind (or other than) this leader's; the history regressed",
		"stored", latest, "held", r.prev.Generation, "same_number_other_content", reused)
	r.highWater = max(r.highWater, r.prev.Generation)
	r.regressed = true
}

// loadPrevious (re)loads the job's latest published assignment and computes
// the generation floor: the highest of the stored latest generation and any
// generation a task reports having applied. It runs on a fresh takeover, on
// a generation conflict and on a lease epoch change.
func (r *runner) loadPrevious(ctx context.Context) error {
	pa, _, err := r.s.deps.Store.LatestAssignment(ctx, r.jobID)
	var prev *keyspace.Assignment
	switch {
	case errors.Is(err, store.ErrNotFound):
	case err != nil:
		return err
	default:
		if prev, err = keyspace.FromProto(pa); err != nil {
			return fmt.Errorf("decode latest assignment: %w", err)
		}
	}
	applied, err := r.s.deps.Store.MaxAppliedGeneration(ctx, r.jobID)
	if err != nil {
		return fmt.Errorf("max applied generation: %w", err)
	}
	// A held LEASED assignment whose generation number the store now has with
	// other content (another publish_id) means the history was restored
	// under this leader: everything this runner held is above it.
	if old := r.prev; old != nil && prev != nil && old.PublishID != "" && prev.Generation == old.Generation && prev.PublishID != old.PublishID {
		r.highWater = max(r.highWater, old.Generation+1)
	}
	r.checkResume(prev)
	r.prev = prev
	floor := applied
	if prev != nil {
		floor = max(floor, prev.Generation)
	}
	// Never go below what this runner already published or saw: a store that
	// momentarily answers with older data must not lower the floor.
	r.highWater = max(r.highWater, floor)
	// A held assignment older than the floor (tasks have applied beyond it)
	// is a regress: republish it above the floor.
	r.regressed = prev != nil && r.highWater > prev.Generation
	r.prevLoaded = true
	if r.uncertainStartOver != "" {
		// A start-over whose outcome was unknown may have committed: as on
		// its success path, trust no fact for one lease from now, which is
		// after the commit if there was one (fix 14). Restarted whatever
		// the reload finds. The stored latest carrying its publish_id says
		// it committed, but another latest does not say it did not: a
		// leader that took over meanwhile publishes above it, and the
		// history it would be looked up in is pruned (history_limit). If
		// it did not commit, the regression stands and its retry restarts
		// the quarantine again at its own commit. The cost is one lease of
		// quarantine after an uncertain start-over, which is rare.
		r.uncertainStartOver = ""
		r.restartQuarantine(metrics.QuarantineStartOver)
	}
	return nil
}

// checkResume is the first reload of a runner that resumed its
// predecessor's quarantine (resumeQuarantine): the predecessor's generation
// floor carries over, and a store behind what the predecessor knew (below
// its floor, or its latest generation with other content) means the
// history was restored during the gap. Then the resumed clock is not
// trusted: the quarantine starts over now, as for any detected regression.
func (r *runner) checkResume(stored *keyspace.Assignment) {
	rc := r.resumeCheck
	if rc == nil {
		return
	}
	r.resumeCheck = nil
	var latest uint64
	var pid string
	if stored != nil {
		latest, pid = stored.Generation, stored.PublishID
	}
	r.highWater = max(r.highWater, rc.highWater)
	otherContent := latest == rc.prevGeneration && rc.prevPublishID != "" && pid != rc.prevPublishID
	if latest >= rc.highWater && !otherContent {
		return
	}
	if otherContent {
		r.highWater = max(r.highWater, latest+1)
	}
	r.s.deps.Logger.Warn("assigner: the store is behind what this replica's previous runner of the job held; not resuming its quarantine",
		"job_id", r.jobID, "job", r.label, "stored", latest, "held", rc.highWater, "same_number_other_content", otherContent)
	r.restartQuarantine(metrics.QuarantineRegression)
	r.quarantineResumed = false
}
