package metrics

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/reliant-labs/forge/pkg/observe/metrics"
)

// ── Assigner loop health ────────────────────────────────────────────────
//
// What a leader's loop is doing when it publishes nothing: whether it is
// quarantined (LEASED jobs promote nothing then), whether it keeps losing the
// job's lease, and when it last made progress. A frozen job is otherwise
// indistinguishable from a quiet one (issue #31, docs/runbook.md "A job
// stops publishing"). "job" is bounded by the number of jobs; every reason is
// a closed set.

// Why a LEASED leader entered (or restarted) its quarantine.
const (
	// QuarantineTakeover: the runner just took the job's lease.
	QuarantineTakeover = "takeover"
	// QuarantineRegression: the store's history fell behind what the leader
	// or its tasks hold (a database restore).
	QuarantineRegression = "regression"
	// QuarantineStartOver: the start-over publish that follows a regression
	// committed; grants issued before it may still cover the lost history.
	QuarantineStartOver = "start_over"
	// QuarantineTombstone: a deleted LEASED job of the same name may still
	// have leases out (a recreated job).
	QuarantineTombstone = "tombstone"
)

// How a leader lost (or found it had lost) a job's lease.
const (
	// LeaseLossRenewalTimeout: renewals failed for a whole lease_ttl.
	LeaseLossRenewalTimeout = "renewal_timeout"
	// LeaseLossTaken: a renewal found another replica holding the lease.
	LeaseLossTaken = "taken"
	// LeaseLossFenced: a publish was refused because the lease moved on.
	LeaseLossFenced = "fenced"
	// LeaseLossEpochChanged: a renewal got the lease back under a new
	// epoch, so another replica led in between; this leader carries on.
	LeaseLossEpochChanged = "epoch_changed"
)

// Step outcomes. Published and Unchanged are decisions; every other one is a
// step that ended without one, counted by ranger_assigner_steps_skipped.
// Progress (the origin of ranger_assigner_progress_age) is a decision, or
// no_eligible_tasks: a job with no task to give ranges to has nothing to do,
// which is not a stuck loop.
const (
	StepPublished = "published"
	StepUnchanged = "unchanged"

	StepInvalidSpec  = "invalid_spec"
	StepStoreError   = "store_error"
	StepMembership   = "membership_source"
	StepNoEligible   = "no_eligible_tasks"
	StepLoadSource   = "load_source_error"
	StepBalancer     = "balancer_error"
	StepQuarantined  = "quarantined"
	StepHandoff      = "handoff_pending"
	StepDeferred     = "deferred"
	StepRejected     = "rejected"
	StepPublishError = "publish_error"
	StepStale        = "publish_stale"
	StepConflict     = "publish_conflict"
	StepFenced       = "fenced"
	StepDeadline     = "lease_deadline"
)

// StepProgress reports whether a step that ended with outcome made progress.
func StepProgress(outcome string) bool {
	return outcome == StepPublished || outcome == StepUnchanged || outcome == StepNoEligible
}

// StepSkipReasons is every outcome that is not a decision.
var StepSkipReasons = []string{
	StepInvalidSpec, StepStoreError, StepMembership, StepNoEligible, StepLoadSource, StepBalancer,
	StepQuarantined, StepHandoff, StepDeferred, StepRejected, StepPublishError, StepStale, StepConflict,
	StepFenced, StepDeadline,
}

var (
	quarantineEntries = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_assigner_quarantine_entries",
		Unit:        "{quarantine}",
		Description: "LEASED jobs: times this replica's leader entered or restarted its quarantine (no promotion and no drop for one lease_duration), by why: takeover (it took the job's lease), regression (the store's history fell behind), start_over (the republish after a regression committed) or tombstone (a deleted job of the same name may still have leases out). A steady rise of takeover means leadership keeps changing: see ranger_assigner_lease_losses.",
		Attributes:  []metrics.Attribute{jobAttr, {Key: "reason", Values: []string{QuarantineTakeover, QuarantineRegression, QuarantineStartOver, QuarantineTombstone}}},
		Since:       "v0.8.0",
	})
	leaseLosses = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_assigner_lease_losses",
		Unit:        "{loss}",
		Description: "Job leases this replica lost while leading, by how: renewal_timeout (renewals failed for a whole ranger.lease_ttl: the database or this process is too slow), taken (another replica holds it), fenced (a publish found it moved on) or epoch_changed (a renewal got it back after another replica led). Any steady rate means leadership flaps: give the control plane CPU or raise ranger.lease_ttl.",
		Attributes:  []metrics.Attribute{jobAttr, {Key: "reason", Values: []string{LeaseLossRenewalTimeout, LeaseLossTaken, LeaseLossFenced, LeaseLossEpochChanged}}},
		Since:       "v0.8.0",
	})
	stepsSkipped = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_assigner_steps_skipped",
		Unit:        "{step}",
		Description: "Steps of a led job's loop that ended without deciding (neither published nor found nothing to change), by why. quarantined and handoff_pending are a LEASED handoff waiting on a lease fact; lease_deadline is a step cut off because the job's lease was not renewed in time (a starved control plane); the others name what failed.",
		Attributes:  []metrics.Attribute{jobAttr, {Key: "reason", Values: StepSkipReasons}},
		Since:       "v0.8.0",
	})
	leaseRenewalDuration = metrics.Default().Float64Histogram(metrics.Spec{
		Name:        "ranger_assigner_lease_renewal_duration",
		Unit:        "s",
		Description: "Time one job lease renewal took, by outcome (ok, failed). A renewal is bounded by a third of ranger.lease_ttl; renewals approaching it mean the job's lease is at risk.",
		Attributes:  []metrics.Attribute{{Key: "outcome", Values: []string{"ok", "failed"}}},
		Buckets:     []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		Since:       "v0.8.0",
	})
)

// The loop gauges are read at collection time from jobGauges (clock is
// time.Now; tests replace it), so an age keeps growing while the loop is
// stuck, which a value recorded by the loop itself could not do.
var clock = time.Now

func init() {
	jobLabel := func(job string) metric.ObserveOption { return metric.WithAttributes(attribute.String("job", job)) }
	metrics.Default().Int64ObservableGauge(metrics.Spec{
		Name:        "ranger_assigner_quarantined",
		Unit:        "{job}",
		Description: "LEASED jobs: 1 while this replica's leader of the job is quarantined (it promotes nothing and drops nothing until one lease_duration has passed under its watch), 0 otherwise.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.8.0",
	}, func(_ context.Context, o metric.Int64Observer) error {
		now := clock()
		jobGaugesMu.Lock()
		defer jobGaugesMu.Unlock()
		for job, g := range jobGauges {
			if !g.leading || !g.leased {
				continue
			}
			v := int64(0)
			if now.Before(g.quarantineUntil) {
				v = 1
			}
			o.Observe(v, jobLabel(job))
		}
		return nil
	})
	metrics.Default().Float64ObservableGauge(metrics.Spec{
		Name:        "ranger_assigner_quarantine_age",
		Unit:        "s",
		Description: "LEASED jobs: seconds this replica's leader of the job has been quarantined without a break (0 when it is not). Above one lease_duration means the quarantine keeps being restarted: ranger_assigner_quarantine_entries says why.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.8.0",
	}, func(_ context.Context, o metric.Float64Observer) error {
		now := clock()
		jobGaugesMu.Lock()
		defer jobGaugesMu.Unlock()
		for job, g := range jobGauges {
			if !g.leading || !g.leased {
				continue
			}
			v := 0.0
			if now.Before(g.quarantineUntil) {
				v = max(now.Sub(g.quarantineSince).Seconds(), 0)
			}
			o.Observe(v, jobLabel(job))
		}
		return nil
	})
	metrics.Default().Float64ObservableGauge(metrics.Spec{
		Name:        "ranger_assigner_progress_age",
		Unit:        "s",
		Description: "Seconds since this replica's leader of the job last decided something: published a generation, or found that nothing needed to change (counted from when it took the job, before its first decision). A healthy leader decides at least every membership_poll_interval; a LEASED handoff can wait up to one lease_duration. Growing past that, the job is stalled: ranger_assigner_steps_skipped says why.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.8.0",
	}, func(_ context.Context, o metric.Float64Observer) error {
		now := clock()
		jobGaugesMu.Lock()
		defer jobGaugesMu.Unlock()
		for job, g := range jobGauges {
			if g.leading {
				o.Observe(max(now.Sub(g.progressAt).Seconds(), 0), jobLabel(job))
			}
		}
		return nil
	})
}

// RecordLeading starts job's loop gauges: this replica took its lease at
// since, which is where its progress age counts from.
func RecordLeading(_ context.Context, job string, since time.Time) {
	jobGaugesMu.Lock()
	g := gaugeOf(job)
	g.leading, g.progressAt = true, since
	g.quarantineSince, g.quarantineUntil = time.Time{}, time.Time{}
	jobGaugesMu.Unlock()
}

// RecordQuarantine counts one quarantine entry (or restart) of job's leader
// for reason, and sets the quarantine gauges: quarantined since since (the
// start of the unbroken quarantine) until until.
func RecordQuarantine(ctx context.Context, job, reason string, since, until time.Time) {
	jobGaugesMu.Lock()
	g := gaugeOf(job)
	g.leased, g.quarantineSince, g.quarantineUntil = true, since, until
	jobGaugesMu.Unlock()
	quarantineEntries.Add(ctx, 1, metric.WithAttributes(attribute.String("job", job), attribute.String("reason", reason)))
}

// RecordQuarantineUntil moves the end of job's current quarantine without
// counting an entry (zero: it ended); leased marks the job LEASED, whose
// quarantine gauges are exported.
func RecordQuarantineUntil(_ context.Context, job string, until time.Time) {
	jobGaugesMu.Lock()
	g := gaugeOf(job)
	g.leased, g.quarantineUntil = true, until
	if until.IsZero() {
		g.quarantineSince = time.Time{}
	}
	jobGaugesMu.Unlock()
}

// RecordStep records the outcome of one step of job's loop, ended at at:
// progress (StepProgress) moves the progress age's origin, and anything but
// a decision counts as a skipped step.
func RecordStep(ctx context.Context, job, outcome string, at time.Time) {
	if StepProgress(outcome) {
		jobGaugesMu.Lock()
		g := gaugeOf(job)
		g.leading, g.progressAt = true, at
		jobGaugesMu.Unlock()
	}
	if outcome != StepPublished && outcome != StepUnchanged {
		stepsSkipped.Add(ctx, 1, metric.WithAttributes(attribute.String("job", job), attribute.String("reason", outcome)))
	}
}

// RecordLeaseLoss counts one lease job's leader lost, by reason.
func RecordLeaseLoss(ctx context.Context, job, reason string) {
	leaseLosses.Add(ctx, 1, metric.WithAttributes(attribute.String("job", job), attribute.String("reason", reason)))
}

// RecordLeaseRenewal records how long one job lease renewal took and whether
// it reached the database (a renewal refused because another replica holds
// the lease is "ok": the database answered).
func RecordLeaseRenewal(ctx context.Context, seconds float64, err error) {
	outcome := "ok"
	if err != nil {
		outcome = "failed"
	}
	leaseRenewalDuration.Record(ctx, seconds, metric.WithAttributes(attribute.String("outcome", outcome)))
}
