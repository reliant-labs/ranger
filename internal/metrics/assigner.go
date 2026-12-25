package metrics

import (
	"context"
	"sync"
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
	StepAwaitingMin  = "awaiting_min_tasks"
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
	return outcome == StepPublished || outcome == StepUnchanged || outcome == StepNoEligible || outcome == StepAwaitingMin
}

// StepSkipReasons is every outcome that is not a decision.
var StepSkipReasons = []string{
	StepInvalidSpec, StepStoreError, StepMembership, StepNoEligible, StepAwaitingMin, StepLoadSource, StepBalancer,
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
	minTasksTimeouts = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_assigner_min_tasks_timeouts",
		Unit:        "{assignment}",
		Description: "Waits for min_tasks that ran out, so a job's first assignment went ahead with fewer tasks: the application started fewer tasks than it declares, or slower than it allows for.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.9.0",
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
	metrics.Default().Int64ObservableGauge(metrics.Spec{
		Name:        "ranger_assigner_stalled",
		Unit:        "{job}",
		Description: "1 while this replica's leader of the job considers its loop stalled: no decision (see ranger_assigner_progress_age) for longer than the job's stall threshold, max(1m, 3 x membership_poll_interval, and for a LEASED job 3 x its lease gap). 0 otherwise. The leader logs `job stalled` when it turns 1. Alert on this rather than on a fixed progress age.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.8.0",
	}, func(_ context.Context, o metric.Int64Observer) error {
		jobGaugesMu.Lock()
		defer jobGaugesMu.Unlock()
		for job, g := range jobGauges {
			if !g.leading {
				continue
			}
			v := int64(0)
			if g.stalled {
				v = 1
			}
			o.Observe(v, jobLabel(job))
		}
		return nil
	})
	metrics.Default().Int64ObservableGauge(metrics.Spec{
		Name:        "ranger_assigner_recent_lease_losses",
		Unit:        "{loss}",
		Description: "Job leases this replica lost (any reason of ranger_assigner_lease_losses, epoch_changed included) within the last 10 x ranger.lease_ttl: what the leader's `job leadership is flapping` warning counts (it warns at 2). Kept after the replica stops leading the job. Sum it over replicas to alert on flapping leadership.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.8.0",
	}, func(_ context.Context, o metric.Int64Observer) error {
		now := clock()
		recentLossesMu.Lock()
		defer recentLossesMu.Unlock()
		for job, lw := range recentLosses {
			n := int64(0)
			for _, t := range lw.at {
				if now.Sub(t) < lw.window {
					n++
				}
			}
			if lw.expired(now) {
				delete(recentLosses, job)
				continue
			}
			o.Observe(n, jobLabel(job))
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
	g.leading, g.progressAt, g.stalled = true, since, false
	g.quarantineSince, g.quarantineUntil = time.Time{}, time.Time{}
	jobGaugesMu.Unlock()
}

// RecordQuarantine counts one quarantine entry (or restart) of job's leader
// for reason, and sets the quarantine gauges: quarantined since since (the
// start of the unbroken quarantine) until until.
func RecordQuarantine(ctx context.Context, job, reason string, since, until time.Time) {
	jobGaugesMu.Lock()
	if g := leadingGauge(job); g != nil {
		g.leased, g.quarantineSince, g.quarantineUntil = true, since, until
	}
	jobGaugesMu.Unlock()
	quarantineEntries.Add(ctx, 1, metric.WithAttributes(attribute.String("job", job), attribute.String("reason", reason)))
}

// RecordQuarantineUntil moves the end of job's current quarantine without
// counting an entry (zero: it ended); leased marks the job LEASED, whose
// quarantine gauges are exported.
func RecordQuarantineUntil(_ context.Context, job string, until time.Time) {
	jobGaugesMu.Lock()
	if g := leadingGauge(job); g != nil {
		g.leased, g.quarantineUntil = true, until
		if until.IsZero() {
			g.quarantineSince = time.Time{}
		}
	}
	jobGaugesMu.Unlock()
}

// RecordStalled records whether job's leader considers its loop stalled
// (no decision for longer than the job's stall threshold).
func RecordStalled(_ context.Context, job string, stalled bool) {
	jobGaugesMu.Lock()
	if g := leadingGauge(job); g != nil {
		g.stalled = stalled
	}
	jobGaugesMu.Unlock()
}

// leadingGauge is job's gauge entry while this replica leads it (since
// RecordLeading, until ForgetJob), else nil: the loop gauges never recreate
// a series for a job this replica stopped leading. Callers hold jobGaugesMu.
func leadingGauge(job string) *jobGauge {
	if g := jobGauges[job]; g != nil && g.leading {
		return g
	}
	return nil
}

// RecordRecentLeaseLosses records when this replica lost job's lease within
// the last window (the flapping detector's view); the gauge counts those
// still within window at collection time.
func RecordRecentLeaseLosses(_ context.Context, job string, losses []time.Time, window time.Duration) {
	now := clock()
	recentLossesMu.Lock()
	recentLosses[job] = lossWindow{at: append([]time.Time(nil), losses...), window: window}
	for j, lw := range recentLosses { // prune here too: collection may never run
		if lw.expired(now) {
			delete(recentLosses, j)
		}
	}
	recentLossesMu.Unlock()
}

// expired reports whether the entry is past being exported: twice its
// window after its last loss.
func (lw lossWindow) expired(now time.Time) bool {
	return len(lw.at) == 0 || now.Sub(lw.at[len(lw.at)-1]) >= 2*lw.window
}

// lossWindow is one job's recent lease losses on this replica.
type lossWindow struct {
	at     []time.Time
	window time.Duration
}

// The recent losses outlive the runner that lost the lease (ForgetJob does
// not drop them): flapping is about the job, across its runners. An entry
// is exported (0 once every loss aged out) until twice its window after its
// last loss, so a query over a recent interval sees it fall to 0.
var (
	recentLossesMu sync.Mutex
	recentLosses   = map[string]lossWindow{}
)

// RecordStep records the outcome of one step of job's loop, ended at at:
// progress (StepProgress) moves the progress age's origin, and anything but
// a decision counts as a skipped step.
func RecordStep(ctx context.Context, job, outcome string, at time.Time) {
	if StepProgress(outcome) {
		jobGaugesMu.Lock()
		if g := leadingGauge(job); g != nil {
			g.progressAt = at
		}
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

// RecordMinTasksTimeout counts a wait for the job's min_tasks that ran out.
func RecordMinTasksTimeout(ctx context.Context, job string) {
	minTasksTimeouts.Add(ctx, 1, metric.WithAttributes(attribute.String("job", job)))
}
