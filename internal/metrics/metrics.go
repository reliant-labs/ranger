// Package metrics declares Ranger's metrics: name, type, UCUM unit,
// description and the attribute keys each may carry. An undeclared attribute
// panics in development and is dropped elsewhere, so an unbounded value never
// becomes a series of its own. The declarations are the schema `ranger
// metrics schema` prints.
package metrics

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/reliant-labs/forge/pkg/observe/metrics"
)

// recordsCreated is the example: how many records a Create rpc has stored, per
// entity and outcome. The scaffolded CRUD Create handlers call RecordCreated.
// Rename it, retire it or keep it.
var recordsCreated = metrics.Default().Int64Counter(metrics.Spec{
	Name:        "records_created",
	Unit:        "{record}",
	Description: "Records created through a Create rpc, by entity and outcome.",
	Attributes: []metrics.Attribute{
		// entity is bounded by the number of entities in the schema, which is
		// why it lists no values; outcome is a closed set.
		{Key: "entity"},
		{Key: "outcome", Values: []string{"ok", "failed"}},
	},
	Stability: metrics.Experimental,
	Since:     "v0.1.0",
})

// RecordCreated counts one Create call for entity. A nil err is an "ok".
func RecordCreated(ctx context.Context, entity string, err error) {
	outcome := "ok"
	if err != nil {
		outcome = "failed"
	}
	recordsCreated.Add(ctx, 1, metric.WithAttributes(
		attribute.String("entity", entity),
		attribute.String("outcome", outcome),
	))
}

// ── Ranger control plane ────────────────────────────────────────────────
//
// The paper's own evaluation metrics (imbalance, churn, ranges per task,
// propagation), so Ranger can be checked against Slicer's numbers. "job" is
// "<namespace>/<name>", bounded by the number of jobs; "reason" and "outcome"
// are closed sets.

// Reasons a generation is published (AssignmentStats.reason).
var publishReasons = []string{"bootstrap", "membership", "rebalance", "requested", "resync", "handoff"}

var (
	jobAttr    = metrics.Attribute{Key: "job"}
	reasonAttr = metrics.Attribute{Key: "reason", Values: publishReasons}

	// The per-job gauges are observable (read from jobGauges at collection
	// time) rather than synchronous, so a job this replica stops leading —
	// handed off, or deleted — disappears from its series instead of
	// reporting its last value forever. forge's registry only creates
	// synchronous instruments, so these are created on the OpenTelemetry
	// meter directly and Described into the registry to keep the schema
	// complete.
	assignmentGenerationSpec = metrics.Spec{
		Name:        "ranger_assignment_generation",
		Type:        metrics.Gauge,
		Unit:        "{generation}",
		Description: "Latest assignment generation this replica published for a job it leads.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.1.0",
	}
	assignmentImbalanceSpec = metrics.Spec{
		Name:        "ranger_assignment_imbalance",
		Type:        metrics.Gauge,
		Unit:        "1",
		Description: "max/mean task utilization of a job's latest published assignment, under the load its balancer saw (1 is perfect).",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.1.0",
	}
	measuredImbalanceSpec = metrics.Spec{
		Name:        "ranger_measured_imbalance",
		Type:        metrics.Gauge,
		Unit:        "1",
		Description: "max/mean of the load each task of a job reported serving (over its capacity) in the last load window the leader read: what tasks actually served, where ranger_assignment_imbalance is the balancer's projection. Persistently above it means a replicated range's requests are not spread over its replicas (an older router, hot_picker rendezvous, a custom picker). Absent when the load source cannot attribute load to tasks (router, none).",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.7.0",
	}
	assignmentKeyChurnSpec = metrics.Spec{
		Name:        "ranger_assignment_key_churn",
		Type:        metrics.Gauge,
		Unit:        "1",
		Description: "Fraction of the key space whose owners changed in a job's latest published generation.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.1.0",
	}
	assignmentRangesSpec = metrics.Spec{
		Name:        "ranger_assignment_ranges",
		Type:        metrics.Gauge,
		Unit:        "{range}",
		Description: "Ranges in a job's latest published assignment.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.1.0",
	}
	assignmentBytesSpec = metrics.Spec{
		Name:        "ranger_assignment_bytes",
		Type:        metrics.Gauge,
		Unit:        "By",
		Description: "Encoded size of a job's latest published assignment; compare with ranger.max_assignment_bytes.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.1.0",
	}
	handoffsInFlightSpec = metrics.Spec{
		Name:        "ranger_handoffs_in_flight",
		Type:        metrics.Gauge,
		Unit:        "{replica}",
		Description: "Replicas of a LEASED job's latest published assignment that are PENDING or REVOKING: a two-phase move in progress. Load rebalancing waits while it is above zero.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.2.0",
	}
	membershipSyncAgeSpec = metrics.Spec{
		Name:        "ranger_membership_source_last_sync_age",
		Type:        metrics.Gauge,
		Unit:        "s",
		Description: "Kubernetes membership: seconds since the API server last answered the watch of a led job's Service (a list, a watch opening or any event, bookmarks included), as of the leader's last check. A healthy quiet watch stays within a few minutes; a growing value means the job runs on its last known members.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.4.0",
	}
	liveTasksSpec = metrics.Spec{
		Name:        "ranger_live_tasks",
		Type:        metrics.Gauge,
		Unit:        "{task}",
		Description: "Tasks of a led job eligible for ranges (heartbeating within task_ttl and not draining), as of the leader's last check.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.1.0",
	}

	componentPanics = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_component_panics",
		Unit:        "{panic}",
		Description: "Panics recovered in a job's balancer, its result check or its load source (the job's step is skipped and the previous assignment stands), or in one RangerJob reconcile of ranger operator (retried with backoff). The process keeps running.",
		Attributes:  []metrics.Attribute{{Key: "component", Values: []string{"balancer", "check_result", "load_source", "operator"}}},
		Since:       "v0.1.0",
	})
	assignmentsOversize = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_assignments_oversize",
		Unit:        "{generation}",
		Description: "Assignments not published because their encoded size exceeded ranger.max_assignment_bytes; the previous generation stands. Alert on any.",
		Since:       "v0.1.0",
	})
	publishesDeferred = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_publishes_deferred",
		Unit:        "{generation}",
		Description: "Generations that changed only the task table and were deferred by ranger.min_membership_publish_interval.",
		Since:       "v0.1.0",
	})
	heartbeatsSuperseded = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_heartbeats_superseded",
		Unit:        "{heartbeat}",
		Description: "Heartbeats refused because a newer incarnation of the same task id is registered (a zombie or duplicated process).",
		Since:       "v0.1.0",
	})
	loadReportsReceived = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_load_reports_received",
		Unit:        "{report}",
		Description: "Load reports accepted from reporters, by source: \"rangelet\" (carried by a task heartbeat) or \"router\" (LoadService.ReportLoad).",
		Attributes:  []metrics.Attribute{{Key: "source", Values: []string{"rangelet", "router"}}},
		Since:       "v0.2.0",
	})
	watchesRefused = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_watches_refused",
		Unit:        "{stream}",
		Description: "WatchAssignment streams refused because the caller already holds ranger.max_watches_per_principal on this replica.",
		Since:       "v0.1.0",
	})
	assignmentsPublished = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_assignments_published",
		Unit:        "{generation}",
		Description: "Assignment generations published, by why they were produced.",
		Attributes:  []metrics.Attribute{reasonAttr},
		Since:       "v0.1.0",
	})
	leaseFenced = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_lease_fenced",
		Unit:        "{event}",
		Description: "Publishes refused because this replica's lease was no longer current; it stops leading the job.",
		Since:       "v0.1.0",
	})
	balancerErrors = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_balancer_errors",
		Unit:        "{error}",
		Description: "Balancer runs that failed or produced an assignment that failed validation (nothing was published).",
		Attributes:  []metrics.Attribute{{Key: "balancer"}},
		Since:       "v0.1.0",
	})
	balanceDuration = metrics.Default().Float64Histogram(metrics.Spec{
		Name:        "ranger_balance_duration",
		Unit:        "s",
		Description: "Wall time of one balancer run.",
		Attributes:  []metrics.Attribute{{Key: "balancer"}},
		Since:       "v0.1.0",
	})
	loadSourceErrors = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_load_source_errors",
		Unit:        "{error}",
		Description: "Load source queries that failed.",
		Attributes:  []metrics.Attribute{{Key: "source"}},
		Since:       "v0.1.0",
	})
	jobsLed = metrics.Default().Int64UpDownCounter(metrics.Spec{
		Name:        "ranger_jobs_led",
		Unit:        "{job}",
		Description: "Jobs whose lease this replica holds.",
		Since:       "v0.1.0",
	})
	handoffDuration = metrics.Default().Float64Histogram(metrics.Spec{
		Name:        "ranger_handoff_duration",
		Unit:        "s",
		Description: "LEASED jobs: time from the generation that started a two-phase move to the one that completed it, by how the leaving replicas were released (ack: they acknowledged; expiry: their leases ran out; dead: they stopped heartbeating).",
		Attributes:  []metrics.Attribute{{Key: "released_by", Values: []string{"ack", "expiry", "dead"}}},
		Since:       "v0.2.0",
	})
	leasePublishStale = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_lease_publish_stale",
		Unit:        "{generation}",
		Description: "LEASED publishes refused because a task they dropped as dead had heartbeated since; the leader recomputes at once.",
		Since:       "v0.2.0",
	})
	membershipSourceErrors = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_membership_source_errors",
		Unit:        "{error}",
		Description: "Failures of an external membership source: a failed list or watch of a Kubernetes Service's EndpointSlices, a sync of its members into the job's tasks, or a job whose source cannot be read. The job keeps its last known members (fail static).",
		Attributes:  []metrics.Attribute{{Key: "source", Values: []string{"kubernetes"}}},
		Since:       "v0.4.0",
	})
	membershipGuardHolds = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_membership_guard_holds",
		Unit:        "{task}",
		Description: "Members kept for one task_ttl by the mass-eviction guard: more than half of a Kubernetes job's ACTIVE members vanished at once without draining first (a selector typo, a fleet-wide readiness failure). Alert on any.",
		Since:       "v0.4.0",
	})
	bootstrapKeyUnusable = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_bootstrap_admin_key_unusable",
		Unit:        "{start}",
		Description: "Server starts whose bootstrap admin key is revoked or expired: whatever still holds that key is being refused.",
		Since:       "v0.9.0",
	})
	distributorWatchers = metrics.Default().Int64UpDownCounter(metrics.Spec{
		Name:        "ranger_distributor_watchers",
		Unit:        "{stream}",
		Description: "Open assignment watch streams served by this replica.",
		Since:       "v0.1.0",
	})
)

// AssignmentStats is what RecordPublished reports about a generation.
type AssignmentStats struct {
	Generation uint64
	Imbalance  float64
	KeyChurn   float64
	Ranges     int
	// Bytes is the encoded size of the assignment.
	Bytes  int
	Reason string
}

// jobGauge is the last observed state of one led job.
type jobGauge struct {
	published bool
	st        AssignmentStats
	liveTasks int64
	hasLive   bool
	// inFlight is the replicas in flight of a LEASED job (hasInFlight: one
	// has been recorded).
	inFlight    int64
	hasInFlight bool
	// syncAge is a Kubernetes job's watch age in seconds (hasSyncAge: one
	// has been recorded).
	syncAge    float64
	hasSyncAge bool
	// measured is the job's measured imbalance (hasMeasured: the last load
	// read could attribute load to tasks).
	measured    float64
	hasMeasured bool
	// The assigner loop gauges (assigner.go). leading: this replica leads
	// the job; progressAt is when its leader last decided. leased: the job
	// is LEASED, so it has quarantine gauges: quarantined from
	// quarantineSince until quarantineUntil.
	leading                          bool
	stalled                          bool
	progressAt                       time.Time
	leased                           bool
	quarantineSince, quarantineUntil time.Time
}

var (
	jobGaugesMu sync.Mutex
	jobGauges   = map[string]*jobGauge{}
)

func init() {
	for _, s := range []metrics.Spec{assignmentGenerationSpec, assignmentImbalanceSpec, assignmentKeyChurnSpec,
		assignmentRangesSpec, assignmentBytesSpec, liveTasksSpec, handoffsInFlightSpec, membershipSyncAgeSpec, measuredImbalanceSpec} {
		if err := metrics.Default().Describe(s); err != nil {
			panic(err)
		}
	}
	meter := otel.Meter("github.com/reliant-labs/ranger/internal/metrics")
	gen, err1 := meter.Int64ObservableGauge(assignmentGenerationSpec.Name,
		metric.WithUnit(assignmentGenerationSpec.Unit), metric.WithDescription(assignmentGenerationSpec.Description))
	imb, err2 := meter.Float64ObservableGauge(assignmentImbalanceSpec.Name,
		metric.WithUnit(assignmentImbalanceSpec.Unit), metric.WithDescription(assignmentImbalanceSpec.Description))
	churn, err3 := meter.Float64ObservableGauge(assignmentKeyChurnSpec.Name,
		metric.WithUnit(assignmentKeyChurnSpec.Unit), metric.WithDescription(assignmentKeyChurnSpec.Description))
	ranges, err4 := meter.Int64ObservableGauge(assignmentRangesSpec.Name,
		metric.WithUnit(assignmentRangesSpec.Unit), metric.WithDescription(assignmentRangesSpec.Description))
	size, err5 := meter.Int64ObservableGauge(assignmentBytesSpec.Name,
		metric.WithUnit(assignmentBytesSpec.Unit), metric.WithDescription(assignmentBytesSpec.Description))
	live, err6 := meter.Int64ObservableGauge(liveTasksSpec.Name,
		metric.WithUnit(liveTasksSpec.Unit), metric.WithDescription(liveTasksSpec.Description))
	inflight, err7 := meter.Int64ObservableGauge(handoffsInFlightSpec.Name,
		metric.WithUnit(handoffsInFlightSpec.Unit), metric.WithDescription(handoffsInFlightSpec.Description))
	syncAge, err8 := meter.Float64ObservableGauge(membershipSyncAgeSpec.Name,
		metric.WithUnit(membershipSyncAgeSpec.Unit), metric.WithDescription(membershipSyncAgeSpec.Description))
	measured, err9 := meter.Float64ObservableGauge(measuredImbalanceSpec.Name,
		metric.WithUnit(measuredImbalanceSpec.Unit), metric.WithDescription(measuredImbalanceSpec.Description))
	if err := errors.Join(err1, err2, err3, err4, err5, err6, err7, err8, err9); err != nil {
		panic(err)
	}
	if _, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		jobGaugesMu.Lock()
		defer jobGaugesMu.Unlock()
		for job, g := range jobGauges {
			j := metric.WithAttributes(attribute.String("job", job))
			if g.published {
				o.ObserveInt64(gen, int64(g.st.Generation), j) //nolint:gosec // generations stay far below 2^63
				o.ObserveFloat64(imb, g.st.Imbalance, j)
				o.ObserveFloat64(churn, g.st.KeyChurn, j)
				o.ObserveInt64(ranges, int64(g.st.Ranges), j)
				o.ObserveInt64(size, int64(g.st.Bytes), j)
			}
			if g.hasLive {
				o.ObserveInt64(live, g.liveTasks, j)
			}
			if g.hasInFlight {
				o.ObserveInt64(inflight, g.inFlight, j)
			}
			if g.hasSyncAge {
				o.ObserveFloat64(syncAge, g.syncAge, j)
			}
			if g.hasMeasured {
				o.ObserveFloat64(measured, g.measured, j)
			}
		}
		return nil
	}, gen, imb, churn, ranges, size, live, inflight, syncAge, measured); err != nil {
		panic(err)
	}
}

func gaugeOf(job string) *jobGauge {
	g := jobGauges[job]
	if g == nil {
		g = &jobGauge{}
		jobGauges[job] = g
	}
	return g
}

// RecordPublished records that this replica published a generation of job.
func RecordPublished(ctx context.Context, job string, st AssignmentStats) {
	jobGaugesMu.Lock()
	g := gaugeOf(job)
	g.published, g.st = true, st
	jobGaugesMu.Unlock()
	assignmentsPublished.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", st.Reason)))
}

// RecordLiveTasks records how many tasks of job are eligible for ranges.
func RecordLiveTasks(_ context.Context, job string, n int) {
	jobGaugesMu.Lock()
	g := gaugeOf(job)
	g.liveTasks, g.hasLive = int64(n), true
	jobGaugesMu.Unlock()
}

// RecordMembershipSyncAge records how long ago the API server last answered
// the watch of a Kubernetes job's Service.
func RecordMembershipSyncAge(_ context.Context, job string, seconds float64) {
	jobGaugesMu.Lock()
	g := gaugeOf(job)
	g.syncAge, g.hasSyncAge = seconds, true
	jobGaugesMu.Unlock()
}

// RecordMembershipSourceError counts one failure of the named external
// membership source ("kubernetes").
func RecordMembershipSourceError(ctx context.Context, source string) {
	membershipSourceErrors.Add(ctx, 1, metric.WithAttributes(attribute.String("source", source)))
}

// RecordMembershipGuardHolds counts n members held by the mass-eviction
// guard.
func RecordMembershipGuardHolds(ctx context.Context, n int) {
	membershipGuardHolds.Add(ctx, int64(n))
}

// RecordBootstrapKeyUnusable counts a start whose bootstrap admin key does not
// work any more.
func RecordBootstrapKeyUnusable(ctx context.Context) {
	bootstrapKeyUnusable.Add(ctx, 1)
}

// RecordHandoffsInFlight records how many replicas of a LEASED job's latest
// assignment are pending or revoking.
func RecordHandoffsInFlight(_ context.Context, job string, n int) {
	jobGaugesMu.Lock()
	g := gaugeOf(job)
	g.inFlight, g.hasInFlight = int64(n), true
	jobGaugesMu.Unlock()
}

// RecordMeasuredImbalance records job's measured imbalance from the load it
// just read; ok false (the load could not be attributed to tasks) withdraws
// the gauge.
func RecordMeasuredImbalance(_ context.Context, job string, v float64, ok bool) {
	jobGaugesMu.Lock()
	g := gaugeOf(job)
	g.measured, g.hasMeasured = v, ok
	jobGaugesMu.Unlock()
}

// RecordHandoff records one completed two-phase move of a LEASED job and how
// its leaving replicas were released: "ack", "expiry" or "dead".
func RecordHandoff(ctx context.Context, seconds float64, releasedBy string) {
	handoffDuration.Record(ctx, seconds, metric.WithAttributes(attribute.String("released_by", releasedBy)))
}

// RecordLeasePublishStale counts one LEASED publish refused by the dead
// re-check.
func RecordLeasePublishStale(ctx context.Context) { leasePublishStale.Add(ctx, 1) }

// ForgetJob drops job's per-job gauges: this replica no longer leads it, so
// it must stop reporting the job's last values (the new leader reports its
// own).
func ForgetJob(job string) {
	jobGaugesMu.Lock()
	delete(jobGauges, job)
	jobGaugesMu.Unlock()
}

// RecordPanic counts one recovered panic in a job's component: "balancer",
// "check_result" or "load_source".
func RecordPanic(ctx context.Context, component string) {
	componentPanics.Add(ctx, 1, metric.WithAttributes(attribute.String("component", component)))
}

// RecordOversize counts one assignment refused for exceeding the size budget.
func RecordOversize(ctx context.Context) { assignmentsOversize.Add(ctx, 1) }

// RecordPublishDeferred counts one task-table-only generation deferred by
// the minimum publish interval.
func RecordPublishDeferred(ctx context.Context) { publishesDeferred.Add(ctx, 1) }

// RecordSuperseded counts one heartbeat refused as superseded.
func RecordSuperseded(ctx context.Context) { heartbeatsSuperseded.Add(ctx, 1) }

// RecordLoadReport counts one accepted load report; source is "rangelet" or
// "router", or "ignored" for a router report of a job whose load source does
// not read them (acknowledged, not stored).
func RecordLoadReport(ctx context.Context, source string) {
	loadReportsReceived.Add(ctx, 1, metric.WithAttributes(attribute.String("source", source)))
}

// RecordWatchRefused counts one watch refused by the per-principal cap.
func RecordWatchRefused(ctx context.Context) { watchesRefused.Add(ctx, 1) }

// RecordFenced counts one publish refused because the lease moved on.
func RecordFenced(ctx context.Context) { leaseFenced.Add(ctx, 1) }

// RecordBalance records one balancer run of the named balancer and whether
// it failed.
func RecordBalance(ctx context.Context, balancerName string, seconds float64, err error) {
	b := metric.WithAttributes(attribute.String("balancer", balancerName))
	balanceDuration.Record(ctx, seconds, b)
	if err != nil {
		balancerErrors.Add(ctx, 1, b)
	}
}

// RecordLoadSourceError counts one failed query of the named load source.
func RecordLoadSourceError(ctx context.Context, source string) {
	loadSourceErrors.Add(ctx, 1, metric.WithAttributes(attribute.String("source", source)))
}

// AddJobsLed moves the led-jobs gauge by delta (+1 on acquiring, -1 on losing).
func AddJobsLed(ctx context.Context, delta int64) { jobsLed.Add(ctx, delta) }

// AddWatchers moves the open-watchers gauge by delta.
func AddWatchers(ctx context.Context, delta int64) { distributorWatchers.Add(ctx, delta) }
