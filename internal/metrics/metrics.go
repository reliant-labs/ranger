// yours: scaffolded once, never touched again — forge will not overwrite this file
// Your metrics, DECLARED: name, type, UCUM unit, description and the attribute keys each may carry.
// An undeclared attribute panics in development and is dropped elsewhere, so a stray user id never
// becomes a series per user. Add one by copying recordsCreated and exposing a function that names
// what happened. The declarations are the schema (`forge obs metrics declared`). Depth: `observability`.
package metrics

import (
	"context"
	"errors"
	"sync"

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
		Description: "Panics recovered in a job's balancer, its result check or its load source. The job's step is skipped and the previous assignment stands; the process keeps running.",
		Attributes:  []metrics.Attribute{{Key: "component", Values: []string{"balancer", "check_result", "load_source"}}},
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
}

var (
	jobGaugesMu sync.Mutex
	jobGauges   = map[string]*jobGauge{}
)

func init() {
	for _, s := range []metrics.Spec{assignmentGenerationSpec, assignmentImbalanceSpec, assignmentKeyChurnSpec,
		assignmentRangesSpec, assignmentBytesSpec, liveTasksSpec, handoffsInFlightSpec} {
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
	if err := errors.Join(err1, err2, err3, err4, err5, err6, err7); err != nil {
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
		}
		return nil
	}, gen, imb, churn, ranges, size, live, inflight); err != nil {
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

// RecordHandoffsInFlight records how many replicas of a LEASED job's latest
// assignment are pending or revoking.
func RecordHandoffsInFlight(_ context.Context, job string, n int) {
	jobGaugesMu.Lock()
	g := gaugeOf(job)
	g.inFlight, g.hasInFlight = int64(n), true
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
