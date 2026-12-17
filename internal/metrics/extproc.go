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

// ── ranger extproc (Envoy endpoint picker) ──────────────────────────────
//
// These are recorded once per proxied request, so they are created on the
// OpenTelemetry meter directly with attribute sets built once per (job,
// outcome, reason) — the registry's per-call attribute guard costs more than
// the rest of the request path — and Described into the registry so the
// schema stays complete. Every attribute is bounded: job by the route table,
// outcome and reason by the closed sets below.

// Extproc outcomes: what the picker told Envoy.
const (
	// ExtprocRouted named a destination.
	ExtprocRouted = "routed"
	// ExtprocFallback named none; Envoy's fallback load balancer picked.
	ExtprocFallback = "fallback"
	// ExtprocRejected answered 503.
	ExtprocRejected = "rejected"
	// ExtprocPassthrough matched no route; Ranger left the request alone.
	ExtprocPassthrough = "passthrough"
)

// ExtprocReasons is every reason a request was not simply routed.
var ExtprocReasons = []string{"none", "missing_key", "no_assignment", "unresolvable", "subset", "empty_subset", "no_route", "unknown_route", "forbidden"}

// ExtprocIdentityRefusals is every reason a caller identity is not accepted.
var ExtprocIdentityRefusals = []string{"no_header", "invalid_header", "non_loopback_peer", "invalid_certificate"}

var (
	extprocRequestsSpec = metrics.Spec{
		Name:        "ranger_extproc_requests",
		Type:        metrics.Counter,
		Unit:        "{request}",
		Description: "Requests the Envoy ext_proc picker decided, by job, outcome (routed, fallback, rejected, passthrough) and, when not routed, why.",
		Attributes: []metrics.Attribute{jobAttr,
			{Key: "outcome", Values: []string{ExtprocRouted, ExtprocFallback, ExtprocRejected, ExtprocPassthrough}},
			{Key: "reason", Values: ExtprocReasons}},
		Since: "v0.2.0",
	}
	extprocDurationSpec = metrics.Spec{
		Name:        "ranger_extproc_decision_duration",
		Type:        metrics.Histogram,
		Unit:        "s",
		Description: "Time the ext_proc picker spends deciding one request's destination, in process (excludes the gRPC hop from Envoy).",
		Attributes:  []metrics.Attribute{jobAttr},
		Buckets:     []float64{1e-6, 2.5e-6, 5e-6, 1e-5, 2.5e-5, 5e-5, 1e-4, 2.5e-4, 1e-3, 1e-2},
		Since:       "v0.2.0",
	}
	extprocStreamsSpec = metrics.Spec{
		Name:        "ranger_extproc_streams",
		Type:        metrics.UpDownCounter,
		Unit:        "{stream}",
		Description: "Open ext_proc streams from Envoy (one per in-flight HTTP request).",
		Since:       "v0.2.0",
	}

	extprocJobsWaitingSpec = metrics.Spec{
		Name:        "ranger_extproc_jobs_waiting",
		Type:        metrics.Gauge,
		Unit:        "{job}",
		Description: "1 for each configured job ranger extproc has no assignment for yet (its routes fall back); 0 once it has one. Alert on any job stuck at 1.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.2.0",
	}

	extprocIdentityRefusedSpec = metrics.Spec{
		Name:        "ranger_extproc_caller_identity_refused",
		Type:        metrics.Counter,
		Unit:        "{stream}",
		Description: "ext_proc streams whose caller identity was not accepted under --caller-identity, by why: no_header, invalid_header, non_loopback_peer (a forwarded-client-cert from a connection that did not come through extproc's own sidecar), invalid_certificate. Such a caller may use only routes without allowed_callers.",
		Attributes:  []metrics.Attribute{{Key: "reason", Values: ExtprocIdentityRefusals}},
		Since:       "v0.6.0",
	}

	extprocHotRoutesSpec = metrics.Spec{
		Name:        "ranger_extproc_hot_routes",
		Type:        metrics.Counter,
		Unit:        "{request}",
		Description: "Requests routed to a replica chosen by the job's hot_picker, because Ranger had load-replicated the key's range (more routable replicas than the assignment's min_replicas). A subset of ranger_extproc_requests{outcome=\"routed\"}.",
		Attributes:  []metrics.Attribute{jobAttr},
		Since:       "v0.7.0",
	}

	extprocWaitingMu sync.Mutex
	extprocWaiting   = map[string]bool{}

	extprocRequests metric.Int64Counter
	extprocDuration metric.Float64Histogram
	extprocStreams  metric.Int64UpDownCounter
	extprocRefused  metric.Int64Counter
	extprocHot      metric.Int64Counter
	refusedSets     = map[string]metric.MeasurementOption{}
)

func init() {
	for _, s := range []metrics.Spec{extprocRequestsSpec, extprocDurationSpec, extprocStreamsSpec, extprocJobsWaitingSpec, extprocIdentityRefusedSpec, extprocHotRoutesSpec} {
		if err := metrics.Default().Describe(s); err != nil {
			panic(err)
		}
	}
	meter := otel.Meter("github.com/reliant-labs/ranger/internal/metrics")
	var err1, err2, err3 error
	extprocRequests, err1 = meter.Int64Counter(extprocRequestsSpec.Name,
		metric.WithUnit(extprocRequestsSpec.Unit), metric.WithDescription(extprocRequestsSpec.Description))
	extprocDuration, err2 = meter.Float64Histogram(extprocDurationSpec.Name,
		metric.WithUnit(extprocDurationSpec.Unit), metric.WithDescription(extprocDurationSpec.Description),
		metric.WithExplicitBucketBoundaries(extprocDurationSpec.Buckets...))
	extprocStreams, err3 = meter.Int64UpDownCounter(extprocStreamsSpec.Name,
		metric.WithUnit(extprocStreamsSpec.Unit), metric.WithDescription(extprocStreamsSpec.Description))
	waiting, err4 := meter.Int64ObservableGauge(extprocJobsWaitingSpec.Name,
		metric.WithUnit(extprocJobsWaitingSpec.Unit), metric.WithDescription(extprocJobsWaitingSpec.Description))
	var err5 error
	extprocRefused, err5 = meter.Int64Counter(extprocIdentityRefusedSpec.Name,
		metric.WithUnit(extprocIdentityRefusedSpec.Unit), metric.WithDescription(extprocIdentityRefusedSpec.Description))
	var err6 error
	extprocHot, err6 = meter.Int64Counter(extprocHotRoutesSpec.Name,
		metric.WithUnit(extprocHotRoutesSpec.Unit), metric.WithDescription(extprocHotRoutesSpec.Description))
	for _, r := range ExtprocIdentityRefusals {
		refusedSets[r] = metric.WithAttributeSet(attribute.NewSet(attribute.String("reason", r)))
	}
	if err := errors.Join(err1, err2, err3, err4, err5, err6); err != nil {
		panic(err)
	}
	if _, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		extprocWaitingMu.Lock()
		defer extprocWaitingMu.Unlock()
		for job, w := range extprocWaiting {
			v := int64(0)
			if w {
				v = 1
			}
			o.ObserveInt64(waiting, v, metric.WithAttributes(attribute.String("job", job)))
		}
		return nil
	}, waiting); err != nil {
		panic(err)
	}
}

// SetExtprocJobWaiting records whether ranger extproc is still waiting for
// job's first assignment.
func SetExtprocJobWaiting(job string, waiting bool) {
	extprocWaitingMu.Lock()
	extprocWaiting[job] = waiting
	extprocWaitingMu.Unlock()
}

// ExtprocOutcome is a precomputed (job, outcome, reason) attribute set.
type ExtprocOutcome struct{ set metric.MeasurementOption }

// NewExtprocOutcome builds the attributes of one outcome of one job. Build
// them once (per route) and reuse them per request.
func NewExtprocOutcome(job, outcome, reason string) ExtprocOutcome {
	return ExtprocOutcome{set: metric.WithAttributeSet(attribute.NewSet(
		attribute.String("job", job), attribute.String("outcome", outcome), attribute.String("reason", reason)))}
}

// ExtprocJob is a precomputed job attribute set for the decision histogram.
type ExtprocJob struct{ set metric.MeasurementOption }

// NewExtprocJob builds the job attribute set.
func NewExtprocJob(job string) ExtprocJob {
	return ExtprocJob{set: metric.WithAttributeSet(attribute.NewSet(attribute.String("job", job)))}
}

// RecordExtprocDecision counts one decided request and the in-process time
// it took.
func RecordExtprocDecision(ctx context.Context, o ExtprocOutcome, j ExtprocJob, seconds float64) {
	if o.set != nil {
		extprocRequests.Add(ctx, 1, o.set)
	}
	if j.set != nil {
		extprocDuration.Record(ctx, seconds, j.set)
	}
}

// RecordExtprocHotRoute counts one request whose replica the job's hot picker
// chose (a load-replicated range).
func RecordExtprocHotRoute(ctx context.Context, j ExtprocJob) {
	if j.set != nil {
		extprocHot.Add(ctx, 1, j.set)
	}
}

// AddExtprocStreams moves the open-streams gauge by delta.
func AddExtprocStreams(ctx context.Context, delta int64) { extprocStreams.Add(ctx, delta) }

// RecordExtprocIdentityRefused counts one stream whose caller identity was
// not accepted; reason is one of ExtprocIdentityRefusals.
func RecordExtprocIdentityRefused(ctx context.Context, reason string) {
	if set, ok := refusedSets[reason]; ok {
		extprocRefused.Add(ctx, 1, set)
	}
}
