package metrics

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/reliant-labs/forge/pkg/observe/metrics"
)

// Delta-encoded watch streams (docs/design/delta-watch.md): what the
// assignments service sends on WatchAssignment streams, full or as deltas,
// and why a delta-accepting watcher was sent a full assignment.

// Kinds of assignment message a watch stream sends.
const (
	WatchSentFull  = "full"
	WatchSentDelta = "delta"
)

var (
	watchSentBytes = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_watch_sent_bytes",
		Unit:        "By",
		Description: "Encoded size (before compression) of the assignments (kind=full) and assignment deltas (kind=delta) sent on WatchAssignment streams. Their ratio is the bandwidth deltas save.",
		Attributes:  []metrics.Attribute{{Key: "kind", Values: []string{WatchSentFull, WatchSentDelta}}},
		Since:       "v0.8.0",
	})
	watchDeltaRatio = metrics.Default().Float64Histogram(metrics.Spec{
		Name:        "ranger_watch_delta_ratio",
		Unit:        "1",
		Description: "Per delta update sent on a WatchAssignment stream: its encoded size over the size of the full assignment it stands for.",
		Buckets:     []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5},
		Since:       "v0.8.0",
	})
	watchDeltaFallbacks = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_watch_delta_fallbacks",
		Unit:        "{assignment}",
		Description: "Full assignments sent to WatchAssignment watchers that accept deltas, by why: no_base (it held nothing, or another job), base_unknown (its assignment is not one the server has deltas from), too_large (the delta would exceed half the assignment), resync (the periodic full assignment) or unavailable (deltas are off, or the assignment could not be diffed).",
		Attributes:  []metrics.Attribute{{Key: "reason", Values: []string{"no_base", "base_unknown", "too_large", "resync", "unavailable"}}},
		Since:       "v0.8.0",
	})
)

// RecordWatchSent counts bytes of one kind (WatchSentFull, WatchSentDelta)
// sent on a watch stream.
func RecordWatchSent(ctx context.Context, kind string, bytes int) {
	watchSentBytes.Add(ctx, int64(bytes), metric.WithAttributes(attribute.String("kind", kind)))
}

// RecordWatchDelta records one delta update of bytes standing for a full
// assignment of full bytes.
func RecordWatchDelta(ctx context.Context, bytes, full int) {
	RecordWatchSent(ctx, WatchSentDelta, bytes)
	if full > 0 {
		watchDeltaRatio.Record(ctx, float64(bytes)/float64(full))
	}
}

// RecordWatchDeltaFallback counts one full assignment sent to a
// delta-accepting watcher, for reason.
func RecordWatchDeltaFallback(ctx context.Context, reason string) {
	watchDeltaFallbacks.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}
