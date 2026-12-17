package metrics

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/reliant-labs/forge/pkg/observe/metrics"
)

// ── ranger adapter (the language-neutral local API) ─────────────────────
//
// docs/design/adapter.md. Every attribute is a closed set: the method is one
// of the adapter's RPCs and the code one of gRPC's, so an application cannot
// mint series.

// AdapterMethods is every RPC the adapter serves, "<Service>/<Method>".
var AdapterMethods = []string{
	"RouterService/Route", "RouterService/RouteBatch", "RouterService/WatchAssignment",
	"RouterService/RecordLoad", "RouterService/GetStatus",
	"RangeletService/Start", "RangeletService/GetStatus", "RangeletService/Owns",
	"RangeletService/AcquireHandle", "RangeletService/CheckHandle", "RangeletService/ReleaseHandles",
	"RangeletService/OwnedRanges", "RangeletService/WatchOwnership", "RangeletService/RecordLoad",
	"RangeletService/Drain",
}

// adapterCodes is gRPC's status codes, as Connect names them.
var adapterCodes = []string{
	"ok", "canceled", "unknown", "invalid_argument", "deadline_exceeded", "not_found", "already_exists",
	"permission_denied", "resource_exhausted", "failed_precondition", "aborted", "out_of_range",
	"unimplemented", "internal", "unavailable", "data_loss", "unauthenticated",
}

var (
	adapterRequests = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_adapter_requests",
		Unit:        "{request}",
		Description: "Calls the adapter answered, by method and status code (a stream counts once, when it ends).",
		Attributes:  []metrics.Attribute{{Key: "method", Values: AdapterMethods}, {Key: "code", Values: adapterCodes}},
		Since:       "v0.6.0",
	})
	adapterHandles = metrics.Default().Int64UpDownCounter(metrics.Spec{
		Name:        "ranger_adapter_handles",
		Unit:        "{handle}",
		Description: "Ownership handles the adapter holds for the application (AcquireHandle until released, expired or evicted).",
		Since:       "v0.6.0",
	})
	adapterHandleEvictions = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_adapter_handle_evictions",
		Unit:        "{handle}",
		Description: "Handles forgotten because the table was full (--max-handles). An evicted handle is never continuous: a steady rate means the application leaks handles.",
		Since:       "v0.6.0",
	})
	adapterHotRoutes = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_adapter_hot_routes",
		Unit:        "{key}",
		Description: "Keys Route and RouteBatch answered with a replica chosen by --hot-picker, because Ranger had load-replicated the key's range (more routable replicas than the assignment's min_replicas).",
		Since:       "v0.7.0",
	})
	adapterWatchers = metrics.Default().Int64UpDownCounter(metrics.Spec{
		Name:        "ranger_adapter_watchers",
		Unit:        "{stream}",
		Description: "Open WatchAssignment (stream=assignment) and WatchOwnership (stream=ownership) streams.",
		Attributes:  []metrics.Attribute{{Key: "stream", Values: []string{"assignment", "ownership"}}},
		Since:       "v0.6.0",
	})
)

// RecordAdapterRequest counts one answered call; code is the Connect code
// name ("ok" for success).
func RecordAdapterRequest(ctx context.Context, method, code string) {
	adapterRequests.Add(ctx, 1, metric.WithAttributes(attribute.String("method", method), attribute.String("code", code)))
}

// AddAdapterHandles moves the held-handles gauge.
func AddAdapterHandles(delta int64) { adapterHandles.Add(context.Background(), delta) }

// AdapterHandleEvicted counts one handle evicted from a full table.
func AdapterHandleEvicted() { adapterHandleEvictions.Add(context.Background(), 1) }

// AdapterHotRoutes counts n keys routed by the hot picker.
func AdapterHotRoutes(ctx context.Context, n int64) { adapterHotRoutes.Add(ctx, n) }

// AddAdapterWatchers moves the open-streams gauge of stream ("assignment" or
// "ownership").
func AddAdapterWatchers(ctx context.Context, stream string, delta int64) {
	adapterWatchers.Add(ctx, delta, metric.WithAttributes(attribute.String("stream", stream)))
}
