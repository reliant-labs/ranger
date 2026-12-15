package metrics

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/reliant-labs/forge/pkg/observe/metrics"
)

// ── ranger operator (RangerJob reconciler) ──────────────────────────────
//
// docs/design/operator.md. Every attribute is a closed set: a per-RangerJob
// label would be a series per custom resource, which a cluster can create
// without bound; the RangerJob's status and events say which one.

// Reconcile results.
const (
	// OperatorSynced: the job and its credentials match the spec.
	OperatorSynced = "synced"
	// OperatorRefused: a refusal (invalid spec, adoption refused, fixed field
	// conflict, credential conflict) reported in status; retried only on change.
	OperatorRefused = "refused"
	// OperatorError: a transient failure (Ranger or the API server); retried
	// with backoff.
	OperatorError = "error"
	// OperatorDeleted: a deleted RangerJob's job and keys were cleaned up.
	OperatorDeleted = "deleted"
)

// Why a key was revoked.
const (
	RevokeRotated  = "rotated"  // replaced on rotation or after it became invalid
	RevokeOrphaned = "orphaned" // minted but held by no Secret
	RevokeRemoved  = "removed"  // its credential left the spec
	RevokeDeleted  = "deleted"  // its RangerJob was deleted
)

var (
	operatorReconciles = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_operator_reconciles",
		Unit:        "{reconcile}",
		Description: "RangerJob reconciles, by result: synced, refused (a spec or ownership problem reported in status), error (Ranger or the Kubernetes API failed; retried with backoff) or deleted.",
		Attributes:  []metrics.Attribute{{Key: "result", Values: []string{OperatorSynced, OperatorRefused, OperatorError, OperatorDeleted}}},
		Since:       "v0.5.0",
	})
	operatorDriftReverted = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_operator_drift_reverted",
		Unit:        "{job}",
		Description: "Ranger jobs changed outside their RangerJob (through the API) and written back to the RangerJob's spec.",
		Since:       "v0.5.0",
	})
	operatorKeysMinted = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_operator_keys_minted",
		Unit:        "{key}",
		Description: "Job-scoped API keys the operator minted, by role.",
		Attributes:  []metrics.Attribute{{Key: "role", Values: []string{"dataplane", "routing", "proxy"}}},
		Since:       "v0.5.0",
	})
	operatorKeysRevoked = metrics.Default().Int64Counter(metrics.Spec{
		Name:        "ranger_operator_keys_revoked",
		Unit:        "{key}",
		Description: "API keys the operator revoked, by why: rotated, orphaned (minted but held by no Secret), removed (credential left the spec) or deleted (RangerJob deleted).",
		Attributes:  []metrics.Attribute{{Key: "reason", Values: []string{RevokeRotated, RevokeOrphaned, RevokeRemoved, RevokeDeleted}}},
		Since:       "v0.5.0",
	})
	operatorReconcileDuration = metrics.Default().Float64Histogram(metrics.Spec{
		Name:        "ranger_operator_reconcile_duration",
		Unit:        "s",
		Description: "Time one RangerJob reconcile took, Ranger and Kubernetes calls included.",
		Buckets:     []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		Since:       "v0.5.0",
	})
	operatorLeader = metrics.Default().Int64UpDownCounter(metrics.Spec{
		Name:        "ranger_operator_leader",
		Unit:        "1",
		Description: "1 while this operator replica holds the leader-election Lease and reconciles; 0 while it stands by.",
		Since:       "v0.5.0",
	})
	operatorQueueDepth = metrics.Default().Int64UpDownCounter(metrics.Spec{
		Name:        "ranger_operator_queue_depth",
		Unit:        "{rangerjob}",
		Description: "RangerJobs waiting in the operator's work queue.",
		Since:       "v0.5.0",
	})
)

// RecordOperatorReconcile counts one reconcile and its duration.
func RecordOperatorReconcile(ctx context.Context, result string, seconds float64) {
	operatorReconciles.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	operatorReconcileDuration.Record(ctx, seconds)
}

// RecordOperatorDriftReverted counts one out-of-band change written back.
func RecordOperatorDriftReverted(ctx context.Context) { operatorDriftReverted.Add(ctx, 1) }

// RecordOperatorKeyMinted counts one minted key of role.
func RecordOperatorKeyMinted(ctx context.Context, role string) {
	operatorKeysMinted.Add(ctx, 1, metric.WithAttributes(attribute.String("role", role)))
}

// RecordOperatorKeyRevoked counts one revoked key; reason is a Revoke* constant.
func RecordOperatorKeyRevoked(ctx context.Context, reason string) {
	operatorKeysRevoked.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}

// AddOperatorLeader moves the leader gauge: +1 on taking the Lease, -1 on
// losing it.
func AddOperatorLeader(ctx context.Context, delta int64) { operatorLeader.Add(ctx, delta) }

// AddOperatorQueueDepth moves the queue-depth gauge.
func AddOperatorQueueDepth(ctx context.Context, delta int64) { operatorQueueDepth.Add(ctx, delta) }
