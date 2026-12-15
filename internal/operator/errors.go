package operator

import (
	"errors"
	"fmt"
	"time"

	connect "connectrpc.com/connect/v2"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

// Bounds on what one reconcile may do. Every external call has a deadline so
// a hung Ranger or API server holds a worker for seconds, never forever
// (docs/design/operator.md, Decision 6).
const (
	// rangerCallTimeout bounds every call to Ranger.
	rangerCallTimeout = 10 * time.Second
	// kubeCallTimeout bounds every call to the Kubernetes API server.
	kubeCallTimeout = 30 * time.Second
	// conflictRequeue is how soon a reconcile that lost an optimistic-
	// concurrency race (a stale resourceVersion) runs again: at once, since
	// the informer will have caught up by then, without the per-item
	// exponential backoff that is for real failures.
	conflictRequeue = 200 * time.Millisecond
	// defaultResync applies when Deps.ResyncInterval is unset.
	defaultResync = 30 * time.Second
	// maxMessageLen bounds the text put in a condition message and lastError
	// (the CRD allows far more; a status that is a wall of text helps nobody).
	maxMessageLen = 1024
)

// reasonReconcileError labels a failure that is neither Ranger's nor a
// refusal: the Kubernetes API server failed a read or write.
const reasonReconcileError = "KubernetesError"

// refusal is a reconcile outcome that retrying cannot change: the spec is
// invalid, Ranger refused it, the job or a Secret belongs to someone else.
// It is reported as Synced=False with reason and is re-evaluated only on the
// next spec change or resync, never with backoff (Decision 6).
type refusal struct {
	reason  string
	message string
}

func (e *refusal) Error() string { return e.reason + ": " + e.message }

// transientError is a failure that may pass: Ranger or the API server is
// unavailable, or Ranger rejected the operator's own key. The reconcile
// returns it so the controller retries with backoff; nothing is deleted on
// the strength of it.
type transientError struct {
	reason   string
	op       string
	err      error
	conflict bool
}

func (e *transientError) Error() string { return e.op + ": " + e.err.Error() }
func (e *transientError) Unwrap() error { return e.err }

// rangerFailure classifies a failed Ranger call (Decision 6):
//
//   - InvalidArgument, FailedPrecondition: Ranger refused what was asked, a
//     refusal (Rejected) carrying the server's message;
//   - Unauthenticated, PermissionDenied: the operator's own key is bad, a
//     configuration error that heals when it is fixed (Unauthorized), retried;
//   - everything else (Unavailable, DeadlineExceeded, Internal, Unknown,
//     ResourceExhausted, Aborted, a transport error): RangerUnavailable,
//     retried.
func rangerFailure(op string, err error) error {
	switch connect.CodeOf(err) {
	case connect.CodeInvalidArgument, connect.CodeFailedPrecondition:
		return &refusal{reason: v1alpha1.ReasonRejected, message: fmt.Sprintf("%s was refused by Ranger: %s", op, connectMessage(err))}
	case connect.CodeUnauthenticated, connect.CodePermissionDenied:
		return &transientError{reason: v1alpha1.ReasonUnauthorized, op: op, err: err}
	default:
		return &transientError{reason: v1alpha1.ReasonRangerUnavailable, op: op, err: err}
	}
}

// kubeFailure wraps a failed Kubernetes API call. A write conflict (a stale
// resourceVersion) or an object that vanished under us is marked so the
// reconcile retries at once, against fresh state, instead of backing off.
func kubeFailure(op string, err error) error {
	return &transientError{reason: reasonReconcileError, op: op, err: err, conflict: apierrors.IsConflict(err) || apierrors.IsNotFound(err)}
}

// connectMessage is the server's message without the code prefix.
func connectMessage(err error) string {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return ce.Message()
	}
	return err.Error()
}

func isNotFound(err error) bool { return isCode(err, connect.CodeNotFound) }

func isCode(err error, code connect.Code) bool {
	return err != nil && connect.CodeOf(err) == code
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-1] + "…"
}
