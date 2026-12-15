package operator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

var secretsGVR = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}

// run is the state of one Reconcile call: the RangerJob as read, the working
// copy of its status, and what the steps learned. A run is used by one
// goroutine and dies with the reconcile; nothing carries over between
// reconciles except what is written to Ranger and Kubernetes (Decision 6).
type run struct {
	r   *Reconciler
	log *slog.Logger
	now time.Time

	rj *v1alpha1.RangerJob
	// cur is the latest copy of the RangerJob object, replaced by each write
	// so the next write carries the new resourceVersion.
	cur *unstructured.Unstructured
	// orig is the status as stored; status is the working copy written back
	// only if it differs.
	orig, status v1alpha1.RangerJobStatus

	desired *v1alpha1.Desired
	// job is the Ranger job once resolved and owned.
	job *jobsv1.GetJobStatusResponse
	// requeue is the soonest a retiring key needs attention; 0 means none.
	requeue time.Duration
}

// reconcile does the work and classifies its outcome for the metric.
func (r *Reconciler) reconcile(ctx context.Context, namespace, name string) (Result, string, error) {
	raw, err := r.d.RangerJobs(namespace, name)
	switch {
	case apierrors.IsNotFound(err):
		return Result{}, metrics.OperatorSynced, nil
	case err != nil:
		return Result{}, metrics.OperatorError, fmt.Errorf("read RangerJob %s/%s: %w", namespace, name, err)
	}
	rj, err := v1alpha1.FromUnstructured(raw)
	if err != nil {
		// A malformed object cannot be fixed by retrying; the next edit
		// triggers a new reconcile.
		r.d.Logger.ErrorContext(ctx, "RangerJob cannot be decoded", "namespace", namespace, "name", name, "error", err)
		return Result{}, metrics.OperatorRefused, nil
	}
	run := &run{
		r:      r,
		log:    r.d.Logger.With("namespace", namespace, "name", name),
		now:    r.d.Clock.Now(),
		rj:     rj,
		cur:    raw.DeepCopy(),
		orig:   copyStatus(rj.Status),
		status: copyStatus(rj.Status),
	}
	if rj.DeletionTimestamp != nil {
		return run.conclude(ctx, asTransient(run.finalize(ctx)), true)
	}
	return run.conclude(ctx, run.sync(ctx), false)
}

// sync is the main flow of Decision 6: validate, finalizer, job, drift,
// credentials, status.
func (run *run) sync(ctx context.Context) error {
	d, err := run.rj.Desired(run.r.options())
	if err != nil {
		return &refusal{reason: v1alpha1.ReasonInvalidSpec, message: err.Error()}
	}
	run.desired = d

	// The finalizer goes in before anything exists in Ranger, so a RangerJob
	// deleted at any point after this still gets its job and keys cleaned up.
	if err := run.ensureFinalizer(ctx); err != nil {
		return err
	}
	if err := run.syncJob(ctx); err != nil {
		return err
	}
	return run.syncCredentials(ctx)
}

func (r *Reconciler) options() v1alpha1.Options {
	return v1alpha1.Options{AllowJobNamespaceOverride: r.d.AllowJobNamespaceOverride}
}

func (r *Reconciler) resync() time.Duration {
	if r.d.ResyncInterval > 0 {
		return r.d.ResyncInterval
	}
	return defaultResync
}

// conclude turns the outcome of a run into the Result, the metric label and
// the status write.
//
//   - nil: synced (or, deleting, finished). Status is written if it changed.
//   - a refusal: reported in status; not retried until the spec changes or the
//     resync, so a nil error and RequeueAfter resync.
//   - anything else: reported best effort and returned for the controller's
//     backoff, except a write conflict, which retries at once.
func (run *run) conclude(ctx context.Context, err error, deleting bool) (Result, string, error) {
	resync := run.r.resync()
	if err == nil {
		if deleting {
			return Result{}, metrics.OperatorDeleted, nil
		}
		run.report(nil)
		if werr := run.writeStatus(ctx); werr != nil {
			return run.concludeStatusError(werr)
		}
		after := resync
		if run.requeue > 0 && run.requeue < after {
			after = run.requeue
		}
		return Result{RequeueAfter: after}, metrics.OperatorSynced, nil
	}

	var ref *refusal
	if errors.As(err, &ref) {
		run.log.InfoContext(ctx, "RangerJob refused", "reason", ref.reason, "message", ref.message)
		run.report(err)
		if werr := run.writeStatus(ctx); werr != nil {
			return run.concludeStatusError(werr)
		}
		return Result{RequeueAfter: resync}, metrics.OperatorRefused, nil
	}

	var tr *transientError
	if errors.As(err, &tr) {
		run.log.WarnContext(ctx, "RangerJob reconcile failed", "reason", tr.reason, "error", err)
		run.report(err)
		if werr := run.writeStatus(ctx); werr != nil {
			run.log.WarnContext(ctx, "RangerJob status not written", "error", werr)
		}
		if tr.conflict {
			return Result{RequeueAfter: conflictRequeue}, metrics.OperatorError, nil
		}
		return Result{}, metrics.OperatorError, err
	}

	run.log.WarnContext(ctx, "RangerJob reconcile failed", "error", err)
	run.report(&transientError{reason: reasonReconcileError, op: "reconcile", err: err})
	if werr := run.writeStatus(ctx); werr != nil {
		run.log.WarnContext(ctx, "RangerJob status not written", "error", werr)
	}
	return Result{}, metrics.OperatorError, err
}

// concludeStatusError handles a failed status write after an otherwise
// finished reconcile: a conflict retries at once, anything else backs off.
func (run *run) concludeStatusError(err error) (Result, string, error) {
	var tr *transientError
	if errors.As(err, &tr) && tr.conflict {
		return Result{RequeueAfter: conflictRequeue}, metrics.OperatorError, nil
	}
	return Result{}, metrics.OperatorError, err
}

// crs is the RangerJob client for this RangerJob's namespace.
func (run *run) crs() dynamic.ResourceInterface {
	return run.r.d.Dynamic.Resource(v1alpha1.GroupVersionResource).Namespace(run.rj.Namespace)
}

func (run *run) secrets() dynamic.ResourceInterface {
	return run.r.d.Dynamic.Resource(secretsGVR).Namespace(run.rj.Namespace)
}

func (run *run) ensureFinalizer(ctx context.Context) error {
	if slices.Contains(run.cur.GetFinalizers(), v1alpha1.Finalizer) {
		return nil
	}
	obj := run.cur.DeepCopy()
	obj.SetFinalizers(append(obj.GetFinalizers(), v1alpha1.Finalizer))
	ctx, cancel := context.WithTimeout(ctx, kubeCallTimeout)
	defer cancel()
	updated, err := run.crs().Update(ctx, obj, metav1.UpdateOptions{})
	if err != nil {
		return kubeFailure("add finalizer", err)
	}
	run.cur = updated
	return nil
}

func (run *run) removeFinalizer(ctx context.Context) error {
	obj := run.cur.DeepCopy()
	obj.SetFinalizers(slices.DeleteFunc(slices.Clone(obj.GetFinalizers()), func(f string) bool { return f == v1alpha1.Finalizer }))
	ctx, cancel := context.WithTimeout(ctx, kubeCallTimeout)
	defer cancel()
	if _, err := run.crs().Update(ctx, obj, metav1.UpdateOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return kubeFailure("remove finalizer", err)
	}
	return nil
}

// rangerCtx bounds one Ranger call.
func rangerCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, rangerCallTimeout)
}

// event records a Kubernetes Event on the RangerJob. Events never carry key
// material: messages name key prefixes only.
func (run *run) event(eventType, reason, format string, args ...any) {
	if run.r.d.Recorder == nil {
		return
	}
	run.r.d.Recorder.Eventf(run.cur, eventType, reason, format, args...)
}

// asTransient makes a refusal during deletion retryable: a RangerJob being
// deleted has no spec edit to wait for, and its finalizer must keep being
// retried until Ranger lets the job and keys go.
func asTransient(err error) error {
	var ref *refusal
	if errors.As(err, &ref) {
		return &transientError{reason: ref.reason, op: "finalize", err: errors.New(ref.message)}
	}
	return err
}
