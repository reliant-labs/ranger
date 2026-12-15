package operator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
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
	adm := r.admit(rj)
	if adm == admitIgnore {
		return Result{}, outcomeIgnored, nil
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
	if adm == admitClaim {
		if err := run.claim(ctx); err != nil {
			// Nothing is reported on a RangerJob this instance does not hold
			// yet: if another instance wins the claim, the status is theirs.
			var tr *transientError
			if errors.As(err, &tr) && tr.conflict {
				return Result{RequeueAfter: conflictRequeue}, outcomeIgnored, nil
			}
			return Result{}, metrics.OperatorError, err
		}
	}
	if rj.DeletionTimestamp != nil {
		return run.conclude(ctx, asTransient(run.finalize(ctx)), true)
	}
	return run.conclude(ctx, run.sync(ctx), false)
}

// outcomeIgnored is the outcome of a reconcile of a RangerJob that another
// operator instance owns: not counted, since this instance did no work.
const outcomeIgnored = ""

// admission is what this operator instance does with a RangerJob (M4).
type admission int

const (
	// admitIgnore: the RangerJob is another instance's, or unassigned and
	// this instance does not claim. Nothing is read from Ranger or written to
	// Kubernetes, not even status.
	admitIgnore admission = iota
	// admitOwned: this instance's finalizer is on it.
	admitOwned
	// admitClaim: unclaimed and this instance may claim it.
	admitClaim
)

// admit decides whether this instance reconciles rj. The finalizer is the
// claim: `ranger.reliantlabs.io/finalizer.<instance>`, added with a write
// conditional on the resourceVersion, so of two instances racing for one
// RangerJob exactly one wins (docs/design/operator.md, M4). A RangerJob that
// carries another instance's finalizer is theirs whatever its spec says, and
// one being deleted without ours has nothing for us to clean up.
func (r *Reconciler) admit(rj *v1alpha1.RangerJob) admission {
	if slices.Contains(rj.Finalizers, v1alpha1.Finalizer(r.d.Instance)) {
		return admitOwned
	}
	for _, f := range rj.Finalizers {
		if strings.HasPrefix(f, v1alpha1.FinalizerPrefix) {
			return admitIgnore
		}
	}
	if rj.DeletionTimestamp != nil {
		return admitIgnore
	}
	switch rj.Spec.OperatorInstance {
	case r.d.Instance:
		return admitClaim
	case "":
		if r.d.ClaimUnassigned {
			return admitClaim
		}
	}
	return admitIgnore
}

// claim adds this instance's finalizer and records the instance in an
// annotation, in one write conditional on the resourceVersion read. It runs
// before the spec is validated: an invalid RangerJob nobody claimed would
// otherwise have its status rewritten by every instance in turn. And it runs
// before anything is created in Ranger, so a RangerJob deleted at any point
// after this still gets its job and keys cleaned up.
func (run *run) claim(ctx context.Context) error {
	obj := run.cur.DeepCopy()
	obj.SetFinalizers(append(obj.GetFinalizers(), v1alpha1.Finalizer(run.instance())))
	ann := obj.GetAnnotations()
	if ann == nil {
		ann = map[string]string{}
	}
	ann[v1alpha1.AnnotationOperatorInstance] = run.instance()
	obj.SetAnnotations(ann)
	ctx, cancel := context.WithTimeout(ctx, kubeCallTimeout)
	defer cancel()
	updated, err := run.crs().Update(ctx, obj, metav1.UpdateOptions{})
	if err != nil {
		return kubeFailure("claim the RangerJob", err)
	}
	run.cur = updated
	rj, err := v1alpha1.FromUnstructured(updated)
	if err != nil {
		return err
	}
	run.rj = rj
	return nil
}

// sync is the main flow of Decision 6: validate, job, drift, credentials,
// status. The finalizer is already in place (claim).
func (run *run) sync(ctx context.Context) error {
	d, err := run.rj.Desired(run.r.options())
	if err != nil {
		var pv *v1alpha1.PolicyViolationError
		if errors.As(err, &pv) {
			return &refusal{reason: v1alpha1.ReasonPolicyViolation, message: err.Error()}
		}
		return &refusal{reason: v1alpha1.ReasonInvalidSpec, message: err.Error()}
	}
	run.desired = d

	if err := run.syncJob(ctx); err != nil {
		return err
	}
	return run.syncCredentials(ctx)
}

func (r *Reconciler) options() v1alpha1.Options {
	return v1alpha1.Options{AllowJobNamespaceOverride: r.d.AllowJobNamespaceOverride, Policy: r.d.Policy, Instance: r.d.Instance}
}

// instance is this operator's instance name (M4).
func (run *run) instance() string { return run.r.d.Instance }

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

func (run *run) removeFinalizer(ctx context.Context) error {
	obj := run.cur.DeepCopy()
	obj.SetFinalizers(slices.DeleteFunc(slices.Clone(obj.GetFinalizers()), func(f string) bool { return f == v1alpha1.Finalizer(run.instance()) }))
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
