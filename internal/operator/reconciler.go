package operator

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"
	"k8s.io/utils/clock"

	"github.com/reliant-labs/ranger/gen/services/apikeys/v1/apikeysv1connect"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

// ObjectGetter reads one object by namespace and name, usually from an
// informer's cache. A missing object is a Kubernetes NotFound error
// (apierrors.IsNotFound).
type ObjectGetter func(namespace, name string) (*unstructured.Unstructured, error)

// JobsClient is the part of Ranger's jobs API the reconciler calls. A
// jobsv1connect.JobsServiceClient satisfies it.
type JobsClient interface {
	GetJobStatus(context.Context, *jobsv1.GetJobStatusRequest) (*jobsv1.GetJobStatusResponse, error)
	CreateJob(context.Context, *jobsv1.CreateJobRequest) (*jobsv1.CreateJobResponse, error)
	UpdateJob(context.Context, *jobsv1.UpdateJobRequest) (*jobsv1.UpdateJobResponse, error)
	DeleteJob(context.Context, *jobsv1.DeleteJobRequest) (*jobsv1.DeleteJobResponse, error)
}

// EventRecorder is the part of record.EventRecorder the reconciler calls.
type EventRecorder interface {
	Eventf(object runtime.Object, eventtype, reason, messageFmt string, args ...any)
}

// Clock is the time source the reconciler reads. A clock.PassiveClock
// satisfies it.
type Clock interface {
	Now() time.Time
}

// Deps are what the reconciler needs. The controller (controller.go) builds
// them from the operator's configuration; tests use fakes.
type Deps struct {
	// Jobs and APIKeys are Ranger's public API, authenticated with the
	// operator's admin key.
	Jobs    JobsClient
	APIKeys apikeysv1connect.APIKeysServiceClient
	// Dynamic writes RangerJobs (finalizers, status), Secrets and Events.
	Dynamic dynamic.Interface
	// RangerJobs reads a RangerJob from the informer cache.
	RangerJobs ObjectGetter
	// Secrets reads a credential Secret from the informer cache, which holds
	// only Secrets labelled app.kubernetes.io/managed-by=ranger-operator.
	Secrets ObjectGetter
	// Recorder emits Kubernetes Events on RangerJobs.
	Recorder EventRecorder
	// AdvertiseURL is written into credential Secrets as RANGER_URL.
	AdvertiseURL string
	// AllowJobNamespaceOverride honors spec.jobNamespace (Decision 3).
	AllowJobNamespaceOverride bool
	// Instance is this operator's instance name (M4): its finalizer, key
	// names and Secret labels carry it. Empty means "default".
	Instance string
	// ClaimUnassigned claims RangerJobs that name no operatorInstance and no
	// other instance has claimed.
	ClaimUnassigned bool
	// Policy bounds RangerJob specs (L9).
	//forge:lint-disable-next-line forgeconv-deps-are-interfaces: configuration values (the operator policy), not a collaborator; nothing to fake
	Policy v1alpha1.Policy
	// ResyncInterval is how soon a synced RangerJob is compared with Ranger
	// again; the controller adds jitter.
	ResyncInterval time.Duration
	// Clock is the time source; nil means the real clock.
	Clock  Clock
	Logger *slog.Logger
}

// Result tells the controller when to reconcile a RangerJob again when the
// reconcile did not fail. A failed reconcile (non-nil error) is retried with
// the controller's per-item exponential backoff instead.
type Result struct {
	// RequeueAfter > 0 reconciles again after that long.
	RequeueAfter time.Duration
}

// Reconciler moves Ranger and the credential Secrets toward each RangerJob
// (docs/design/operator.md, Decision 6).
//
//forge:contract
type Reconciler struct {
	d Deps
}

// NewReconciler builds a Reconciler.
func NewReconciler(d Deps) (*Reconciler, error) {
	if d.Jobs == nil || d.APIKeys == nil || d.Dynamic == nil || d.RangerJobs == nil || d.Secrets == nil {
		return nil, errors.New("operator: reconciler needs the Ranger clients, a dynamic client and the RangerJob and Secret getters")
	}
	if d.Instance == "" {
		d.Instance = v1alpha1.DefaultInstance
	}
	if d.Clock == nil {
		d.Clock = clock.RealClock{}
	}
	if d.Logger == nil {
		d.Logger = slog.Default()
	}
	return &Reconciler{d: d}, nil
}

// Reconcile reconciles the RangerJob namespace/name. A RangerJob that no
// longer exists is done.
//
// It is level-based: every call reads the RangerJob, the Ranger job and the
// job's keys afresh and moves Ranger and the Secrets toward the spec, so a
// lost event or a crash between two steps is repaired by the next call. A
// refusal (an invalid spec, a job someone else owns) is reported in status and
// returns a nil error, because retrying cannot change it; a transient failure
// returns the error so the controller retries with backoff.
func (r *Reconciler) Reconcile(ctx context.Context, namespace, name string) (Result, error) {
	start := time.Now()
	res, outcome, err := r.reconcile(ctx, namespace, name)
	if outcome != outcomeIgnored {
		metrics.RecordOperatorReconcile(ctx, outcome, time.Since(start).Seconds())
	}
	return res, err
}
