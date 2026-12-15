package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

// metaTime is a status timestamp: metav1.Time serializes to whole seconds, so
// anything finer would make every stored status differ from the one computed
// next time and cost a write per reconcile.
func metaTime(t time.Time) metav1.Time { return metav1.NewTime(t.Truncate(time.Second)) }

// copyStatus deep-copies a status. The types have no generated DeepCopy
// (Decision 8), and a status is small, so a JSON round trip is enough.
func copyStatus(st v1alpha1.RangerJobStatus) v1alpha1.RangerJobStatus {
	b, err := json.Marshal(st)
	if err != nil {
		return st
	}
	var out v1alpha1.RangerJobStatus
	if err := json.Unmarshal(b, &out); err != nil {
		return st
	}
	return out
}

// observeJob copies what the status reports about the Ranger job from
// GetJobStatus.
func (run *run) observeJob(resp *jobsv1.GetJobStatusResponse) {
	run.job = resp
	job := resp.GetJob()
	st := &run.status
	st.Job = &v1alpha1.JobReference{ID: job.GetId(), Namespace: job.GetNamespace(), Name: job.GetName()}
	st.Generation = int64(resp.GetGeneration())
	st.Leader = resp.GetLeader()
	st.Tasks = int32(len(resp.GetTasks()))
	st.LiveTasks = 0
	for _, t := range resp.GetTasks() {
		if t.GetLive() {
			st.LiveTasks++
		}
	}
	st.Imbalance = nil
	if resp.GetGeneration() > 0 && resp.GetStats() != nil {
		v := resp.GetStats().GetImbalance()
		st.Imbalance = &v
	}
}

// report sets the conditions, observedGeneration and lastError for the
// outcome of the reconcile. A condition keeps its lastTransitionTime while its
// status does not change (meta.SetStatusCondition), so a quiet RangerJob's
// status is byte-identical from one reconcile to the next and is not written.
func (run *run) report(err error) {
	st := &run.status
	synced := metav1.Condition{
		Type:               v1alpha1.ConditionSynced,
		Status:             metav1.ConditionTrue,
		Reason:             v1alpha1.ReasonSynced,
		Message:            "The Ranger job and its credentials match the spec",
		ObservedGeneration: run.rj.Generation,
		LastTransitionTime: metaTime(run.now),
	}
	st.LastError = ""
	if err == nil {
		st.ObservedGeneration = run.rj.Generation
		st.ObservedRotation = run.rj.Annotations[v1alpha1.AnnotationRotate]
	} else {
		synced.Status = metav1.ConditionFalse
		synced.Reason, synced.Message = failureReason(err)
		synced.Message = truncate(synced.Message, maxMessageLen)
		st.LastError = synced.Message
	}

	ready := metav1.Condition{
		Type:               v1alpha1.ConditionReady,
		Status:             metav1.ConditionFalse,
		ObservedGeneration: run.rj.Generation,
		LastTransitionTime: metaTime(run.now),
	}
	switch {
	case err != nil:
		ready.Reason, ready.Message = v1alpha1.ReasonNotSynced, "The RangerJob is not synced"
	case st.Generation == 0:
		ready.Reason, ready.Message = v1alpha1.ReasonNoAssignment, "The job has no published assignment yet"
	case st.LiveTasks == 0:
		ready.Reason, ready.Message = v1alpha1.ReasonNoLiveTasks, "The job has no live tasks"
	default:
		ready.Status = metav1.ConditionTrue
		ready.Reason, ready.Message = v1alpha1.ReasonLive, fmt.Sprintf("%d of %d tasks are live", st.LiveTasks, st.Tasks)
	}
	meta.SetStatusCondition(&st.Conditions, ready)
	meta.SetStatusCondition(&st.Conditions, synced)
}

// failureReason is the Synced condition's reason and message for a failure.
func failureReason(err error) (reason, message string) {
	var ref *refusal
	if errors.As(err, &ref) {
		return ref.reason, ref.message
	}
	var tr *transientError
	if errors.As(err, &tr) {
		return tr.reason, tr.Error()
	}
	return reasonReconcileError, err.Error()
}

// writeStatus stores the working status if it differs from the stored one,
// and emits an Event when the Synced condition changes. There is no
// heartbeat: an unchanged status costs no write.
func (run *run) writeStatus(ctx context.Context) error {
	if apiequality.Semantic.DeepEqual(run.orig, run.status) {
		return nil
	}
	m, err := v1alpha1.StatusToUnstructured(&run.status)
	if err != nil {
		return err
	}
	obj := run.cur.DeepCopy()
	if err := unstructured.SetNestedField(obj.Object, m, "status"); err != nil {
		return fmt.Errorf("set status: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, kubeCallTimeout)
	defer cancel()
	updated, err := run.crs().UpdateStatus(ctx, obj, metav1.UpdateOptions{})
	if err != nil {
		return kubeFailure("update status", err)
	}
	run.announce()
	run.cur = updated
	run.orig = copyStatus(run.status)
	return nil
}

// announce emits an Event when the Synced condition's reason changed: a
// Warning for a failure (once per change, not per resync) and a Normal event
// on recovery.
func (run *run) announce() {
	was := meta.FindStatusCondition(run.orig.Conditions, v1alpha1.ConditionSynced)
	now := meta.FindStatusCondition(run.status.Conditions, v1alpha1.ConditionSynced)
	if now == nil || (was != nil && was.Reason == now.Reason && was.Message == now.Message) {
		return
	}
	if now.Status == metav1.ConditionTrue {
		if was != nil {
			run.event(corev1.EventTypeNormal, v1alpha1.ReasonSynced, "%s", now.Message)
		}
		return
	}
	run.event(corev1.EventTypeWarning, now.Reason, "%s", now.Message)
}
