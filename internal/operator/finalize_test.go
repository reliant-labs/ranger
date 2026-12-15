package operator

import (
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	apikeysv1 "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

func (e *env) hasFinalizer() bool {
	return len(e.readRJ(testNS, testName).Finalizers) > 0
}

func TestFinalizeDeletePolicy(t *testing.T) {
	e := synced(t, func(rj *v1alpha1.RangerJob) {
		rj.Spec.Credentials = append(rj.Spec.Credentials, v1alpha1.Credential{Role: v1alpha1.RoleRouting, SecretName: "r"})
		rj.Spec.CredentialRotationGrace = "10m"
	})
	// A retiring key must go too: found by name, not from status.
	e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) { rj.Annotations = map[string]string{v1alpha1.AnnotationRotate: "1"} })
	e.settle(testNS, testName)
	if n := len(e.ranger.activeKeys()); n != 4 {
		t.Fatalf("setup: %d active keys, want 2 current + 2 retiring", n)
	}

	e.markDeleted(testNS, testName)
	res, err := e.reconcile(testNS, testName)
	if err != nil {
		t.Fatal(err)
	}
	_ = res
	if e.ranger.findJob(testNS, testName) != nil {
		t.Error("the job was not deleted")
	}
	if n := len(e.ranger.activeKeys()); n != 0 {
		t.Errorf("%d keys still valid after deletion", n)
	}
	if e.hasFinalizer() {
		t.Error("the finalizer was not removed")
	}
	if n := e.ranger.callCount("DeleteJob"); n != 1 {
		t.Errorf("DeleteJob calls = %d", n)
	}
	// Secrets go through their owner reference (garbage collection), not through us.
	if n := e.actions("delete", "secrets", ""); n != 0 {
		t.Errorf("the operator deleted %d Secrets itself", n)
	}
}

func TestFinalizeRetainPolicy(t *testing.T) {
	e := synced(t, func(rj *v1alpha1.RangerJob) {
		rj.Spec.DeletionPolicy = v1alpha1.DeletionRetain
		rj.Spec.Description = "keep me"
	})
	job := e.ranger.findJob(testNS, testName)
	e.ranger.setJob(job.Id, func(j *jobsv1.Job) { j.Labels["team"] = "payments" })
	e.events()

	e.markDeleted(testNS, testName)
	e.mustReconcile(testNS, testName)

	got := e.ranger.findJob(testNS, testName)
	if got == nil || got.Id != job.Id {
		t.Fatal("a Retain job must survive")
	}
	if len(got.Labels) != 1 || got.Labels["team"] != "payments" {
		t.Errorf("labels = %v, want only the foreign label left", got.Labels)
	}
	if got.Description != "keep me" || !proto.Equal(got.Spec, job.Spec) {
		t.Errorf("a Retain release must change nothing but labels: %v", got)
	}
	if e.ranger.callCount("DeleteJob") != 0 {
		t.Error("DeleteJob called under Retain")
	}
	if n := len(e.ranger.activeKeys()); n != 0 {
		t.Errorf("%d keys alive: keys are revoked under both policies", n)
	}
	if e.hasFinalizer() {
		t.Error("the finalizer was not removed")
	}
	if !hasEvent(e.events(), "Normal", "JobRetained") {
		t.Error("no JobRetained event")
	}
}

func TestFinalizeLeavesAJobOwnedElsewhereAlone(t *testing.T) {
	e := newEnv(t)
	other := map[string]string{v1alpha1.JobLabelOwnerUID: "someone-else", v1alpha1.JobLabelManagedBy: "ranger-operator"}
	job := e.ranger.seedJob(testNS, testName, nil, other)
	rj := cartJob(nil)
	rj.Finalizers = []string{v1alpha1.Finalizer(testInstance)}
	e.addRJ(rj)
	// Keys this CR minted earlier stay revocable by name.
	prefix := e.ranger.addKey(testKeyName, apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, job.Id, e.clock.Now().Add(-time.Hour))
	e.markDeleted(testNS, testName)

	e.mustReconcile(testNS, testName)
	if !proto.Equal(e.ranger.findJob(testNS, testName), job) {
		t.Error("a job owned by another RangerJob was touched")
	}
	if e.ranger.callCount("DeleteJob")+e.ranger.callCount("UpdateJob") != 0 {
		t.Error("the operator wrote a job it does not own")
	}
	if !e.revoked(prefix) || e.hasFinalizer() {
		t.Errorf("keys revoked = %v, finalizer = %v", e.revoked(prefix), e.hasFinalizer())
	}
}

func TestFinalizeAUnadoptedJobIsNeverDeleted(t *testing.T) {
	e := newEnv(t)
	job := e.ranger.seedJob(testNS, testName, nil, nil) // created with the CLI, no labels
	e.addRJ(cartJob(nil))
	e.mustReconcile(testNS, testName) // AdoptionRefused
	e.markDeleted(testNS, testName)
	e.mustReconcile(testNS, testName)
	if e.ranger.findJob(testNS, testName) == nil || !proto.Equal(e.ranger.findJob(testNS, testName), job) {
		t.Error("an unadopted job was changed or deleted when its refused RangerJob was deleted")
	}
	if e.hasFinalizer() {
		t.Error("finalizer kept")
	}
}

func TestFinalizeKeepsTheFinalizerWhileRangerIsUnavailable(t *testing.T) {
	for _, failing := range []string{"GetJobStatus", "DeleteJob", "ListAPIKeys", "RevokeAPIKey"} {
		t.Run(failing, func(t *testing.T) {
			e := synced(t, nil)
			e.markDeleted(testNS, testName)
			e.ranger.failOp(failing, connect.NewError(connect.CodeUnavailable, "down"))

			if _, err := e.reconcile(testNS, testName); err == nil {
				t.Fatal("want an error so the finalizer is retried with backoff")
			}
			if !e.hasFinalizer() {
				t.Fatal("the finalizer was removed while Ranger was unreachable: the job and keys would leak")
			}
			e.wantCondition(e.readRJ(testNS, testName), v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonRangerUnavailable)

			e.ranger.failOp(failing, nil)
			e.mustReconcile(testNS, testName)
			if e.hasFinalizer() || e.ranger.findJob(testNS, testName) != nil || len(e.ranger.activeKeys()) != 0 {
				t.Errorf("deletion did not complete: finalizer=%v job=%v keys=%v", e.hasFinalizer(), e.ranger.findJob(testNS, testName), e.ranger.activeKeys())
			}
		})
	}
}

func TestFinalizeIsIdempotentWhenTheJobIsAlreadyGone(t *testing.T) {
	e := synced(t, nil)
	e.ranger.deleteJobDirect(e.ranger.findJob(testNS, testName).Id)
	e.markDeleted(testNS, testName)
	e.mustReconcile(testNS, testName)
	if e.hasFinalizer() || len(e.ranger.activeKeys()) != 0 {
		t.Error("deletion of an already deleted job did not finish")
	}
}

func TestFinalizeWithoutOurFinalizerDoesNothing(t *testing.T) {
	e := newEnv(t)
	rj := cartJob(nil)
	rj.Finalizers = []string{"example.com/other"}
	e.addRJ(rj)
	e.markDeleted(testNS, testName)
	e.kube.ClearActions()
	res, err := e.reconcile(testNS, testName)
	if err != nil || res != (Result{}) {
		t.Fatalf("Reconcile = %+v, %v", res, err)
	}
	if n := e.writes(); n != 0 {
		t.Errorf("writes = %d: the operator touched a RangerJob that is not its to finalize", n)
	}
	for _, op := range []string{"GetJobStatus", "ListAPIKeys", "DeleteJob"} {
		if e.ranger.callCount(op) != 0 {
			t.Errorf("%s called", op)
		}
	}
}

func TestFinalizeDeletedWhileInvalidStillCleansUp(t *testing.T) {
	e := synced(t, nil)
	e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) { rj.Generation = 2; rj.Spec.TaskTTL = "garbage" })
	e.markDeleted(testNS, testName)
	e.mustReconcile(testNS, testName)
	if e.ranger.findJob(testNS, testName) != nil || len(e.ranger.activeKeys()) != 0 || e.hasFinalizer() {
		t.Error("an invalid RangerJob that was being deleted was not cleaned up")
	}
}
