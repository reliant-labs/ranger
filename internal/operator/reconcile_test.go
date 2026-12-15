package operator

import (
	"context"
	"strings"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	apikeysv1 "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

const (
	testNS      = "shop"
	testName    = "cart"
	testUID     = "uid-1"
	testSecret  = "cart-ranger-proxy"
	testKeyName = "rangerjob/default/uid-1/cart-ranger-proxy"
)

// cartJob is the RangerJob of the design's example: Kubernetes membership and
// one proxy credential.
func cartJob(edit func(*v1alpha1.RangerJob)) *v1alpha1.RangerJob {
	return mkRJ(testNS, testName, testUID, func(rj *v1alpha1.RangerJob) {
		rj.Spec.MembershipSource = v1alpha1.MembershipKubernetes
		rj.Spec.LoadSource = "router"
		rj.Spec.Credentials = []v1alpha1.Credential{{Role: v1alpha1.RoleProxy, SecretName: testSecret}}
		if edit != nil {
			edit(rj)
		}
	})
}

func unavailable() error { return connect.NewError(connect.CodeUnavailable, "ranger is down") }

func TestReconcileUnknownRangerJobIsDone(t *testing.T) {
	e := newEnv(t)
	res, err := e.reconcile(testNS, "nope")
	if err != nil || res != (Result{}) {
		t.Fatalf("Reconcile = %+v, %v; want zero, nil", res, err)
	}
}

func TestReconcileCreatesJobCredentialsAndStatus(t *testing.T) {
	e := newEnv(t)
	e.addRJ(cartJob(func(rj *v1alpha1.RangerJob) { rj.Spec.Description = "the cart" }))

	res := e.mustReconcile(testNS, testName)
	if res.RequeueAfter != 30*time.Second {
		t.Errorf("RequeueAfter = %v, want the resync interval", res.RequeueAfter)
	}

	job := e.ranger.findJob(testNS, testName)
	if job == nil {
		t.Fatal("job was not created")
	}
	if job.Description != "the cart" || job.Spec.LoadSource != "router" || job.Spec.MembershipSource != "kubernetes" {
		t.Errorf("job = %v", job)
	}
	if got := job.Spec.MembershipSourceParams.AsMap(); got["namespace"] != testNS || got["service"] != testName {
		t.Errorf("membership params = %v", got)
	}
	wantLabels := map[string]string{
		v1alpha1.JobLabelManagedBy: "ranger-operator", v1alpha1.JobLabelOwnerUID: testUID,
		v1alpha1.JobLabelOwnerNamespace: testNS, v1alpha1.LabelOperatorInstance: testInstance,
	}
	if len(job.Labels) != len(wantLabels) {
		t.Errorf("labels = %v", job.Labels)
	}
	for k, v := range wantLabels {
		if job.Labels[k] != v {
			t.Errorf("label %s = %q, want %q", k, job.Labels[k], v)
		}
	}

	// A minted, job-scoped key in the Secret.
	keys := e.ranger.activeKeys()
	if len(keys) != 1 || keys[0].Name != testKeyName || keys[0].Role != apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY || keys[0].JobId != job.Id {
		t.Fatalf("keys = %v", keys)
	}
	sec := e.readSecret(testNS, testSecret)
	if sec == nil {
		t.Fatal("Secret not created")
	}
	if !strings.HasPrefix(secretKey(sec), "fk_"+keys[0].Prefix) {
		t.Errorf("Secret key does not match the minted key's prefix %q", keys[0].Prefix)
	}
	if sec.Annotations[v1alpha1.AnnotationKeyPrefix] != keys[0].Prefix {
		t.Errorf("key-prefix annotation = %q", sec.Annotations[v1alpha1.AnnotationKeyPrefix])
	}
	for k, want := range map[string]string{
		v1alpha1.SecretKeyURL: testAdvertiseURL, v1alpha1.SecretKeyNamespace: testNS, v1alpha1.SecretKeyJob: testName,
	} {
		if got := string(sec.Data[k]); got != want {
			t.Errorf("Secret %s = %q, want %q", k, got, want)
		}
	}
	if sec.Labels[v1alpha1.LabelManagedBy] != v1alpha1.ManagedBy || sec.Labels[v1alpha1.LabelRangerJobUID] != testUID {
		t.Errorf("Secret labels = %v", sec.Labels)
	}
	if string(sec.Type) != "Opaque" {
		t.Errorf("Secret type = %q", sec.Type)
	}
	if len(sec.OwnerReferences) != 1 {
		t.Fatalf("owner references = %v", sec.OwnerReferences)
	}
	or := sec.OwnerReferences[0]
	if or.APIVersion != v1alpha1.APIVersion || or.Kind != "RangerJob" || or.Name != testName || string(or.UID) != testUID ||
		or.Controller == nil || !*or.Controller || or.BlockOwnerDeletion == nil || !*or.BlockOwnerDeletion {
		t.Errorf("owner reference = %+v", or)
	}

	// Status: synced, no assignment yet.
	rj := e.readRJ(testNS, testName)
	if len(rj.Finalizers) != 1 || rj.Finalizers[0] != v1alpha1.Finalizer(testInstance) {
		t.Errorf("finalizers = %v", rj.Finalizers)
	}
	e.wantCondition(rj, v1alpha1.ConditionSynced, metav1.ConditionTrue, v1alpha1.ReasonSynced)
	e.wantCondition(rj, v1alpha1.ConditionReady, metav1.ConditionFalse, v1alpha1.ReasonNoAssignment)
	if rj.Status.ObservedGeneration != 1 || rj.Status.Job == nil || rj.Status.Job.ID != job.Id || rj.Status.Job.Name != testName {
		t.Errorf("status = %+v", rj.Status)
	}
	if len(rj.Status.Credentials) != 1 || rj.Status.Credentials[0].KeyPrefix != keys[0].Prefix || rj.Status.Credentials[0].Role != "proxy" {
		t.Errorf("status.credentials = %+v", rj.Status.Credentials)
	}
	if !hasEvent(e.events(), "Normal", "JobCreated") {
		t.Error("no JobCreated event")
	}

	// The job gets an assignment and live tasks: Ready.
	e.ranger.setTasks(job.Id, 42, liveTask("a"), liveTask("b"), &jobsv1.TaskStatus{TaskId: "c", Live: false})
	e.mustReconcile(testNS, testName)
	rj = e.readRJ(testNS, testName)
	e.wantCondition(rj, v1alpha1.ConditionReady, metav1.ConditionTrue, v1alpha1.ReasonLive)
	if rj.Status.Generation != 42 || rj.Status.Leader != "ranger-0" || rj.Status.Tasks != 3 || rj.Status.LiveTasks != 2 {
		t.Errorf("status = %+v", rj.Status)
	}
	if rj.Status.Imbalance == nil || *rj.Status.Imbalance != 1.04 {
		t.Errorf("imbalance = %v", rj.Status.Imbalance)
	}
	if got := e.ranger.callCount("CreateJob"); got != 1 {
		t.Errorf("CreateJob calls = %d", got)
	}

	// An assignment with no live task is NoLiveTasks.
	e.ranger.setTasks(job.Id, 43, &jobsv1.TaskStatus{TaskId: "a", Live: false})
	e.mustReconcile(testNS, testName)
	e.wantCondition(e.readRJ(testNS, testName), v1alpha1.ConditionReady, metav1.ConditionFalse, v1alpha1.ReasonNoLiveTasks)
}

func TestReconcileFinalizerIsAddedBeforeAnythingIsCreatedInRanger(t *testing.T) {
	e := newEnv(t)
	e.addRJ(cartJob(nil))
	e.ranger.failOp("CreateJob", unavailable())

	if _, err := e.reconcile(testNS, testName); err == nil {
		t.Fatal("want the CreateJob failure returned")
	}
	if rj := e.readRJ(testNS, testName); len(rj.Finalizers) != 1 {
		t.Fatalf("finalizers = %v: the finalizer must be in place before Ranger is written", rj.Finalizers)
	}
}

func TestReconcileStatusIsNotRewrittenWhenUnchanged(t *testing.T) {
	e := newEnv(t)
	e.addRJ(cartJob(nil))
	e.settle(testNS, testName)

	e.kube.ClearActions()
	e.clock.Step(5 * time.Minute) // time passing alone must not touch the status
	res := e.mustReconcile(testNS, testName)
	if res.RequeueAfter != 30*time.Second {
		t.Errorf("RequeueAfter = %v", res.RequeueAfter)
	}
	if n := e.writes(); n != 0 {
		t.Errorf("a quiet reconcile wrote to the API server %d times: %v", n, e.kube.Actions())
	}
	if n := e.ranger.callCount("CreateAPIKey"); n != 1 {
		t.Errorf("keys minted = %d, want 1", n)
	}
}

func TestReconcileTransitionTimeIsKeptWhileStatusHolds(t *testing.T) {
	e := newEnv(t)
	e.addRJ(cartJob(nil))
	e.settle(testNS, testName)
	before := e.condition(e.readRJ(testNS, testName), v1alpha1.ConditionSynced).LastTransitionTime

	// A change that does not flip Synced (the tasks appear) rewrites the status
	// but keeps the Synced transition time.
	e.clock.Step(time.Hour)
	job := e.ranger.findJob(testNS, testName)
	e.ranger.setTasks(job.Id, 1, liveTask("a"))
	e.mustReconcile(testNS, testName)
	rj := e.readRJ(testNS, testName)
	if got := e.condition(rj, v1alpha1.ConditionSynced).LastTransitionTime; !got.Equal(&before) {
		t.Errorf("Synced transition time moved from %v to %v", before, got)
	}
	if got := e.condition(rj, v1alpha1.ConditionReady).LastTransitionTime; got.Equal(&before) {
		t.Errorf("Ready transition time did not move although Ready flipped")
	}
}

func TestReconcileInvalidSpecMakesNoRangerCalls(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*v1alpha1.RangerJob)
		want string
	}{
		{"replicas", func(rj *v1alpha1.RangerJob) {
			rj.Spec.MinReplicas, rj.Spec.MaxReplicas = ptr.To(int32(3)), ptr.To(int32(2))
		}, "minReplicas"},
		{"duration", func(rj *v1alpha1.RangerJob) { rj.Spec.TaskTTL = "soon" }, "taskTTL"},
		{"job namespace without override", func(rj *v1alpha1.RangerJob) { rj.Spec.JobNamespace = "prod" }, "allow-job-namespace-override"},
		{"bad name", func(rj *v1alpha1.RangerJob) { rj.Name = "Cart.v2" }, "jobName"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			rj := cartJob(tc.edit)
			e.addRJ(rj)
			res, err := e.reconcile(rj.Namespace, rj.Name)
			if err != nil {
				t.Fatalf("a refusal must not be returned as an error (it would be retried with backoff): %v", err)
			}
			if res.RequeueAfter != 30*time.Second {
				t.Errorf("RequeueAfter = %v, want the resync interval", res.RequeueAfter)
			}
			for _, op := range []string{"GetJobStatus", "CreateJob", "UpdateJob", "DeleteJob", "CreateAPIKey", "ListAPIKeys", "RevokeAPIKey"} {
				if n := e.ranger.callCount(op); n != 0 {
					t.Errorf("%s called %d times for an invalid spec", op, n)
				}
			}
			got := e.readRJ(rj.Namespace, rj.Name)
			e.wantCondition(got, v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonInvalidSpec)
			e.wantCondition(got, v1alpha1.ConditionReady, metav1.ConditionFalse, v1alpha1.ReasonNotSynced)
			if !strings.Contains(got.Status.LastError, tc.want) {
				t.Errorf("lastError = %q, want it to mention %q", got.Status.LastError, tc.want)
			}
			if got.Status.ObservedGeneration != 0 {
				t.Errorf("observedGeneration = %d, want it unset until synced", got.Status.ObservedGeneration)
			}
			if !hasEvent(e.events(), "Warning", "InvalidSpec") {
				t.Error("no InvalidSpec warning event")
			}
		})
	}
}

func TestReconcileJobNamespaceOverride(t *testing.T) {
	e := newEnv(t, withAllowNamespaceOverride())
	e.addRJ(cartJob(func(rj *v1alpha1.RangerJob) { rj.Spec.JobNamespace = "prod"; rj.Spec.JobName = "cart-v2" }))
	e.settle(testNS, testName)

	if e.ranger.findJob("prod", "cart-v2") == nil || e.ranger.findJob(testNS, testName) != nil {
		t.Fatal("the job must be created at prod/cart-v2 only")
	}
	sec := e.readSecret(testNS, testSecret)
	if string(sec.Data[v1alpha1.SecretKeyNamespace]) != "prod" || string(sec.Data[v1alpha1.SecretKeyJob]) != "cart-v2" {
		t.Errorf("Secret job = %s/%s", sec.Data[v1alpha1.SecretKeyNamespace], sec.Data[v1alpha1.SecretKeyJob])
	}
	job := e.ranger.findJob("prod", "cart-v2")
	if got := job.Spec.MembershipSourceParams.AsMap(); got["namespace"] != testNS {
		t.Errorf("the membership namespace must stay the RangerJob's own, got %v", got)
	}
	e.wantCondition(e.readRJ(testNS, testName), v1alpha1.ConditionSynced, metav1.ConditionTrue, v1alpha1.ReasonSynced)
}

func TestReconcileDefaultNamespaceIsNormalized(t *testing.T) {
	e := newEnv(t)
	rj := mkRJ("default", "svc", "uid-d", nil)
	e.addRJ(rj)
	e.settle("default", "svc")
	if e.ranger.findJob("default", "svc") == nil {
		t.Fatal("job missing")
	}
	// A second reconcile finds the job it created (GetJobStatus normalizes) and
	// does not try to create it again.
	e.mustReconcile("default", "svc")
	if n := e.ranger.callCount("CreateJob"); n != 1 {
		t.Errorf("CreateJob calls = %d", n)
	}
}

func TestReconcileAdoption(t *testing.T) {
	storedSpec := func() *jobsv1.JobSpec {
		return &jobsv1.JobSpec{Balancer: "uniform", LoadSource: "rangelet"}
	}

	t.Run("refused without the annotation", func(t *testing.T) {
		e := newEnv(t)
		job := e.ranger.seedJob(testNS, testName, storedSpec(), map[string]string{"team": "x", v1alpha1.JobLabelAdoptableBy: testUID})
		e.addRJ(cartJob(nil))
		res, err := e.reconcile(testNS, testName)
		if err != nil || res.RequeueAfter != 30*time.Second {
			t.Fatalf("Reconcile = %+v, %v", res, err)
		}
		e.wantCondition(e.readRJ(testNS, testName), v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonAdoptionRefused)
		after := e.ranger.findJob(testNS, testName)
		if !proto.Equal(after, job) {
			t.Errorf("the job was changed: %v", after)
		}
		for _, op := range []string{"UpdateJob", "DeleteJob", "CreateAPIKey"} {
			if n := e.ranger.callCount(op); n != 0 {
				t.Errorf("%s called %d times", op, n)
			}
		}
		if e.readSecret(testNS, testSecret) != nil {
			t.Error("a Secret was created for a refused job")
		}
	})

	t.Run("adopted with the annotation", func(t *testing.T) {
		e := newEnv(t)
		job := e.ranger.seedJob(testNS, testName, storedSpec(), map[string]string{"team": "x", v1alpha1.JobLabelAdoptableBy: testUID})
		e.addRJ(cartJob(func(rj *v1alpha1.RangerJob) {
			rj.Annotations = map[string]string{v1alpha1.AnnotationAdopt: "true"}
		}))
		e.settle(testNS, testName)

		after := e.ranger.findJob(testNS, testName)
		if after.Id != job.Id {
			t.Fatal("the job was recreated instead of adopted")
		}
		if after.Labels[v1alpha1.JobLabelOwnerUID] != testUID || after.Labels["team"] != "x" {
			t.Errorf("labels = %v", after.Labels)
		}
		if after.Spec.Balancer != "" || after.Spec.LoadSource != "router" || after.Spec.MembershipSource != "kubernetes" {
			t.Errorf("the adopted job was not rewritten to the spec: %v", after.Spec)
		}
		e.wantCondition(e.readRJ(testNS, testName), v1alpha1.ConditionSynced, metav1.ConditionTrue, v1alpha1.ReasonSynced)
		evs := e.events()
		if !hasEvent(evs, "Normal", "JobAdopted") || hasEvent(evs, "Warning", "DriftReverted") {
			t.Errorf("events = %v", evs)
		}
		if len(e.ranger.activeKeys()) != 1 {
			t.Error("credentials were not minted for the adopted job")
		}
	})

	t.Run("owned elsewhere is refused even with the annotation", func(t *testing.T) {
		e := newEnv(t)
		job := e.ranger.seedJob(testNS, testName, storedSpec(), map[string]string{
			v1alpha1.JobLabelManagedBy: "ranger-operator", v1alpha1.JobLabelOwnerUID: "someone-else",
			v1alpha1.JobLabelOwnerNamespace: "other", v1alpha1.LabelOperatorInstance: testInstance,
		})
		e.addRJ(cartJob(func(rj *v1alpha1.RangerJob) {
			rj.Annotations = map[string]string{v1alpha1.AnnotationAdopt: "true"}
		}))
		res, err := e.reconcile(testNS, testName)
		if err != nil || res.RequeueAfter != 30*time.Second {
			t.Fatalf("Reconcile = %+v, %v", res, err)
		}
		rj := e.readRJ(testNS, testName)
		e.wantCondition(rj, v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonOwnedElsewhere)
		if !strings.Contains(rj.Status.LastError, "someone-else") {
			t.Errorf("lastError = %q, want the other owner named", rj.Status.LastError)
		}
		if !proto.Equal(e.ranger.findJob(testNS, testName), job) {
			t.Error("the job was changed")
		}
		if e.ranger.callCount("UpdateJob")+e.ranger.callCount("CreateAPIKey") != 0 {
			t.Error("the operator wrote to Ranger for a job someone else owns")
		}
	})
}

func TestReconcileDrift(t *testing.T) {
	t.Run("an out-of-band change is reverted, reported and other labels are kept", func(t *testing.T) {
		e := newEnv(t)
		e.addRJ(cartJob(func(rj *v1alpha1.RangerJob) { rj.Spec.Description = "the cart" }))
		e.settle(testNS, testName)
		job := e.ranger.findJob(testNS, testName)
		e.events()

		e.ranger.setJob(job.Id, func(j *jobsv1.Job) {
			j.Description = "edited with curl"
			j.Spec.Balancer = "uniform"
			j.Labels["team"] = "payments"
		})
		e.mustReconcile(testNS, testName)

		got := e.ranger.findJob(testNS, testName)
		if got.Id != job.Id || got.Description != "the cart" || got.Spec.Balancer != "" {
			t.Errorf("drift was not reverted: %v", got)
		}
		if got.Labels["team"] != "payments" || got.Labels[v1alpha1.JobLabelOwnerUID] != testUID {
			t.Errorf("labels = %v: other labels must be kept and ours restored", got.Labels)
		}
		if evs := e.events(); !hasEvent(evs, "Warning", "DriftReverted") {
			t.Errorf("events = %v, want DriftReverted", evs)
		}
		if n := e.ranger.callCount("UpdateJob"); n != 1 {
			t.Errorf("UpdateJob calls = %d", n)
		}
	})

	t.Run("removing an operator label is drift", func(t *testing.T) {
		e := newEnv(t)
		e.addRJ(cartJob(nil))
		e.settle(testNS, testName)
		job := e.ranger.findJob(testNS, testName)
		e.ranger.setJob(job.Id, func(j *jobsv1.Job) { delete(j.Labels, v1alpha1.JobLabelOwnerNamespace) })
		// With the owner-uid label intact the job is still ours; the missing
		// label is put back.
		e.mustReconcile(testNS, testName)
		if got := e.ranger.findJob(testNS, testName); got.Labels[v1alpha1.JobLabelOwnerNamespace] != testNS {
			t.Errorf("labels = %v", got.Labels)
		}
	})

	t.Run("a spec edit is propagated without a drift event", func(t *testing.T) {
		e := newEnv(t)
		e.addRJ(cartJob(nil))
		e.settle(testNS, testName)
		e.events()

		e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) {
			rj.Generation = 2
			rj.Spec.Balancer = "uniform"
			rj.Spec.Description = "v2"
			rj.Spec.TaskTTL = "20s"
		})
		e.mustReconcile(testNS, testName)

		got := e.ranger.findJob(testNS, testName)
		if got.Spec.Balancer != "uniform" || got.Description != "v2" || got.Spec.TaskTtl.AsDuration() != 20*time.Second {
			t.Errorf("job = %v", got)
		}
		if evs := e.events(); hasEvent(evs, "Warning", "DriftReverted") {
			t.Errorf("a spec edit was reported as drift: %v", evs)
		}
		if g := e.readRJ(testNS, testName).Status.ObservedGeneration; g != 2 {
			t.Errorf("observedGeneration = %d", g)
		}
	})

	t.Run("a LEASED job's resolved defaults are not drift", func(t *testing.T) {
		e := newEnv(t)
		e.addRJ(cartJob(func(rj *v1alpha1.RangerJob) {
			rj.Spec.MembershipSource, rj.Spec.LoadSource = "", ""
			rj.Spec.Consistency = v1alpha1.ConsistencyLeased
		}))
		e.settle(testNS, testName)
		job := e.ranger.findJob(testNS, testName)
		if job.Spec.LeaseDuration == nil || job.Spec.TaskTtl == nil {
			t.Fatalf("the fake did not resolve the lease defaults: %v", job.Spec)
		}
		e.ranger.resetCalls()
		e.mustReconcile(testNS, testName)
		if n := e.ranger.callCount("UpdateJob"); n != 0 {
			t.Errorf("UpdateJob called %d times: the stored lease_duration/task_ttl are not drift", n)
		}
		// An explicit task_ttl in the CR still wins (it may change).
		e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) { rj.Generation = 2; rj.Spec.TaskTTL = "30s" })
		e.mustReconcile(testNS, testName)
		got := e.ranger.findJob(testNS, testName)
		if got.Spec.TaskTtl.AsDuration() != 30*time.Second || got.Spec.LeaseDuration.AsDuration() != job.Spec.LeaseDuration.AsDuration() {
			t.Errorf("spec = %v", got.Spec)
		}
	})

	t.Run("an unset consistency equals a stored EVENTUAL", func(t *testing.T) {
		e := newEnv(t)
		e.addRJ(cartJob(nil))
		e.settle(testNS, testName)
		job := e.ranger.findJob(testNS, testName)
		e.ranger.setJob(job.Id, func(j *jobsv1.Job) {
			j.Spec.Consistency = sharedv1.ConsistencyMode_CONSISTENCY_MODE_EVENTUAL
			j.Spec.Hash = sharedv1.HashFunction_HASH_FUNCTION_XXH64_63
		})
		e.ranger.resetCalls()
		e.mustReconcile(testNS, testName)
		if n := e.ranger.callCount("UpdateJob"); n != 0 {
			t.Errorf("UpdateJob called %d times for defaults spelled out", n)
		}
	})
}

func TestReconcileFixedFieldConflict(t *testing.T) {
	owned := map[string]string{
		v1alpha1.JobLabelManagedBy: "ranger-operator", v1alpha1.JobLabelOwnerUID: testUID,
		v1alpha1.JobLabelOwnerNamespace: testNS, v1alpha1.LabelOperatorInstance: testInstance,
	}
	for _, tc := range []struct {
		name   string
		stored *jobsv1.JobSpec
		edit   func(*v1alpha1.RangerJob)
		field  string
	}{
		{"consistency", &jobsv1.JobSpec{}, func(rj *v1alpha1.RangerJob) { rj.Spec.Consistency = v1alpha1.ConsistencyLeased }, "consistency"},
		{"consistency back", &jobsv1.JobSpec{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED}, nil, "consistency"},
		{"hash", &jobsv1.JobSpec{}, func(rj *v1alpha1.RangerJob) { rj.Spec.Hash = v1alpha1.HashPrehashed }, "hash"},
		{"lease duration", &jobsv1.JobSpec{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED, LeaseDuration: durationpb.New(10 * time.Second)},
			func(rj *v1alpha1.RangerJob) {
				rj.Spec.Consistency, rj.Spec.LeaseDuration = v1alpha1.ConsistencyLeased, "5s"
			}, "leaseDuration"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.ranger.seedJob(testNS, testName, tc.stored, owned)
			e.addRJ(cartJob(func(rj *v1alpha1.RangerJob) {
				rj.Spec.MembershipSource, rj.Spec.LoadSource = "", ""
				if tc.edit != nil {
					tc.edit(rj)
				}
			}))
			res, err := e.reconcile(testNS, testName)
			if err != nil || res.RequeueAfter != 30*time.Second {
				t.Fatalf("Reconcile = %+v, %v", res, err)
			}
			rj := e.readRJ(testNS, testName)
			e.wantCondition(rj, v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonFixedFieldConflict)
			if !strings.Contains(rj.Status.LastError, tc.field) {
				t.Errorf("lastError = %q, want %q named", rj.Status.LastError, tc.field)
			}
			if n := e.ranger.callCount("UpdateJob"); n != 0 {
				t.Errorf("UpdateJob called %d times for a field the server would refuse", n)
			}
		})
	}
}

func TestReconcileServerRefusalIsRejected(t *testing.T) {
	t.Run("on create", func(t *testing.T) {
		e := newEnv(t)
		e.addRJ(cartJob(nil))
		e.ranger.failOp("CreateJob", connect.NewError(connect.CodeInvalidArgument, "balancer_params.move_churn must be below 1"))
		res, err := e.reconcile(testNS, testName)
		if err != nil || res.RequeueAfter != 30*time.Second {
			t.Fatalf("Reconcile = %+v, %v", res, err)
		}
		rj := e.readRJ(testNS, testName)
		e.wantCondition(rj, v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonRejected)
		if !strings.Contains(rj.Status.LastError, "move_churn must be below 1") {
			t.Errorf("lastError = %q, want the server's message", rj.Status.LastError)
		}
		if e.ranger.callCount("CreateAPIKey") != 0 {
			t.Error("keys were minted for a job that was refused")
		}
	})
	t.Run("on update", func(t *testing.T) {
		e := newEnv(t)
		e.addRJ(cartJob(nil))
		e.settle(testNS, testName)
		e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) { rj.Generation = 2; rj.Spec.Balancer = "no-such" })
		e.ranger.failOp("UpdateJob", connect.NewError(connect.CodeFailedPrecondition, "unknown balancer no-such"))
		if _, err := e.reconcile(testNS, testName); err != nil {
			t.Fatal(err)
		}
		rj := e.readRJ(testNS, testName)
		e.wantCondition(rj, v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonRejected)
		if !strings.Contains(rj.Status.LastError, "unknown balancer no-such") || rj.Status.ObservedGeneration != 1 {
			t.Errorf("status = %+v", rj.Status)
		}
	})
}

func TestReconcileRangerUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		reason string
	}{
		{"unavailable", connect.NewError(connect.CodeUnavailable, "down"), v1alpha1.ReasonRangerUnavailable},
		{"deadline exceeded", connect.NewError(connect.CodeDeadlineExceeded, "slow"), v1alpha1.ReasonRangerUnavailable},
		{"internal", connect.NewError(connect.CodeInternal, "boom"), v1alpha1.ReasonRangerUnavailable},
		{"unknown", connect.NewError(connect.CodeUnknown, "?"), v1alpha1.ReasonRangerUnavailable},
		{"resource exhausted", connect.NewError(connect.CodeResourceExhausted, "busy"), v1alpha1.ReasonRangerUnavailable},
		{"aborted", connect.NewError(connect.CodeAborted, "retry"), v1alpha1.ReasonRangerUnavailable},
		{"unauthenticated", connect.NewError(connect.CodeUnauthenticated, "bad key"), v1alpha1.ReasonUnauthorized},
		{"permission denied", connect.NewError(connect.CodePermissionDenied, "not admin"), v1alpha1.ReasonUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.addRJ(cartJob(nil))
			e.settle(testNS, testName)
			job := e.ranger.findJob(testNS, testName)
			e.ranger.setTasks(job.Id, 5, liveTask("a"))
			e.mustReconcile(testNS, testName)
			keys := e.ranger.activeKeys()
			secret := secretKey(e.readSecret(testNS, testSecret))
			e.kube.ClearActions()

			e.ranger.failEverything(tc.err)
			e.clock.Step(time.Minute)
			if _, err := e.reconcile(testNS, testName); err == nil {
				t.Fatal("a transient failure must be returned so the controller backs off")
			}
			rj := e.readRJ(testNS, testName)
			e.wantCondition(rj, v1alpha1.ConditionSynced, metav1.ConditionFalse, tc.reason)
			e.wantCondition(rj, v1alpha1.ConditionReady, metav1.ConditionFalse, v1alpha1.ReasonNotSynced)
			if rj.Status.LastError == "" {
				t.Error("lastError is empty")
			}

			// Nothing was deleted or replaced because Ranger was unreachable.
			if e.ranger.findJob(testNS, testName) == nil || len(e.ranger.activeKeys()) != len(keys) {
				t.Error("state in Ranger changed on a transient failure")
			}
			if sec := e.readSecret(testNS, testSecret); sec == nil || secretKey(sec) != secret {
				t.Error("the Secret changed on a transient failure")
			}
			if n := e.actions("delete", "secrets", ""); n != 0 {
				t.Errorf("%d Secrets deleted", n)
			}
			if n := e.ranger.callCount("DeleteJob") + e.ranger.callCount("RevokeAPIKey"); n != 0 {
				t.Errorf("%d deletions in Ranger", n)
			}

			// Ranger comes back: the RangerJob recovers on its own.
			e.ranger.failEverything(nil)
			e.mustReconcile(testNS, testName)
			rj = e.readRJ(testNS, testName)
			e.wantCondition(rj, v1alpha1.ConditionSynced, metav1.ConditionTrue, v1alpha1.ReasonSynced)
			e.wantCondition(rj, v1alpha1.ConditionReady, metav1.ConditionTrue, v1alpha1.ReasonLive)
			if rj.Status.LastError != "" {
				t.Errorf("lastError = %q after recovery", rj.Status.LastError)
			}
		})
	}
}

func TestReconcileOneTimeoutPerRangerCall(t *testing.T) {
	// A hung Ranger cannot hold a worker forever: each call carries a deadline.
	e := newEnv(t)
	e.addRJ(cartJob(nil))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := e.r.Reconcile(ctx, testNS, testName); err == nil {
		t.Fatal("a cancelled context must fail the reconcile")
	}
	if e.ranger.findJob(testNS, testName) != nil {
		t.Error("a job was created with a cancelled context")
	}
}

func TestReconcileCreateRaceIsRetriedAtOnce(t *testing.T) {
	// CreateJob says AlreadyExists but the job is not readable (it was deleted
	// again, or the replica lagged): nothing is overwritten and the reconcile
	// runs again immediately instead of backing off.
	e := newEnv(t)
	e.addRJ(cartJob(nil))
	e.ranger.failOp("CreateJob", connect.NewError(connect.CodeAlreadyExists, "job exists"))
	res, err := e.reconcile(testNS, testName)
	if err != nil || res.RequeueAfter <= 0 || res.RequeueAfter >= time.Second {
		t.Fatalf("Reconcile = %+v, %v; want an immediate requeue", res, err)
	}
	if e.ranger.callCount("UpdateJob")+e.ranger.callCount("DeleteJob")+e.ranger.callCount("CreateAPIKey") != 0 {
		t.Error("the operator wrote to Ranger after losing a create race")
	}
}
