package operator

import (
	"errors"
	"strings"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"

	apikeysv1 "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

// Tests for the review of PR #22 (docs/design/operator.md, "Revisions after
// review"). Each H and M test fails on the first version of the operator.

func quotaExceeded() error {
	return apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "x", errors.New("exceeded quota"))
}

// ---- H1: a failed Secret write never leaks keys without bound ----

func TestH1FailedSecretWriteRevokesTheMintedKey(t *testing.T) {
	e := newEnv(t)
	e.addRJ(cartJob(nil))
	e.failKube("create", "secrets", "", quotaExceeded())

	for i := 0; i < 10; i++ {
		e.clock.Step(time.Second)
		if _, err := e.reconcile(testNS, testName); err == nil {
			t.Fatalf("reconcile %d: want the Secret failure returned for backoff", i)
		}
	}
	if n := len(e.ranger.activeKeys()); n > 2 {
		t.Errorf("%d keys alive after 10 failed Secret writes; a key whose Secret cannot be written must be revoked, not leaked", n)
	}
	e.ranger.mu.Lock()
	minted := len(e.ranger.minted)
	e.ranger.mu.Unlock()
	if minted < 10 {
		t.Errorf("only %d keys minted: the scenario did not retry", minted)
	}
}

func TestH1SweepCollectsAKeyWhoseImmediateRevokeFailed(t *testing.T) {
	e := newEnv(t)
	e.addRJ(cartJob(nil))
	e.failKube("create", "secrets", "", quotaExceeded())
	e.ranger.failOp("RevokeAPIKey", unavailable())
	_, _ = e.reconcile(testNS, testName)
	if n := len(e.ranger.activeKeys()); n != 1 {
		t.Fatalf("setup: %d keys alive, want the one whose revoke failed", n)
	}

	e.ranger.failOp("RevokeAPIKey", nil)
	e.clock.Step(3 * time.Minute)
	_, _ = e.reconcile(testNS, testName)
	if n := len(e.ranger.activeKeys()); n != 0 {
		t.Errorf("%d keys alive: the sweep must run even when a credential failed", n)
	}
}

func TestH1SweepRunsWhenACredentialFailsOrIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name    string
		breakIt func(e *env)
	}{
		{"kubernetes failure", func(e *env) { e.failKube("create", "secrets", "", quotaExceeded()) }},
		{"foreign secret", func(e *env) {
			e.putSecret(secretOf(testSecret, nil))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.addRJ(cartJob(nil))
			e.mustReconcile(testNS, testName) // job exists (and, below, so does the stray key)
			job := e.ranger.findJob(testNS, testName)
			stray := e.ranger.addKey(testKeyName+"x", apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, job.Id, e.clock.Now().Add(-10*time.Minute))
			e.deleteSecret(testNS, testSecret)
			tc.breakIt(e)

			_, _ = e.reconcile(testNS, testName)
			if !e.revoked(stray) {
				t.Error("an old orphan survived a reconcile in which a credential failed")
			}
		})
	}
}

func TestH1AllPagesOfTheKeyListAreWalked(t *testing.T) {
	e := synced(t, nil)
	job := e.ranger.findJob(testNS, testName)
	// Older keys of this RangerJob push its live key onto a later page.
	for i := 0; i < 5; i++ {
		e.ranger.addKey("rangerjob/default/uid-1/old", apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, job.Id, e.clock.Now().Add(-time.Duration(10+i)*time.Minute))
	}
	e.ranger.limitPages(2)
	e.ranger.resetCalls()

	e.mustReconcile(testNS, testName)
	if n := e.ranger.callCount("CreateAPIKey"); n != 0 {
		t.Errorf("CreateAPIKey calls = %d: the live key is on page 3 and was not seen, so it was re-minted", n)
	}
	if n := e.ranger.callCount("ListAPIKeys"); n < 3 {
		t.Errorf("ListAPIKeys calls = %d, want every page", n)
	}
}

func TestH1FinalizeWalksMorePagesThanOne(t *testing.T) {
	e := synced(t, nil)
	job := e.ranger.findJob(testNS, testName)
	for i := 0; i < 7; i++ {
		e.ranger.addKey(testKeyName, apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, job.Id, e.clock.Now().Add(-time.Duration(i+1)*time.Hour))
	}
	e.ranger.limitPages(3)

	e.markDeleted(testNS, testName)
	e.mustReconcile(testNS, testName)
	if n := len(e.ranger.activeKeys()); n != 0 {
		t.Errorf("%d keys still valid after finalization: it must revoke page by page", n)
	}
	if e.hasFinalizer() {
		t.Error("the finalizer was not removed")
	}
}

// ---- H2: names of any length ----

func longNamed(edit func(*v1alpha1.RangerJob)) *v1alpha1.RangerJob {
	return mkRJ(testNS, strings.Repeat("a", 200), testUID, func(rj *v1alpha1.RangerJob) {
		rj.Spec.JobName = "cart"
		rj.Spec.Credentials = []v1alpha1.Credential{{Role: v1alpha1.RoleProxy, SecretName: testSecret}}
		if edit != nil {
			edit(rj)
		}
	})
}

func TestH2ALongNameWithJobNameReconcilesToReady(t *testing.T) {
	e := newEnv(t)
	rj := longNamed(nil)
	e.addRJ(rj)
	e.settle(rj.Namespace, rj.Name)
	job := e.ranger.findJob(testNS, "cart")
	if job == nil {
		t.Fatal("job not created")
	}
	e.ranger.setTasks(job.Id, 1, liveTask("a"))
	e.mustReconcile(rj.Namespace, rj.Name)
	got := e.readRJ(rj.Namespace, rj.Name)
	e.wantCondition(got, v1alpha1.ConditionSynced, metav1.ConditionTrue, v1alpha1.ReasonSynced)
	e.wantCondition(got, v1alpha1.ConditionReady, metav1.ConditionTrue, v1alpha1.ReasonLive)
}

func TestH2EveryLabelAndAnnotationTheOperatorWritesIsValid(t *testing.T) {
	e := newEnv(t)
	rj := longNamed(func(rj *v1alpha1.RangerJob) { rj.Annotations = map[string]string{v1alpha1.AnnotationRotate: "x"} })
	e.addRJ(rj)
	e.settle(rj.Namespace, rj.Name)

	checkLabels := func(what string, m map[string]string) {
		t.Helper()
		for k, v := range m {
			if errs := validation.IsQualifiedName(k); len(errs) > 0 {
				t.Errorf("%s label key %q: %v", what, k, errs)
			}
			if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
				t.Errorf("%s label %s=%q: %v", what, k, v, errs)
			}
		}
	}
	checkAnnotations := func(what string, m map[string]string) {
		t.Helper()
		for k := range m {
			if errs := validation.IsQualifiedName(k); len(errs) > 0 {
				t.Errorf("%s annotation key %q: %v", what, k, errs)
			}
		}
	}

	checkLabels("job", e.ranger.findJob(testNS, "cart").Labels)
	sec := e.readSecret(testNS, testSecret)
	checkLabels("Secret", sec.Labels)
	checkAnnotations("Secret", sec.Annotations)
	got := e.readRJ(rj.Namespace, rj.Name)
	checkAnnotations("RangerJob", got.Annotations)
	for _, f := range got.Finalizers {
		if errs := validation.IsQualifiedName(f); len(errs) > 0 {
			t.Errorf("finalizer %q: %v", f, errs)
		}
	}
	if len(got.Finalizers) != 1 {
		t.Errorf("finalizers = %v", got.Finalizers)
	}
}

func TestH2JobLabelsCarryNoNameAndTheInstance(t *testing.T) {
	e := newEnv(t, withInstance("blue"))
	e.addRJ(cartJob(nil))
	e.settle(testNS, testName)
	want := map[string]string{
		v1alpha1.JobLabelManagedBy: v1alpha1.ManagedBy, v1alpha1.JobLabelOwnerUID: testUID,
		v1alpha1.JobLabelOwnerNamespace: testNS, v1alpha1.LabelOperatorInstance: "blue",
	}
	got := e.ranger.findJob(testNS, testName).Labels
	if len(got) != len(want) {
		t.Errorf("labels = %v, want exactly %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("label %s = %q, want %q", k, got[k], v)
		}
	}
	sec := e.readSecret(testNS, testSecret)
	if sec.Labels[v1alpha1.LabelRangerJobUID] != testUID || sec.Labels[v1alpha1.LabelOperatorInstance] != "blue" || sec.Labels[v1alpha1.LabelManagedBy] != v1alpha1.ManagedBy {
		t.Errorf("Secret labels = %v", sec.Labels)
	}
	if keys := e.ranger.activeKeys(); len(keys) != 1 || keys[0].Name != "rangerjob/blue/"+testUID+"/"+testSecret {
		t.Errorf("keys = %v", keys)
	}
}

// ---- M1: adoption needs consent from Ranger's side ----

func adoptCR(annotated bool) func(*v1alpha1.RangerJob) {
	return func(rj *v1alpha1.RangerJob) {
		if annotated {
			rj.Annotations = map[string]string{v1alpha1.AnnotationAdopt: "true"}
		}
	}
}

func TestM1AdoptionNeedsBothTheAnnotationAndTheJobLabel(t *testing.T) {
	for _, tc := range []struct {
		name      string
		annotated bool
		labels    map[string]string
		adopted   bool
	}{
		{"annotation alone is refused", true, map[string]string{"team": "x"}, false},
		{"label alone is refused", false, map[string]string{v1alpha1.JobLabelAdoptableBy: testUID}, false},
		{"both adopt", true, map[string]string{v1alpha1.JobLabelAdoptableBy: testUID, "team": "x"}, true},
		{"a label for another RangerJob is refused", true, map[string]string{v1alpha1.JobLabelAdoptableBy: "someone-else"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			job := e.ranger.seedJob(testNS, testName, &jobsv1.JobSpec{Balancer: "uniform"}, tc.labels)
			e.addRJ(cartJob(adoptCR(tc.annotated)))
			res, err := e.reconcile(testNS, testName)
			if err != nil || res.RequeueAfter != 30*time.Second {
				t.Fatalf("Reconcile = %+v, %v", res, err)
			}
			got := e.ranger.findJob(testNS, testName)
			rj := e.readRJ(testNS, testName)
			if !tc.adopted {
				e.wantCondition(rj, v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonAdoptionRefused)
				want := "ranger job allow-adoption " + testNS + "/" + testName + " --rangerjob-uid " + testUID
				if !strings.Contains(rj.Status.LastError, want) {
					t.Errorf("lastError = %q, want the command %q", rj.Status.LastError, want)
				}
				if !proto.Equal(got, job) {
					t.Errorf("the job was changed: %v", got)
				}
				if e.ranger.callCount("UpdateJob")+e.ranger.callCount("CreateAPIKey") != 0 {
					t.Error("the operator wrote for a refused adoption")
				}
				return
			}
			e.wantCondition(rj, v1alpha1.ConditionSynced, metav1.ConditionTrue, v1alpha1.ReasonSynced)
			if got.Id != job.Id || got.Labels[v1alpha1.JobLabelOwnerUID] != testUID || got.Spec.Balancer != "" {
				t.Errorf("not adopted and rewritten: %v", got)
			}
			if _, still := got.Labels[v1alpha1.JobLabelAdoptableBy]; still {
				t.Errorf("the consent label was not removed: %v", got.Labels)
			}
			if got.Labels["team"] != "x" {
				t.Errorf("other labels lost: %v", got.Labels)
			}
			up := e.ranger.lastUpdate()
			want := map[string]string{v1alpha1.JobLabelOwnerUID: "", v1alpha1.JobLabelAdoptableBy: testUID}
			if up == nil || len(up.ExpectedLabels) != 2 || up.ExpectedLabels[v1alpha1.JobLabelOwnerUID] != "" || up.ExpectedLabels[v1alpha1.JobLabelAdoptableBy] != testUID {
				t.Errorf("adoption update expected_labels = %v, want %v", up.GetExpectedLabels(), want)
			}
		})
	}
}

// ---- M2a: conditional job writes; lost ownership revokes keys ----

func TestM2aEveryJobWriteCarriesTheOwnerPrecondition(t *testing.T) {
	e := synced(t, nil)
	job := e.ranger.findJob(testNS, testName)
	e.ranger.setJob(job.Id, func(j *jobsv1.Job) { j.Description = "edited" })
	e.mustReconcile(testNS, testName)
	up := e.ranger.lastUpdate()
	if up == nil || len(up.ExpectedLabels) != 1 || up.ExpectedLabels[v1alpha1.JobLabelOwnerUID] != testUID {
		t.Errorf("drift update expected_labels = %v, want owner-uid=%s", up.GetExpectedLabels(), testUID)
	}

	e.markDeleted(testNS, testName)
	e.mustReconcile(testNS, testName)
	e.ranger.mu.Lock()
	defer e.ranger.mu.Unlock()
	if len(e.ranger.deletes) != 1 || len(e.ranger.deletes[0].ExpectedLabels) != 1 || e.ranger.deletes[0].ExpectedLabels[v1alpha1.JobLabelOwnerUID] != testUID {
		t.Errorf("delete = %v, want expected_labels owner-uid=%s", e.ranger.deletes, testUID)
	}
}

func TestM2aRetainReleaseCarriesThePrecondition(t *testing.T) {
	e := synced(t, func(rj *v1alpha1.RangerJob) { rj.Spec.DeletionPolicy = v1alpha1.DeletionRetain })
	e.markDeleted(testNS, testName)
	e.mustReconcile(testNS, testName)
	up := e.ranger.lastUpdate()
	if up == nil || up.ExpectedLabels[v1alpha1.JobLabelOwnerUID] != testUID {
		t.Errorf("release expected_labels = %v", up.GetExpectedLabels())
	}
}

func TestM2aOwnershipChangedBetweenReadAndWriteLandsNoWrite(t *testing.T) {
	e := synced(t, nil)
	job := e.ranger.findJob(testNS, testName)
	e.ranger.setJob(job.Id, func(j *jobsv1.Job) { j.Description = "edited out of band" })
	// Another RangerJob takes the job after our read and before our write.
	e.ranger.before("UpdateJob", func() {
		e.ranger.setJob(job.Id, func(j *jobsv1.Job) { j.Labels[v1alpha1.JobLabelOwnerUID] = "someone-else" })
	})

	res, err := e.reconcile(testNS, testName)
	if err != nil || res.RequeueAfter <= 0 || res.RequeueAfter >= time.Second {
		t.Fatalf("Reconcile = %+v, %v; want an immediate requeue to re-read", res, err)
	}
	got := e.ranger.findJob(testNS, testName)
	if got.Description != "edited out of band" || got.Labels[v1alpha1.JobLabelOwnerUID] != "someone-else" {
		t.Errorf("a write landed on a job we no longer own: %v", got)
	}

	// The next reconcile sees the new owner and releases what we minted for it.
	e.mustReconcile(testNS, testName)
	e.wantCondition(e.readRJ(testNS, testName), v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonOwnedElsewhere)
	if n := len(e.ranger.activeKeys()); n != 0 {
		t.Errorf("%d keys alive for a job we do not own", n)
	}
}

func TestM2aLosingOwnershipRevokesTheKeys(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*jobsv1.Job)
		reason string
	}{
		{"owned elsewhere", func(j *jobsv1.Job) { j.Labels[v1alpha1.JobLabelOwnerUID] = "someone-else" }, v1alpha1.ReasonOwnedElsewhere},
		{"unowned", func(j *jobsv1.Job) { j.Labels = map[string]string{} }, v1alpha1.ReasonAdoptionRefused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := synced(t, nil)
			job := e.ranger.findJob(testNS, testName)
			e.ranger.setJob(job.Id, tc.change)
			res, err := e.reconcile(testNS, testName)
			if err != nil || res.RequeueAfter != 30*time.Second {
				t.Fatalf("Reconcile = %+v, %v", res, err)
			}
			e.wantCondition(e.readRJ(testNS, testName), v1alpha1.ConditionSynced, metav1.ConditionFalse, tc.reason)
			if n := len(e.ranger.activeKeys()); n != 0 {
				t.Errorf("%d keys scoped to a job we no longer own are still valid", n)
			}
		})
	}
}

func TestM2aAKeyOfAnotherJobIsNotRevokedWhenOwnershipIsLost(t *testing.T) {
	// Only keys scoped to the job whose ownership was lost go: a key with this
	// RangerJob's name prefix for another job id (an older incarnation's) is
	// the sweep's business, not a reason to act on this refusal.
	e := synced(t, nil)
	job := e.ranger.findJob(testNS, testName)
	other := e.ranger.addKey(testKeyName, apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, "another-job-id", e.clock.Now())
	e.ranger.setJob(job.Id, func(j *jobsv1.Job) { j.Labels[v1alpha1.JobLabelOwnerUID] = "someone-else" })
	e.mustReconcile(testNS, testName)
	if e.revoked(other) {
		t.Error("a key of another job id was revoked on an ownership loss")
	}
}

// ---- M2b: the sweep reads Secrets live ----

func TestM2bSweepDoesNotRevokeAKeyAHeldByASecretTheCacheHasNotSeen(t *testing.T) {
	e := synced(t, nil)
	job := e.ranger.findJob(testNS, testName)
	staleCopy, err := e.deps.Secrets(testNS, testSecret) // what a lagging cache still holds
	if err != nil {
		t.Fatal(err)
	}
	// A newer leader minted a second key and stored it; it is older than the
	// grace by the time this (older) view sweeps.
	newer := e.ranger.addKey(testKeyName, apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, job.Id, e.clock.Now().Add(-5*time.Minute))
	live := e.readSecret(testNS, testSecret)
	live.Annotations[v1alpha1.AnnotationKeyPrefix] = newer
	live.Data[v1alpha1.SecretKeyAPIKey] = []byte("fk_" + newer + "0000000000000000")
	e.putSecretReplace(live)

	r := e.reconcilerFor(func(d *Deps) {
		d.Secrets = func(string, string) (*unstructuredT, error) { return staleCopy.DeepCopy(), nil }
	})
	if _, err := r.Reconcile(t.Context(), testNS, testName); err != nil {
		t.Fatal(err)
	}
	if e.revoked(newer) {
		t.Error("the sweep revoked a key a live Secret holds because its cache was stale")
	}
}

func TestM2bSweepAbandonsWhenTooMuchTimePassesAfterTheList(t *testing.T) {
	e := synced(t, nil)
	job := e.ranger.findJob(testNS, testName)
	a := e.ranger.addKey(testKeyName, apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, job.Id, e.clock.Now().Add(-10*time.Minute))
	b := e.ranger.addKey(testKeyName, apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, job.Id, e.clock.Now().Add(-9*time.Minute))
	// The first revocation takes longer than half the grace (a paused leader).
	e.ranger.before("RevokeAPIKey", func() { e.clock.Step(90 * time.Second) })

	e.mustReconcile(testNS, testName)
	if !e.revoked(a) {
		t.Error("the first orphan, within the window, was not revoked")
	}
	if e.revoked(b) {
		t.Error("the sweep went on revoking after the Secret list had gone stale")
	}
}

// ---- M3: keys are minted for a job id ----

func TestM3KeysAreMintedForTheJobIDNotItsName(t *testing.T) {
	e := newEnv(t)
	e.addRJ(cartJob(nil))
	e.settle(testNS, testName)
	job := e.ranger.findJob(testNS, testName)
	e.ranger.mu.Lock()
	defer e.ranger.mu.Unlock()
	if len(e.ranger.creates) != 1 || e.ranger.creates[0].GetJobId() != job.Id || e.ranger.creates[0].GetJob() != nil {
		t.Errorf("CreateAPIKey requests = %v, want one scoped by job_id %s", e.ranger.creates, job.Id)
	}
}

func TestM3AJobRecreatedBetweenReadAndMintGetsNoKey(t *testing.T) {
	e := newEnv(t)
	e.addRJ(cartJob(nil))
	e.mustReconcile(testNS, testName) // the job exists; its key is minted
	old := e.ranger.findJob(testNS, testName)
	e.deleteSecret(testNS, testSecret)
	e.ranger.revokeDirect(e.ranger.activeKeys()[0].Prefix)

	// Between our read of the job and the mint, the job is deleted and a new
	// one (someone else's, same name) takes its place.
	var replacement *jobsv1.Job
	e.ranger.before("CreateAPIKey", func() {
		e.ranger.deleteJobDirect(old.Id)
		replacement = e.ranger.seedJob(testNS, testName, nil, map[string]string{"team": "other"})
	})
	_, err := e.reconcile(testNS, testName)
	if err == nil {
		t.Log("reconcile did not fail; the mint must still not have reached the replacement")
	}
	for _, k := range e.ranger.activeKeys() {
		if k.JobId == replacement.Id {
			t.Errorf("a key meant for the old job was minted for the replacement job: %v", k)
		}
	}
}

// ---- M4: operator instances ----

func (e *env) unassigned() { e.addRJ(cartJob(nil)) }

func TestM4TwoOperatorsOneUnassignedRangerJobExactlyOneClaims(t *testing.T) {
	e := newEnv(t, withInstance("a"))
	e.unassigned()
	stale, err := e.deps.RangerJobs(testNS, testName) // what operator b's cache still shows
	if err != nil {
		t.Fatal(err)
	}
	b := e.reconcilerFor(func(d *Deps) {
		d.Instance = "b"
		d.RangerJobs = func(string, string) (*unstructuredT, error) { return stale.DeepCopy(), nil }
	})

	e.mustReconcile(testNS, testName) // a claims and creates
	rj := e.readRJ(testNS, testName)
	if len(rj.Finalizers) != 1 || rj.Finalizers[0] != v1alpha1.Finalizer("a") || rj.Annotations[v1alpha1.AnnotationOperatorInstance] != "a" {
		t.Fatalf("finalizers = %v, annotations = %v; want a's claim", rj.Finalizers, rj.Annotations)
	}

	// b, from its stale view, tries to claim: the write is conditional on the
	// resourceVersion, so it loses and asks for a re-read.
	e.ranger.resetCalls()
	res, err := b.Reconcile(t.Context(), testNS, testName)
	if err != nil || res.RequeueAfter <= 0 || res.RequeueAfter >= time.Second {
		t.Fatalf("b's claim = %+v, %v; want an immediate requeue", res, err)
	}
	if rj := e.readRJ(testNS, testName); len(rj.Finalizers) != 1 {
		t.Fatalf("b's claim landed: finalizers = %v", rj.Finalizers)
	}

	// Re-reading, b sees a's claim and leaves the resource alone.
	b2 := e.reconcilerFor(func(d *Deps) { d.Instance = "b" })
	e.kube.ClearActions()
	res, err = b2.Reconcile(t.Context(), testNS, testName)
	if err != nil || res != (Result{}) {
		t.Fatalf("b = %+v, %v; want to ignore", res, err)
	}
	if n := e.writes(); n != 0 {
		t.Errorf("b made %d Kubernetes writes to a RangerJob a claimed", n)
	}
	for _, op := range []string{"GetJobStatus", "CreateJob", "UpdateJob", "ListAPIKeys", "CreateAPIKey", "RevokeAPIKey", "DeleteJob"} {
		if n := e.ranger.callCount(op); n != 0 {
			t.Errorf("b called %s %d times", op, n)
		}
	}
	if len(e.ranger.activeKeys()) != 1 {
		t.Errorf("keys = %v", e.ranger.activeKeys())
	}
}

func TestM4IgnoredRangerJobsAreNotTouchedAtAll(t *testing.T) {
	assignedTo := func(name string) func(*v1alpha1.RangerJob) {
		return func(rj *v1alpha1.RangerJob) { rj.Spec.OperatorInstance = name }
	}
	for _, tc := range []struct {
		name string
		edit func(*v1alpha1.RangerJob)
		opts []envOpt
	}{
		{"assigned to another instance", assignedTo("b"), []envOpt{withInstance("a")}},
		{"claimed by another instance", func(rj *v1alpha1.RangerJob) { rj.Finalizers = []string{v1alpha1.Finalizer("b")} }, []envOpt{withInstance("a")}},
		{"unassigned and claiming is off", nil, []envOpt{withInstance("a"), func(d *Deps) { d.ClaimUnassigned = false }}},
		{"deleted while claimed by another instance", func(rj *v1alpha1.RangerJob) {
			rj.Finalizers = []string{v1alpha1.Finalizer("b")}
			now := metav1.Now()
			rj.DeletionTimestamp = &now
		}, []envOpt{withInstance("a")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, tc.opts...)
			e.addRJ(cartJob(tc.edit))
			e.kube.ClearActions()
			res, err := e.reconcile(testNS, testName)
			if err != nil || res != (Result{}) {
				t.Fatalf("Reconcile = %+v, %v; want a clean ignore", res, err)
			}
			if n := e.writes(); n != 0 {
				t.Errorf("%d writes to a RangerJob this instance does not own (status included)", n)
			}
			for _, op := range []string{"GetJobStatus", "CreateJob", "UpdateJob", "DeleteJob", "ListAPIKeys", "CreateAPIKey", "RevokeAPIKey"} {
				if n := e.ranger.callCount(op); n != 0 {
					t.Errorf("%s called %d times", op, n)
				}
			}
		})
	}
}

func TestM4AnAssignedRangerJobIsClaimedEvenWhenClaimingIsOff(t *testing.T) {
	e := newEnv(t, withInstance("a"), func(d *Deps) { d.ClaimUnassigned = false })
	e.addRJ(cartJob(func(rj *v1alpha1.RangerJob) { rj.Spec.OperatorInstance = "a" }))
	e.settle(testNS, testName)
	if got := e.readRJ(testNS, testName).Finalizers; len(got) != 1 || got[0] != v1alpha1.Finalizer("a") {
		t.Errorf("finalizers = %v", got)
	}
	if e.ranger.findJob(testNS, testName) == nil {
		t.Error("job not created")
	}
}

func TestM4OnlyTheOwningInstanceFinalizes(t *testing.T) {
	e := newEnv(t, withInstance("a"))
	e.unassigned()
	e.settle(testNS, testName)
	b := e.reconcilerFor(func(d *Deps) { d.Instance = "b" })
	e.markDeleted(testNS, testName)

	if _, err := b.Reconcile(t.Context(), testNS, testName); err != nil {
		t.Fatal(err)
	}
	if e.ranger.findJob(testNS, testName) == nil || !e.hasFinalizer() {
		t.Fatal("instance b finalized a RangerJob that a owns")
	}
	e.mustReconcile(testNS, testName)
	if e.ranger.findJob(testNS, testName) != nil || e.hasFinalizer() {
		t.Error("the owning instance did not finalize")
	}
}

func TestM4AnInvalidInstanceNameIsRefused(t *testing.T) {
	e := newEnv(t)
	e.addRJ(cartJob(func(rj *v1alpha1.RangerJob) { rj.Spec.OperatorInstance = "Not A Label" }))
	// It is not ours (it names no instance we are), so it is ignored, not judged.
	e.kube.ClearActions()
	if _, err := e.reconcile(testNS, testName); err != nil || e.writes() != 0 {
		t.Errorf("err = %v, writes = %d", err, e.writes())
	}
}

// ---- L1: finalization uses status.job ----

func TestL1FinalizeFindsTheJobFromStatusNotFromTheCurrentFlags(t *testing.T) {
	e := newEnv(t, withAllowNamespaceOverride())
	e.addRJ(cartJob(func(rj *v1alpha1.RangerJob) { rj.Spec.JobNamespace = "prod" }))
	e.settle(testNS, testName)
	if e.ranger.findJob("prod", testName) == nil {
		t.Fatal("setup: the job should live in prod")
	}

	// The operator is restarted without --allow-job-namespace-override.
	r := e.reconcilerFor(func(d *Deps) { d.AllowJobNamespaceOverride = false })
	e.markDeleted(testNS, testName)
	if _, err := r.Reconcile(t.Context(), testNS, testName); err != nil {
		t.Fatal(err)
	}
	if e.ranger.findJob("prod", testName) != nil {
		t.Error("the job in prod was leaked: finalization recomputed its identity from the flags")
	}
	if e.hasFinalizer() || len(e.ranger.activeKeys()) != 0 {
		t.Errorf("finalizer = %v, keys = %v", e.hasFinalizer(), e.ranger.activeKeys())
	}
}

// ---- L2: rotation grace lives in Ranger ----

func TestL2RetiringKeysExpireServerSide(t *testing.T) {
	e := synced(t, func(rj *v1alpha1.RangerJob) { rj.Spec.CredentialRotationGrace = "10m" })
	old := e.currentPrefix()
	// The status write that would have reported the retiring key is lost.
	heal := e.failKube("update", "rangerjobs", "status", errors.New("etcd is slow"))
	e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) { rj.Annotations = map[string]string{v1alpha1.AnnotationRotate: "r1"} })
	if _, err := e.reconcile(testNS, testName); err == nil {
		t.Fatal("want the status failure returned")
	}
	e.ranger.mu.Lock()
	var at *time.Time
	for _, r := range e.ranger.revokes {
		if r.Prefix == old && r.At != nil {
			v := r.At.AsTime()
			at = &v
		}
	}
	e.ranger.mu.Unlock()
	if at == nil || !at.Equal(e.clock.Now().Add(10*time.Minute)) {
		t.Fatalf("the replaced key was not scheduled to expire at now+grace: %v", at)
	}

	// Minutes later, the status is writable again. The replaced key is not a
	// stray: it is still valid, expiring on its own.
	heal()
	e.clock.Step(3 * time.Minute)
	e.mustReconcile(testNS, testName)
	if k := e.ranger.keyByPrefix(old); k.RevokedAt != nil {
		t.Error("the replaced key was swept as an orphan inside its grace period")
	}
	if !containsPrefix(e.ranger.liveKeys(), old) {
		t.Error("the replaced key stopped working inside its grace period")
	}
	rj := e.readRJ(testNS, testName)
	if len(rj.Status.RetiringKeys) != 1 || rj.Status.RetiringKeys[0].KeyPrefix != old {
		t.Errorf("retiringKeys = %+v, want the key derived from the list", rj.Status.RetiringKeys)
	}

	e.clock.Step(8 * time.Minute)
	if containsPrefix(e.ranger.liveKeys(), old) {
		t.Error("the replaced key outlived its grace period")
	}
	e.mustReconcile(testNS, testName)
	if rj := e.readRJ(testNS, testName); len(rj.Status.RetiringKeys) != 0 {
		t.Errorf("retiringKeys = %+v after expiry", rj.Status.RetiringKeys)
	}
}

func TestL2ZeroGraceRevokesWithoutAnAtTime(t *testing.T) {
	e := synced(t, nil)
	old := e.currentPrefix()
	e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) { rj.Annotations = map[string]string{v1alpha1.AnnotationRotate: "r1"} })
	e.settle(testNS, testName)
	e.ranger.mu.Lock()
	defer e.ranger.mu.Unlock()
	for _, r := range e.ranger.revokes {
		if r.Prefix == old && r.At != nil {
			t.Errorf("a zero grace sent at = %v", r.At.AsTime())
		}
	}
}

func TestL2TheSweepNeverRevokesAKeyThatHasAnExpiry(t *testing.T) {
	e := synced(t, nil)
	job := e.ranger.findJob(testNS, testName)
	k := e.ranger.addKey(testKeyName, apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, job.Id, e.clock.Now().Add(-time.Hour))
	e.ranger.setKeyExpiry(k, e.clock.Now().Add(time.Hour))
	e.mustReconcile(testNS, testName)
	if e.revoked(k) {
		t.Error("an old key with an expiry was swept")
	}
}

func containsPrefix(keys []*apikeysv1.APIKey, prefix string) bool {
	for _, k := range keys {
		if k.GetPrefix() == prefix {
			return true
		}
	}
	return false
}

// ---- L9: operator policy ----

var testPolicy = v1alpha1.Policy{
	LoadSources:          []string{"rangelet", "router", "none"},
	MaxReplicas:          4,
	MinRebalanceInterval: 10 * time.Second,
	MinTaskTTL:           5 * time.Second,
}

func TestL9PolicyViolationsAreRefusedApartFromInvalidSpecs(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*v1alpha1.RangerJob)
		want string
	}{
		{"prometheus load source", func(rj *v1alpha1.RangerJob) { rj.Spec.LoadSource = "prometheus" }, "loadSource"},
		{"replicas above the limit", func(rj *v1alpha1.RangerJob) { rj.Spec.MaxReplicas = ptr.To(int32(5)) }, "maxReplicas"},
		{"min replicas above the limit", func(rj *v1alpha1.RangerJob) { rj.Spec.MinReplicas = ptr.To(int32(9)) }, "minReplicas"},
		{"rebalance interval too short", func(rj *v1alpha1.RangerJob) { rj.Spec.RebalanceInterval = "1s" }, "rebalanceInterval"},
		{"task ttl too short", func(rj *v1alpha1.RangerJob) { rj.Spec.TaskTTL = "1s" }, "taskTTL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, withPolicy(testPolicy))
			e.addRJ(cartJob(tc.edit))
			res, err := e.reconcile(testNS, testName)
			if err != nil || res.RequeueAfter != 30*time.Second {
				t.Fatalf("Reconcile = %+v, %v", res, err)
			}
			rj := e.readRJ(testNS, testName)
			e.wantCondition(rj, v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonPolicyViolation)
			if !strings.Contains(rj.Status.LastError, tc.want) {
				t.Errorf("lastError = %q, want %q named", rj.Status.LastError, tc.want)
			}
			if e.ranger.callCount("GetJobStatus")+e.ranger.callCount("CreateJob") != 0 {
				t.Error("Ranger was called for a spec outside the policy")
			}
		})
	}
}

func TestL9PolicyAllowsWhatItListsAndTheDefaults(t *testing.T) {
	p := testPolicy
	p.LoadSources = []string{"rangelet", "router", "none", "prometheus"}
	e := newEnv(t, withPolicy(p))
	e.addRJ(cartJob(func(rj *v1alpha1.RangerJob) {
		rj.Spec.LoadSource = "prometheus"
		rj.Spec.MaxReplicas = ptr.To(int32(4))
		rj.Spec.RebalanceInterval, rj.Spec.TaskTTL = "10s", "5s"
	}))
	e.settle(testNS, testName)
	e.wantCondition(e.readRJ(testNS, testName), v1alpha1.ConditionSynced, metav1.ConditionTrue, v1alpha1.ReasonSynced)

	// An unset loadSource is the server default, rangelet.
	e2 := newEnv(t, withPolicy(v1alpha1.Policy{LoadSources: []string{"router"}}))
	e2.addRJ(cartJob(func(rj *v1alpha1.RangerJob) { rj.Spec.LoadSource = "" }))
	e2.mustReconcile(testNS, testName)
	e2.wantCondition(e2.readRJ(testNS, testName), v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonPolicyViolation)
}

var _ = connect.CodeUnavailable
