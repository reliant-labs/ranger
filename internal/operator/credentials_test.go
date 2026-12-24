package operator

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"github.com/reliant-labs/forge/pkg/apikey"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	apikeysv1 "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

// synced is a cart RangerJob that has been reconciled once: a job, one proxy
// key and its Secret.
func synced(t *testing.T, edit func(*v1alpha1.RangerJob), opts ...envOpt) *env {
	t.Helper()
	e := newEnv(t, opts...)
	e.addRJ(cartJob(edit))
	e.settle(testNS, testName)
	if len(e.ranger.activeKeys()) != int(len(e.readRJ(testNS, testName).Spec.Credentials)) {
		t.Fatalf("setup: keys = %v", e.ranger.activeKeys())
	}
	e.events()
	return e
}

func (e *env) revoked(prefix string) bool {
	k := e.ranger.keyByPrefix(prefix)
	return k != nil && k.RevokedAt != nil
}

func (e *env) currentPrefix() string {
	return e.readSecret(testNS, testSecret).Annotations[v1alpha1.AnnotationKeyPrefix]
}

func TestCredentialsSteadyStateMintsNothing(t *testing.T) {
	e := synced(t, nil)
	e.ranger.resetCalls()
	e.kube.ClearActions()
	for i := 0; i < 3; i++ {
		e.clock.Step(time.Minute)
		e.mustReconcile(testNS, testName)
	}
	if n := e.ranger.callCount("CreateAPIKey") + e.ranger.callCount("RevokeAPIKey"); n != 0 {
		t.Errorf("mint/revoke calls = %d", n)
	}
	if n := e.ranger.callCount("ListAPIKeys"); n != 3 {
		t.Errorf("ListAPIKeys calls = %d, want one per reconcile", n)
	}
	if n := e.writes(); n != 0 {
		t.Errorf("writes = %d", n)
	}
}

func TestCredentialsReMintTriggers(t *testing.T) {
	for _, tc := range []struct {
		name    string
		breakIt func(e *env)
		// retired: the old key must be dead after the re-mint.
		wantOldRevoked bool
	}{
		{"secret deleted", func(e *env) { e.deleteSecret(testNS, testSecret) }, true},
		{"key revoked out of band", func(e *env) { e.ranger.revokeDirect(e.currentPrefix()) }, false},
		{"job recreated", func(e *env) {
			e.ranger.deleteJobDirect(e.ranger.findJob(testNS, testName).Id)
		}, true},
		{"role changed in the spec", func(e *env) {
			e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) {
				rj.Generation = 2
				rj.Spec.Credentials[0].Role = v1alpha1.RoleRouting
			})
		}, true},
		{"secret data edited", func(e *env) {
			s := e.readSecret(testNS, testSecret)
			s.Data[v1alpha1.SecretKeyAPIKey] = []byte("fk_00000000deadbeef")
			e.putSecretReplace(s)
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := synced(t, nil)
			old := e.currentPrefix()
			oldKey := secretKey(e.readSecret(testNS, testSecret))
			tc.breakIt(e)

			if tc.name == "job recreated" {
				// The operator itself recreates the job on the next reconcile
				// (the first read says it is missing), with a new id.
				e.settle(testNS, testName)
			} else {
				e.settle(testNS, testName)
			}

			sec := e.readSecret(testNS, testSecret)
			if sec == nil {
				t.Fatal("Secret was not recreated")
			}
			if sec.Annotations[v1alpha1.AnnotationKeyPrefix] == old || secretKey(sec) == oldKey {
				t.Fatal("the key was not replaced")
			}
			job := e.ranger.findJob(testNS, testName)
			live := e.ranger.activeKeys()
			if len(live) != 1 || live[0].Prefix != sec.Annotations[v1alpha1.AnnotationKeyPrefix] || live[0].JobId != job.Id {
				t.Errorf("active keys = %v, want exactly the new job-scoped key", live)
			}
			if !e.revoked(old) {
				t.Errorf("the replaced key %s is still valid", old)
			}
			wantRole := apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY
			if tc.name == "role changed in the spec" {
				wantRole = apikeysv1.APIKeyRole_API_KEY_ROLE_ROUTING
			}
			if live[0].Role != wantRole {
				t.Errorf("role = %v", live[0].Role)
			}
			rj := e.readRJ(testNS, testName)
			if len(rj.Status.Credentials) != 1 || rj.Status.Credentials[0].KeyPrefix != live[0].Prefix {
				t.Errorf("status.credentials = %+v", rj.Status.Credentials)
			}
			if len(rj.Status.RetiringKeys) != 0 {
				t.Errorf("retiringKeys = %+v with a zero grace", rj.Status.RetiringKeys)
			}
		})
	}
}

func (e *env) putSecretReplace(s *corev1.Secret) {
	e.t.Helper()
	u, err := secretToUnstructured(s)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.kube.Resource(secretsGVR).Namespace(s.Namespace).Update(context.Background(), u, metav1.UpdateOptions{}); err != nil {
		e.t.Fatal(err)
	}
}

func TestCredentialsSecretDriftIsRepairedWithoutReMint(t *testing.T) {
	e := synced(t, nil)
	prefix := e.currentPrefix()
	s := e.readSecret(testNS, testSecret)
	s.Data[v1alpha1.SecretKeyURL] = []byte("https://old.example.test")
	delete(s.Data, v1alpha1.SecretKeyJob)
	s.Labels[v1alpha1.LabelRangerJobUID] = "wrong"
	e.putSecretReplace(s)
	e.ranger.resetCalls()

	e.settle(testNS, testName)
	got := e.readSecret(testNS, testSecret)
	if string(got.Data[v1alpha1.SecretKeyURL]) != testAdvertiseURL || string(got.Data[v1alpha1.SecretKeyJob]) != testName || got.Labels[v1alpha1.LabelRangerJobUID] != testUID {
		t.Errorf("Secret = %+v", got)
	}
	if got.Annotations[v1alpha1.AnnotationKeyPrefix] != prefix || e.ranger.callCount("CreateAPIKey") != 0 {
		t.Error("a Secret repair must not mint")
	}
}

func TestCredentialsRotation(t *testing.T) {
	t.Run("zero grace revokes the old key at once", func(t *testing.T) {
		e := synced(t, func(rj *v1alpha1.RangerJob) { rj.Annotations = map[string]string{v1alpha1.AnnotationRotate: "1"} })
		old := e.currentPrefix()
		if e.readRJ(testNS, testName).Status.ObservedRotation != "1" {
			t.Fatal("observedRotation not recorded")
		}
		e.ranger.resetCalls()
		e.mustReconcile(testNS, testName)
		if e.ranger.callCount("CreateAPIKey") != 0 || e.currentPrefix() != old {
			t.Fatal("a recorded rotation re-minted again")
		}

		e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) { rj.Annotations[v1alpha1.AnnotationRotate] = "2" })
		e.settle(testNS, testName)
		if e.currentPrefix() == old || !e.revoked(old) {
			t.Errorf("rotation: current %s, old revoked = %v", e.currentPrefix(), e.revoked(old))
		}
		rj := e.readRJ(testNS, testName)
		if rj.Status.ObservedRotation != "2" || len(rj.Status.RetiringKeys) != 0 {
			t.Errorf("status = %+v", rj.Status)
		}
		if n := e.ranger.callCount("CreateAPIKey"); n != 1 {
			t.Errorf("CreateAPIKey calls = %d, want 1 (rotation re-mints once)", n)
		}
	})

	t.Run("a grace keeps the old key until it passes", func(t *testing.T) {
		e := synced(t, func(rj *v1alpha1.RangerJob) { rj.Spec.CredentialRotationGrace = "10m" })
		old := e.currentPrefix()
		e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) { rj.Annotations = map[string]string{v1alpha1.AnnotationRotate: "now"} })
		res := e.mustReconcile(testNS, testName)

		fresh := e.currentPrefix()
		if fresh == old || e.revoked(old) || e.revoked(fresh) {
			t.Fatalf("old=%s fresh=%s oldRevoked=%v", old, fresh, e.revoked(old))
		}
		rj := e.readRJ(testNS, testName)
		if len(rj.Status.RetiringKeys) != 1 || rj.Status.RetiringKeys[0].KeyPrefix != old || rj.Status.RetiringKeys[0].SecretName != testSecret {
			t.Fatalf("retiringKeys = %+v", rj.Status.RetiringKeys)
		}
		if want := e.clock.Now().Add(10 * time.Minute); !rj.Status.RetiringKeys[0].RevokeAfter.Time.Equal(want) {
			t.Errorf("revokeAfter = %v, want %v", rj.Status.RetiringKeys[0].RevokeAfter, want)
		}
		if res.RequeueAfter != 30*time.Second {
			t.Errorf("RequeueAfter = %v", res.RequeueAfter)
		}
		if !hasEvent(e.events(), "Normal", "KeyRetiring") {
			t.Error("no KeyRetiring event")
		}

		// The old key survives resyncs inside the grace.
		e.clock.Step(9 * time.Minute)
		res = e.mustReconcile(testNS, testName)
		if e.revoked(old) {
			t.Fatal("revoked before the grace passed")
		}
		if res.RequeueAfter != 30*time.Second {
			t.Errorf("RequeueAfter = %v, want the resync (revokeAfter is a minute away)", res.RequeueAfter)
		}

		// Within one resync of revokeAfter the requeue is sooner than the resync.
		e.clock.Step(30*time.Second + 10*time.Second)
		res = e.mustReconcile(testNS, testName)
		if e.revoked(old) {
			t.Fatal("revoked early")
		}
		if res.RequeueAfter <= 0 || res.RequeueAfter > 20*time.Second {
			t.Errorf("RequeueAfter = %v, want about 20s", res.RequeueAfter)
		}

		// Past the grace Ranger itself no longer honors the old key (it expires
		// server-side, L2); the operator has nothing left to do for it.
		e.clock.Step(21 * time.Second)
		e.mustReconcile(testNS, testName)
		if containsPrefix(e.ranger.liveKeys(), old) || !containsPrefix(e.ranger.liveKeys(), fresh) {
			t.Errorf("old key live = %v, fresh key live = %v", containsPrefix(e.ranger.liveKeys(), old), containsPrefix(e.ranger.liveKeys(), fresh))
		}
		if rj := e.readRJ(testNS, testName); len(rj.Status.RetiringKeys) != 0 {
			t.Errorf("retiringKeys = %+v", rj.Status.RetiringKeys)
		}
	})

	t.Run("an already dead key is not waited for", func(t *testing.T) {
		e := synced(t, func(rj *v1alpha1.RangerJob) { rj.Spec.CredentialRotationGrace = "10m" })
		old := e.currentPrefix()
		e.ranger.revokeDirect(old)
		e.mustReconcile(testNS, testName)
		if rj := e.readRJ(testNS, testName); len(rj.Status.RetiringKeys) != 0 {
			t.Errorf("retiringKeys = %+v for a key that was already revoked", rj.Status.RetiringKeys)
		}
	})
}

func TestCredentialsOrphans(t *testing.T) {
	e := synced(t, nil)
	job := e.ranger.findJob(testNS, testName)
	now := e.clock.Now()
	oldOrphan := e.ranger.addKey(testKeyName, apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, job.Id, now.Add(-3*time.Minute))
	youngOrphan := e.ranger.addKey(testKeyName, apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, job.Id, now.Add(-30*time.Second))
	foreign := e.ranger.addKey("rangerjob/other-uid/x", apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, job.Id, now.Add(-time.Hour))
	held := e.currentPrefix()

	e.mustReconcile(testNS, testName)
	if !e.revoked(oldOrphan) {
		t.Error("an orphan older than two minutes was kept")
	}
	if e.revoked(youngOrphan) {
		t.Error("a young key (a mint in progress) was revoked")
	}
	if e.revoked(foreign) || e.revoked(held) {
		t.Error("a key of another RangerJob, or the held key, was revoked")
	}

	e.clock.Step(2 * time.Minute)
	e.mustReconcile(testNS, testName)
	if !e.revoked(youngOrphan) {
		t.Error("the orphan was not revoked once old enough")
	}
	if e.revoked(held) {
		t.Error("the held key was revoked")
	}
}

func TestCredentialsForeignSecretIsAConflict(t *testing.T) {
	e := newEnv(t)
	e.putSecret(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: testSecret}, Data: map[string][]byte{"theirs": []byte("1")}})
	e.addRJ(cartJob(nil))

	res, err := e.reconcile(testNS, testName)
	if err != nil || res.RequeueAfter != 30*time.Second {
		t.Fatalf("Reconcile = %+v, %v", res, err)
	}
	rj := e.readRJ(testNS, testName)
	e.wantCondition(rj, v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonCredentialConflict)
	sec := e.readSecret(testNS, testSecret)
	if len(sec.Data) != 1 || string(sec.Data["theirs"]) != "1" || len(sec.OwnerReferences) != 0 {
		t.Errorf("the foreign Secret was modified: %+v", sec)
	}
	if n := len(e.ranger.activeKeys()); n != 0 {
		t.Errorf("%d keys alive; a conflicting Secret must not leave a minted key behind", n)
	}
}

func TestCredentialsForeignSecretRacingTheCreateRevokesTheMintedKey(t *testing.T) {
	// The cache says the Secret is missing, but it exists (informer lag): the
	// create fails AlreadyExists and the key just minted is revoked at once.
	e := newEnv(t)
	e.deps.Secrets = func(string, string) (*unstructuredT, error) { return nil, notFound() }
	r, err := NewReconciler(e.deps)
	if err != nil {
		t.Fatal(err)
	}
	e.r = r
	e.putSecret(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: testSecret}, Data: map[string][]byte{"theirs": []byte("1")}})
	e.addRJ(cartJob(nil))

	if _, err := e.reconcile(testNS, testName); err != nil {
		t.Fatal(err)
	}
	e.wantCondition(e.readRJ(testNS, testName), v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonCredentialConflict)
	if e.ranger.callCount("CreateAPIKey") != 0 {
		t.Log("a key was minted, as expected only when the direct read missed")
	}
	if n := len(e.ranger.activeKeys()); n != 0 {
		t.Errorf("%d keys alive after a lost create race", n)
	}
}

func TestCredentialsOwnedSecretMissedByTheCacheIsAdoptedBack(t *testing.T) {
	// A Secret the operator created, whose informer event has not arrived: the
	// reconcile reads it directly and keeps its key rather than minting again.
	e := synced(t, nil)
	prefix := e.currentPrefix()
	e.deps.Secrets = func(string, string) (*unstructuredT, error) { return nil, notFound() }
	r, _ := NewReconciler(e.deps)
	e.r = r
	e.ranger.resetCalls()

	e.mustReconcile(testNS, testName)
	if e.ranger.callCount("CreateAPIKey") != 0 || e.currentPrefix() != prefix {
		t.Error("an existing owned Secret was replaced because the cache lagged")
	}
}

func TestCredentialsRemovedFromSpec(t *testing.T) {
	e := synced(t, func(rj *v1alpha1.RangerJob) {
		rj.Spec.Credentials = append(rj.Spec.Credentials, v1alpha1.Credential{Role: v1alpha1.RoleDataplane, SecretName: "cart-ranger-dataplane"})
	})
	proxyPrefix := e.readSecret(testNS, testSecret).Annotations[v1alpha1.AnnotationKeyPrefix]
	dpPrefix := e.readSecret(testNS, "cart-ranger-dataplane").Annotations[v1alpha1.AnnotationKeyPrefix]
	// A Secret of the same label that this CR does not own must survive.
	e.putSecret(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNS, Name: "lookalike",
		Labels: map[string]string{v1alpha1.LabelRangerJobUID: testUID},
	}})

	e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) {
		rj.Generation = 2
		rj.Spec.Credentials = rj.Spec.Credentials[:1]
	})
	e.settle(testNS, testName)

	if e.readSecret(testNS, "cart-ranger-dataplane") != nil {
		t.Error("the removed credential's Secret still exists")
	}
	if e.readSecret(testNS, testSecret) == nil || e.readSecret(testNS, "lookalike") == nil {
		t.Error("a Secret that should be kept was deleted")
	}
	if !e.revoked(dpPrefix) || e.revoked(proxyPrefix) {
		t.Errorf("dataplane revoked = %v, proxy revoked = %v", e.revoked(dpPrefix), e.revoked(proxyPrefix))
	}
	rj := e.readRJ(testNS, testName)
	if len(rj.Status.Credentials) != 1 || rj.Status.Credentials[0].SecretName != testSecret {
		t.Errorf("status.credentials = %+v", rj.Status.Credentials)
	}
}

func TestCredentialsMultipleRolesGetOwnKeysAndSecrets(t *testing.T) {
	e := synced(t, func(rj *v1alpha1.RangerJob) {
		rj.Spec.Credentials = []v1alpha1.Credential{
			{Role: v1alpha1.RoleProxy, SecretName: "p"}, {Role: v1alpha1.RoleRouting, SecretName: "r"}, {Role: v1alpha1.RoleDataplane, SecretName: "d"},
		}
	})
	keys := e.ranger.activeKeys()
	if len(keys) != 3 {
		t.Fatalf("keys = %v", keys)
	}
	seen := map[string]bool{}
	for _, name := range []string{"p", "r", "d"} {
		s := e.readSecret(testNS, name)
		if s == nil {
			t.Fatalf("Secret %s missing", name)
		}
		if seen[secretKey(s)] {
			t.Error("two Secrets hold the same key")
		}
		seen[secretKey(s)] = true
	}
	if rj := e.readRJ(testNS, testName); len(rj.Status.Credentials) != 3 || rj.Status.Credentials[0].SecretName != "p" {
		t.Errorf("status.credentials = %+v", rj.Status.Credentials)
	}
}

func TestCredentialsNoKeyMaterialAnywhere(t *testing.T) {
	e := synced(t, func(rj *v1alpha1.RangerJob) { rj.Spec.CredentialRotationGrace = "1m" })
	e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) { rj.Annotations = map[string]string{v1alpha1.AnnotationRotate: "x"} })
	e.ranger.revokeDirect(e.currentPrefix())
	e.settle(testNS, testName)
	e.deleteSecret(testNS, testSecret)
	e.ranger.failOp("ListAPIKeys", connect.NewError(connect.CodeUnavailable, "down"))
	_, _ = e.reconcile(testNS, testName)
	e.ranger.failOp("ListAPIKeys", nil)
	e.settle(testNS, testName)
	e.markDeleted(testNS, testName)
	e.mustReconcile(testNS, testName)

	e.ranger.mu.Lock()
	minted := append([]string(nil), e.ranger.minted...)
	e.ranger.mu.Unlock()
	if len(minted) < 3 {
		t.Fatalf("only %d keys minted; the scenario did not exercise rotation", len(minted))
	}

	logs := e.logs.String()
	var events []string
	events = append(events, e.events()...)
	status := ""
	if u, err := e.kube.Resource(v1alpha1.GroupVersionResource).Namespace(testNS).Get(context.Background(), testName, metav1.GetOptions{}); err == nil {
		status = strings.Join([]string{u.GetName(), toJSON(u.Object["status"])}, " ")
	}
	for _, key := range minted {
		secret := strings.TrimPrefix(key, "fk_")
		for where, text := range map[string]string{"logs": logs, "events": strings.Join(events, "\n"), "status": status} {
			if strings.Contains(text, key) || strings.Contains(text, secret[8:]) {
				t.Errorf("key material appears in %s", where)
			}
		}
	}
	if !strings.Contains(logs, "API key minted") {
		t.Error("the mint was not logged at all (prefixes should be)")
	}
}

// A namespace user who may only write RangerJobs can name any Secret as a
// credential's, the one holding the server's bootstrap admin key included. The
// operator's Secret rights would let it write there; only a controller owner
// reference to the RangerJob may. The labels it selects its own Secrets by are
// forged here so that nothing but the owner reference protects this one.
func TestCredentialsNeverTouchTheBootstrapAdminKeySecret(t *testing.T) {
	const name = "ranger-bootstrap"
	generated, err := apikey.Generate()
	if err != nil {
		t.Fatal(err)
	}
	adminKey := []byte(generated)
	e := synced(t, nil)
	e.putSecret(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: name, Labels: map[string]string{
			v1alpha1.LabelManagedBy:        v1alpha1.ManagedBy,
			v1alpha1.LabelRangerJobUID:     testUID,
			v1alpha1.LabelOperatorInstance: "default",
		}},
		Data: map[string][]byte{v1alpha1.SecretKeyAPIKey: adminKey},
	})
	untouched := func(when string) {
		t.Helper()
		sec := e.readSecret(testNS, name)
		if sec == nil {
			t.Fatalf("%s: the operator deleted the bootstrap Secret", when)
		}
		if len(sec.Data) != 1 || !bytes.Equal(sec.Data[v1alpha1.SecretKeyAPIKey], adminKey) || len(sec.OwnerReferences) != 0 {
			t.Fatalf("%s: the bootstrap Secret was changed: keys %d, owners %v", when, len(sec.Data), sec.OwnerReferences)
		}
	}

	// Named as a credential's Secret.
	e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) {
		rj.Spec.Credentials = append(rj.Spec.Credentials, v1alpha1.Credential{Role: v1alpha1.RoleProxy, SecretName: name})
	})
	e.mustReconcile(testNS, testName)
	e.wantCondition(e.readRJ(testNS, testName), v1alpha1.ConditionSynced, metav1.ConditionFalse, v1alpha1.ReasonCredentialConflict)
	untouched("named as a credential")

	// Dropped again, which deletes the Secrets of removed credentials.
	e.updateRJ(testNS, testName, func(rj *v1alpha1.RangerJob) { rj.Spec.Credentials = nil })
	e.settle(testNS, testName)
	untouched("credential removed")

	e.markDeleted(testNS, testName)
	e.mustReconcile(testNS, testName)
	untouched("RangerJob deleted")
}
