//go:build integration

package app_test

// The Kubernetes operator against the real control plane: the real
// composition graph, auth chain and Postgres behind the public Connect API,
// driven by an operator.Reconciler whose Ranger clients are real connect
// clients holding an admin key. Only the Kubernetes side is fake (client-go's
// dynamic fake). Each step asserts through the API what an operator's user
// would depend on: the job and its labels, what each minted key may do, drift
// reverts, key re-minting and rotation, adoption, and cleanup on deletion.

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/tools/record"

	apikeysv1 "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	"github.com/reliant-labs/ranger/gen/services/apikeys/v1/apikeysv1connect"
	assignmentsv1 "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/gen/services/jobs/v1/jobsv1connect"
	loadv1 "github.com/reliant-labs/ranger/gen/services/load/v1"
	"github.com/reliant-labs/ranger/gen/services/load/v1/loadv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/operator"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

const (
	opNS          = "shop"
	opUID         = "uid-cart-1"
	opProxySecret = "cart-proxy"
	opRouteSecret = "cart-routing"
	opAdvertise   = "https://ranger.example.test"
	opInstance    = "it"
)

var opSecretsGVR = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}

// opEnv is one reconciler wired to the real control plane and a fake
// Kubernetes API.
type opEnv struct {
	t      *testing.T
	ctx    context.Context
	url    string
	admin  string
	kube   *fake.FakeDynamicClient
	rec    *record.FakeRecorder
	r      *operator.Reconciler
	adminJ jobsv1connect.JobsServiceClient
	adminK apikeysv1connect.APIKeysServiceClient
}

func opCode(err error) connect.Code { return connect.CodeOf(err) }

func newOpEnv(t *testing.T) *opEnv {
	t.Helper()
	ctx := t.Context()
	dsn, st := migratedDSN(t)
	a := startReplica(t, dsn, "replica-a")
	fr := newFront(t)
	fr.point(a)

	admin, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "operator", Role: store.RoleAdmin, CreatedBy: "cli"})
	if err != nil {
		t.Fatal(err)
	}
	c := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, fr.srv.URL), keyInterceptor(admin.Key))
	adminJ, _ := clients(fr.srv.URL, admin.Key)
	adminK := apikeysv1connect.NewAPIKeysServiceClient(c)

	e := &opEnv{t: t, ctx: ctx, url: fr.srv.URL, admin: admin.Key, adminJ: adminJ, adminK: adminK}
	e.kube = fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		v1alpha1.GroupVersionResource: "RangerJobList",
		opSecretsGVR:                  "SecretList",
	})
	e.rec = record.NewFakeRecorder(100)
	get := func(gvr schema.GroupVersionResource) operator.ObjectGetter {
		return func(namespace, name string) (*unstructured.Unstructured, error) {
			return e.kube.Resource(gvr).Namespace(namespace).Get(context.Background(), name, metav1.GetOptions{})
		}
	}
	r, err := operator.NewReconciler(operator.Deps{
		Jobs: adminJ, APIKeys: adminK, Dynamic: e.kube,
		RangerJobs: get(v1alpha1.GroupVersionResource), Secrets: get(opSecretsGVR),
		Recorder: e.rec, AdvertiseURL: opAdvertise, ResyncInterval: 30 * time.Second,
		Instance: opInstance, ClaimUnassigned: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	e.r = r
	return e
}

// reconcile runs one Reconcile that must not fail.
func (e *opEnv) reconcile(name string) {
	e.t.Helper()
	if _, err := e.r.Reconcile(e.ctx, opNS, name); err != nil {
		e.t.Fatalf("Reconcile(%s/%s): %v", opNS, name, err)
	}
}

func (e *opEnv) addRJ(rj *v1alpha1.RangerJob) {
	e.t.Helper()
	u, err := v1alpha1.ToUnstructured(rj)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.kube.Resource(v1alpha1.GroupVersionResource).Namespace(rj.Namespace).Create(e.ctx, u, metav1.CreateOptions{}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *opEnv) readRJ(name string) *v1alpha1.RangerJob {
	e.t.Helper()
	u, err := e.kube.Resource(v1alpha1.GroupVersionResource).Namespace(opNS).Get(e.ctx, name, metav1.GetOptions{})
	if err != nil {
		e.t.Fatalf("get RangerJob %s/%s: %v", opNS, name, err)
	}
	rj, err := v1alpha1.FromUnstructured(u)
	if err != nil {
		e.t.Fatal(err)
	}
	return rj
}

// updateRJ edits the stored RangerJob as a user (or the API server) would.
func (e *opEnv) updateRJ(name string, edit func(*v1alpha1.RangerJob)) {
	e.t.Helper()
	rj := e.readRJ(name)
	rj.TypeMeta = metav1.TypeMeta{}
	edit(rj)
	u, err := v1alpha1.ToUnstructured(rj)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.kube.Resource(v1alpha1.GroupVersionResource).Namespace(opNS).Update(e.ctx, u, metav1.UpdateOptions{}); err != nil {
		e.t.Fatal(err)
	}
}

// secretKey returns the RANGER_API_KEY of a credential Secret.
func (e *opEnv) secret(name string) *corev1.Secret {
	e.t.Helper()
	u, err := e.kube.Resource(opSecretsGVR).Namespace(opNS).Get(e.ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		e.t.Fatalf("Secret %s/%s does not exist", opNS, name)
	}
	if err != nil {
		e.t.Fatal(err)
	}
	s := &corev1.Secret{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, s); err != nil {
		e.t.Fatal(err)
	}
	return s
}

func (e *opEnv) key(secret string) string {
	e.t.Helper()
	return string(e.secret(secret).Data[v1alpha1.SecretKeyAPIKey])
}

// events drains the recorded events as "Type Reason message" lines.
func (e *opEnv) events() []string {
	var out []string
	for {
		select {
		case ev := <-e.rec.Events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func opHasEvent(events []string, typ, reason string) bool {
	return slices.ContainsFunc(events, func(ev string) bool { return strings.HasPrefix(ev, typ+" "+reason+" ") })
}

func (e *opEnv) condition(rj *v1alpha1.RangerJob, typ string) *metav1.Condition {
	for i := range rj.Status.Conditions {
		if rj.Status.Conditions[i].Type == typ {
			return &rj.Status.Conditions[i]
		}
	}
	return nil
}

// as returns clients that authenticate with key.
func (e *opEnv) as(key string) (jobsv1connect.JobsServiceClient, assignmentsv1connect.AssignmentsServiceClient, loadv1connect.LoadServiceClient, apikeysv1connect.APIKeysServiceClient) {
	c := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, e.url), keyInterceptor(key))
	j, a := clients(e.url, key)
	return j, a, loadv1connect.NewLoadServiceClient(c), apikeysv1connect.NewAPIKeysServiceClient(c)
}

func (e *opEnv) reportLoad(key string, ref *sharedv1.JobRef) error {
	_, _, l, _ := e.as(key)
	now := time.Now()
	_, err := l.ReportLoad(e.ctx, &loadv1.ReportLoadRequest{
		Job: ref, ReporterId: "probe", Incarnation: "x",
		Load: &sharedv1.LoadReport{
			WindowStart: timestamppb.New(now.Add(-time.Second)), WindowEnd: timestamppb.New(now),
			Ranges: []*sharedv1.Range{{Start: 0, End: keyspace.Size, Load: 1}},
		},
	})
	return err
}

// getJob reads a job by reference through the admin API.
func (e *opEnv) getJob(name string) (*jobsv1.Job, error) {
	e.t.Helper()
	st, err := e.adminJ.GetJobStatus(e.ctx, &jobsv1.GetJobStatusRequest{Job: &sharedv1.JobRef{Namespace: opNS, Name: name}})
	if err != nil {
		return nil, err
	}
	resp, err := e.adminJ.GetJob(e.ctx, &jobsv1.GetJobRequest{Id: st.GetJob().GetId()})
	if err != nil {
		return nil, err
	}
	return resp.GetJob(), nil
}

func (e *opEnv) mustGetJob(name string) *jobsv1.Job {
	e.t.Helper()
	j, err := e.getJob(name)
	if err != nil {
		e.t.Fatalf("GetJob %s/%s: %v", opNS, name, err)
	}
	return j
}

func (e *opEnv) wantRebalance(name string, want time.Duration) {
	e.t.Helper()
	if got := e.mustGetJob(name).GetSpec().GetRebalanceInterval().AsDuration(); got != want {
		e.t.Fatalf("job %s rebalance_interval = %v, want %v", name, got, want)
	}
}

// wantRejected asserts that key no longer authenticates at all.
func (e *opEnv) wantUnauthenticated(what, key string) {
	e.t.Helper()
	j, _, _, k := e.as(key)
	if _, err := j.GetJobStatus(e.ctx, &jobsv1.GetJobStatusRequest{Job: &sharedv1.JobRef{Namespace: opNS, Name: "cart"}}); opCode(err) != connect.CodeUnauthenticated {
		e.t.Errorf("%s: GetJobStatus = %v, want unauthenticated", what, err)
	}
	if _, err := k.ListAPIKeys(e.ctx, &apikeysv1.ListAPIKeysRequest{}); opCode(err) != connect.CodeUnauthenticated {
		e.t.Errorf("%s: ListAPIKeys = %v, want unauthenticated", what, err)
	}
}

// wantWorks asserts that key authenticates and may read the cart job.
func (e *opEnv) wantWorks(what, key string) {
	e.t.Helper()
	j, _, _, _ := e.as(key)
	if _, err := j.GetJobStatus(e.ctx, &jobsv1.GetJobStatusRequest{Job: &sharedv1.JobRef{Namespace: opNS, Name: "cart"}}); err != nil {
		e.t.Errorf("%s: GetJobStatus of shop/cart: %v", what, err)
	}
}

func opRJ(namespace, name, uid string, edit func(*v1alpha1.RangerJob)) *v1alpha1.RangerJob {
	rj := &v1alpha1.RangerJob{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Generation: 1}}
	rj.UID = types.UID(uid)
	rj.Spec.MembershipSource = v1alpha1.MembershipHeartbeat
	rj.Spec.LoadSource = "router"
	rj.Spec.RebalanceInterval = "30s"
	rj.Spec.DeletionPolicy = v1alpha1.DeletionDelete
	if edit != nil {
		edit(rj)
	}
	return rj
}

func TestOperatorEndToEnd(t *testing.T) {
	// No testkit.Slow: the integration build tag is this test's gate.
	e := newOpEnv(t)
	cartRef := &sharedv1.JobRef{Namespace: opNS, Name: "cart"}
	otherRef := &sharedv1.JobRef{Namespace: opNS, Name: "other"}
	authRefused := func(err error) bool {
		return opCode(err) == connect.CodePermissionDenied || opCode(err) == connect.CodeUnauthenticated
	}

	// A second job the cart's keys must never reach.
	if _, err := e.adminJ.CreateJob(e.ctx, &jobsv1.CreateJobRequest{Namespace: opNS, Name: "other", Spec: &jobsv1.JobSpec{LoadSource: "router"}}); err != nil {
		t.Fatal(err)
	}

	e.addRJ(opRJ(opNS, "cart", opUID, func(rj *v1alpha1.RangerJob) {
		rj.Spec.Description = "the cart"
		rj.Spec.Credentials = []v1alpha1.Credential{
			{Role: v1alpha1.RoleProxy, SecretName: opProxySecret},
			{Role: v1alpha1.RoleRouting, SecretName: opRouteSecret},
		}
	}))

	// 1. The job is created with the mapped spec and the owner labels.
	t.Run("create", func(t *testing.T) {
		e.reconcile("cart")
		job := e.mustGetJob("cart")
		if job.GetDescription() != "the cart" || job.GetSpec().GetLoadSource() != "router" || job.GetSpec().GetMembershipSource() != "heartbeat" {
			t.Errorf("job = %v", job)
		}
		if got := job.GetSpec().GetRebalanceInterval().AsDuration(); got != 30*time.Second {
			t.Errorf("rebalance_interval = %v, want 30s", got)
		}
		wantLabels := map[string]string{
			v1alpha1.JobLabelManagedBy: "ranger-operator", v1alpha1.JobLabelOwnerUID: opUID,
			v1alpha1.JobLabelOwnerNamespace: opNS, v1alpha1.LabelOperatorInstance: opInstance,
		}
		if len(job.GetLabels()) != len(wantLabels) {
			t.Errorf("labels = %v, want %v", job.GetLabels(), wantLabels)
		}
		for k, v := range wantLabels {
			if job.GetLabels()[k] != v {
				t.Errorf("label %s = %q, want %q", k, job.GetLabels()[k], v)
			}
		}
		rj := e.readRJ("cart")
		if !slices.Contains(rj.Finalizers, v1alpha1.Finalizer(opInstance)) {
			t.Errorf("finalizers = %v, want %s", rj.Finalizers, v1alpha1.Finalizer(opInstance))
		}
		if c := e.condition(rj, v1alpha1.ConditionSynced); c == nil || c.Status != metav1.ConditionTrue {
			t.Errorf("Synced condition = %+v", c)
		}
		if !opHasEvent(e.events(), "Normal", "JobCreated") {
			t.Error("no JobCreated event")
		}
	})
	if t.Failed() {
		t.FailNow()
	}

	// 2. Both Secrets exist and each key holds exactly its role's standing.
	var proxyKey, routingKey string
	t.Run("credentials", func(t *testing.T) {
		for name, role := range map[string]string{opProxySecret: "proxy", opRouteSecret: "routing"} {
			s := e.secret(name)
			if !strings.HasPrefix(string(s.Data[v1alpha1.SecretKeyAPIKey]), "fk_") {
				t.Errorf("Secret %s key = %q", name, s.Data[v1alpha1.SecretKeyAPIKey])
			}
			for k, want := range map[string]string{
				v1alpha1.SecretKeyURL: opAdvertise, v1alpha1.SecretKeyNamespace: opNS, v1alpha1.SecretKeyJob: "cart",
			} {
				if got := string(s.Data[k]); got != want {
					t.Errorf("Secret %s %s = %q, want %q (%s)", name, k, got, want, role)
				}
			}
		}
		proxyKey, routingKey = e.key(opProxySecret), e.key(opRouteSecret)
		if proxyKey == routingKey {
			t.Fatal("proxy and routing credentials share a key")
		}

		for name, key := range map[string]string{"proxy": proxyKey, "routing": routingKey} {
			kJobs, kAssign, _, kKeys := e.as(key)
			if _, err := kJobs.GetJobStatus(e.ctx, &jobsv1.GetJobStatusRequest{Job: cartRef}); err != nil {
				t.Errorf("%s key GetJobStatus for its job: %v", name, err)
			}
			if _, err := kAssign.GetAssignment(e.ctx, &assignmentsv1.GetAssignmentRequest{Job: cartRef}); authRefused(err) {
				t.Errorf("%s key GetAssignment for its job refused: %v", name, err)
			}
			if _, err := kJobs.CreateJob(e.ctx, &jobsv1.CreateJobRequest{Name: "nope"}); opCode(err) != connect.CodePermissionDenied {
				t.Errorf("%s key CreateJob = %v, want permission_denied", name, err)
			}
			if _, err := kKeys.CreateAPIKey(e.ctx, &apikeysv1.CreateAPIKeyRequest{Name: "x", Role: apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY}); opCode(err) != connect.CodePermissionDenied {
				t.Errorf("%s key CreateAPIKey = %v, want permission_denied", name, err)
			}
			if _, err := kJobs.GetJobStatus(e.ctx, &jobsv1.GetJobStatusRequest{Job: otherRef}); opCode(err) != connect.CodePermissionDenied {
				t.Errorf("%s key GetJobStatus of another job = %v, want permission_denied", name, err)
			}
			if _, err := kAssign.GetAssignment(e.ctx, &assignmentsv1.GetAssignmentRequest{Job: otherRef}); opCode(err) != connect.CodePermissionDenied {
				t.Errorf("%s key GetAssignment of another job = %v, want permission_denied", name, err)
			}
		}
		if err := e.reportLoad(proxyKey, cartRef); err != nil {
			t.Errorf("proxy key ReportLoad: %v", err)
		}
		if err := e.reportLoad(proxyKey, otherRef); opCode(err) != connect.CodePermissionDenied {
			t.Errorf("proxy key ReportLoad for another job = %v, want permission_denied", err)
		}
		if err := e.reportLoad(routingKey, cartRef); opCode(err) != connect.CodePermissionDenied {
			t.Errorf("routing key ReportLoad = %v, want permission_denied", err)
		}
	})
	if t.Failed() {
		t.FailNow()
	}

	// 3. A change made through the API is reverted, and said so.
	t.Run("drift is reverted", func(t *testing.T) {
		e.reconcile("cart") // a steady state with no pending events
		e.events()
		job := e.mustGetJob("cart")
		spec := proto.Clone(job.GetSpec()).(*jobsv1.JobSpec)
		spec.RebalanceInterval = durationpb.New(90 * time.Second)
		if _, err := e.adminJ.UpdateJob(e.ctx, &jobsv1.UpdateJobRequest{
			Job:        &jobsv1.Job{Id: job.GetId(), Namespace: opNS, Name: "cart", Description: job.GetDescription(), Spec: spec, Labels: job.GetLabels()},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"spec"}},
		}); err != nil {
			t.Fatalf("out-of-band UpdateJob: %v", err)
		}
		e.wantRebalance("cart", 90*time.Second)

		e.reconcile("cart")
		e.wantRebalance("cart", 30*time.Second)
		if !opHasEvent(e.events(), "Warning", "DriftReverted") {
			t.Error("no DriftReverted event")
		}
	})

	// 4. A spec edit on the CR propagates and is not drift.
	t.Run("spec edit propagates", func(t *testing.T) {
		e.events()
		e.updateRJ("cart", func(rj *v1alpha1.RangerJob) {
			rj.Generation++
			rj.Spec.RebalanceInterval = "45s"
		})
		e.reconcile("cart")
		e.wantRebalance("cart", 45*time.Second)
		if evs := e.events(); opHasEvent(evs, "Warning", "DriftReverted") {
			t.Errorf("a spec edit was reported as drift: %v", evs)
		}
		if got := e.readRJ("cart").Status.ObservedGeneration; got != 2 {
			t.Errorf("observedGeneration = %d, want 2", got)
		}
	})

	// 5. A revoked key is re-minted.
	t.Run("revoked key is re-minted", func(t *testing.T) {
		old := e.key(opProxySecret)
		prefix := e.secret(opProxySecret).Annotations[v1alpha1.AnnotationKeyPrefix]
		if prefix == "" {
			t.Fatal("Secret has no key-prefix annotation")
		}
		if _, err := e.adminK.RevokeAPIKey(e.ctx, &apikeysv1.RevokeAPIKeyRequest{Prefix: prefix}); err != nil {
			t.Fatal(err)
		}
		e.wantUnauthenticated("revoked proxy key", old)

		e.reconcile("cart")
		fresh := e.key(opProxySecret)
		if fresh == old || fresh == "" {
			t.Fatalf("Secret key after revoke = %q (old %q): not re-minted", fresh, old)
		}
		e.wantWorks("re-minted proxy key", fresh)
		e.wantUnauthenticated("revoked proxy key", old)
		e.wantWorks("untouched routing key", e.key(opRouteSecret))
		proxyKey = fresh
	})

	// 6. The rotation annotation replaces every key; grace 0 kills the old ones.
	t.Run("rotation", func(t *testing.T) {
		oldProxy, oldRouting := e.key(opProxySecret), e.key(opRouteSecret)
		e.updateRJ("cart", func(rj *v1alpha1.RangerJob) {
			rj.Annotations = map[string]string{v1alpha1.AnnotationRotate: "1"}
		})
		e.reconcile("cart")
		newProxy, newRouting := e.key(opProxySecret), e.key(opRouteSecret)
		if newProxy == oldProxy || newRouting == oldRouting {
			t.Fatal("rotation did not re-mint every key")
		}
		e.wantWorks("rotated proxy key", newProxy)
		e.wantWorks("rotated routing key", newRouting)
		e.wantUnauthenticated("pre-rotation proxy key", oldProxy)
		e.wantUnauthenticated("pre-rotation routing key", oldRouting)
		if got := e.readRJ("cart").Status.ObservedRotation; got != "1" {
			t.Errorf("observedRotation = %q, want 1", got)
		}
		e.reconcile("cart")
		if e.key(opProxySecret) != newProxy {
			t.Error("a recorded rotation re-minted again")
		}
		proxyKey, routingKey = newProxy, newRouting
	})

	// 7. A job someone else made is refused until adopted.
	t.Run("adoption", func(t *testing.T) {
		legacy, err := e.adminJ.CreateJob(e.ctx, &jobsv1.CreateJobRequest{
			Namespace: opNS, Name: "legacy", Description: "hand made",
			Spec: &jobsv1.JobSpec{LoadSource: "router", RebalanceInterval: durationpb.New(75 * time.Second)},
		})
		if err != nil {
			t.Fatal(err)
		}
		before := legacy.GetJob()
		e.addRJ(opRJ(opNS, "legacy", "uid-legacy-1", func(rj *v1alpha1.RangerJob) { rj.Spec.Description = "adopted" }))

		e.reconcile("legacy")
		rj := e.readRJ("legacy")
		c := e.condition(rj, v1alpha1.ConditionSynced)
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != v1alpha1.ReasonAdoptionRefused {
			t.Fatalf("Synced condition = %+v, want False/%s", c, v1alpha1.ReasonAdoptionRefused)
		}
		after := e.mustGetJob("legacy")
		if after.GetDescription() != "hand made" || len(after.GetLabels()) != 0 ||
			after.GetSpec().GetRebalanceInterval().AsDuration() != 75*time.Second || after.GetId() != before.GetId() {
			t.Errorf("refused job was touched: %v", after)
		}

		// The annotation alone is not consent: Ranger's side must give it too.
		e.updateRJ("legacy", func(rj *v1alpha1.RangerJob) {
			rj.Annotations = map[string]string{v1alpha1.AnnotationAdopt: "true"}
		})
		e.reconcile("legacy")
		c = e.condition(e.readRJ("legacy"), v1alpha1.ConditionSynced)
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != v1alpha1.ReasonAdoptionRefused {
			t.Fatalf("with the annotation alone, Synced = %+v, want False/%s", c, v1alpha1.ReasonAdoptionRefused)
		}
		if !strings.Contains(c.Message, "ranger job allow-adoption "+opNS+"/legacy --rangerjob-uid uid-legacy-1") {
			t.Errorf("message = %q, want the allow-adoption command", c.Message)
		}
		if got := e.mustGetJob("legacy"); len(got.GetLabels()) != 0 || got.GetDescription() != "hand made" {
			t.Errorf("the job was touched by an adoption without consent: %v", got)
		}

		// A Ranger admin consents, for this RangerJob's UID only (what
		// `ranger job allow-adoption` writes).
		if _, err := e.adminJ.UpdateJob(e.ctx, &jobsv1.UpdateJobRequest{
			Job:        &jobsv1.Job{Id: before.GetId(), Namespace: opNS, Name: "legacy", Labels: map[string]string{v1alpha1.JobLabelAdoptableBy: "uid-legacy-1"}},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}},
		}); err != nil {
			t.Fatalf("allow-adoption: %v", err)
		}
		e.events()
		e.reconcile("legacy")
		adopted := e.mustGetJob("legacy")
		if adopted.GetId() != before.GetId() {
			t.Errorf("adoption changed the job id: %s -> %s", before.GetId(), adopted.GetId())
		}
		if _, still := adopted.GetLabels()[v1alpha1.JobLabelAdoptableBy]; still {
			t.Errorf("the consent label survived the adoption: %v", adopted.GetLabels())
		}
		if got := adopted.GetLabels()[v1alpha1.JobLabelOwnerUID]; got != "uid-legacy-1" {
			t.Errorf("adopted job owner-uid = %q, want uid-legacy-1 (labels %v)", got, adopted.GetLabels())
		}
		if adopted.GetDescription() != "adopted" || adopted.GetSpec().GetRebalanceInterval().AsDuration() != 30*time.Second {
			t.Errorf("adopted job was not reverted to the CR: %v", adopted)
		}
		if !opHasEvent(e.events(), "Normal", "JobAdopted") {
			t.Error("no JobAdopted event")
		}
		if c := e.condition(e.readRJ("legacy"), v1alpha1.ConditionSynced); c == nil || c.Status != metav1.ConditionTrue {
			t.Errorf("Synced condition after adoption = %+v", c)
		}
		// cart was not disturbed.
		e.wantRebalance("cart", 45*time.Second)
	})

	// 8. Deleting the CR deletes the job and revokes every key.
	t.Run("deletion", func(t *testing.T) {
		e.updateRJ("cart", func(rj *v1alpha1.RangerJob) {
			now := metav1.NewTime(time.Now())
			rj.DeletionTimestamp = &now
		})
		e.reconcile("cart")

		if _, err := e.adminJ.GetJobStatus(e.ctx, &jobsv1.GetJobStatusRequest{Job: cartRef}); opCode(err) != connect.CodeNotFound {
			t.Errorf("GetJobStatus after deletion = %v, want not_found", err)
		}
		e.wantUnauthenticated("proxy key after deletion", proxyKey)
		e.wantUnauthenticated("routing key after deletion", routingKey)
		list, err := e.adminK.ListAPIKeys(e.ctx, &apikeysv1.ListAPIKeysRequest{NamePrefix: proto.String(v1alpha1.KeyNamePrefix(opInstance, opUID))})
		if err != nil {
			t.Fatal(err)
		}
		if len(list.GetApiKeys()) != 0 {
			t.Errorf("%d cart keys still valid after deletion: %v", len(list.GetApiKeys()), list.GetApiKeys())
		}
		if fs := e.readRJ("cart").Finalizers; slices.Contains(fs, v1alpha1.Finalizer(opInstance)) {
			t.Errorf("finalizer still present: %v", fs)
		}
		// The other RangerJob's job and the unrelated job survive.
		if _, err := e.getJob("legacy"); err != nil {
			t.Errorf("legacy job after cart deletion: %v", err)
		}
		if _, err := e.getJob("other"); err != nil {
			t.Errorf("other job after cart deletion: %v", err)
		}
	})
}

// TestOperatorLongNameWithJobName: a RangerJob named with the full 253
// characters Kubernetes allows works through spec.jobName, against the real
// server's validation of labels, key names and Secret data.
func TestOperatorLongNameWithJobName(t *testing.T) {
	e := newOpEnv(t)
	name := strings.Repeat("a", 200)
	e.addRJ(opRJ(opNS, name, "uid-long-1", func(rj *v1alpha1.RangerJob) {
		rj.Spec.JobName = "long"
		rj.Spec.Credentials = []v1alpha1.Credential{{Role: v1alpha1.RoleProxy, SecretName: "long-" + strings.Repeat("s", 200)}}
	}))
	e.reconcileNamed(name)

	rj := e.readRJNamed(name)
	if c := e.condition(rj, v1alpha1.ConditionSynced); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("Synced = %+v (lastError %q)", c, rj.Status.LastError)
	}
	job, err := e.getJob("long")
	if err != nil {
		t.Fatal(err)
	}
	if job.GetLabels()[v1alpha1.JobLabelOwnerUID] != "uid-long-1" {
		t.Errorf("labels = %v", job.GetLabels())
	}
	keys, err := e.adminK.ListAPIKeys(e.ctx, &apikeysv1.ListAPIKeysRequest{NamePrefix: proto.String(v1alpha1.KeyNamePrefix(opInstance, "uid-long-1"))})
	if err != nil || len(keys.GetApiKeys()) != 1 {
		t.Fatalf("keys = %v, %v", keys.GetApiKeys(), err)
	}
	if keys.GetApiKeys()[0].GetJobId() != job.GetId() {
		t.Errorf("key scoped to %q, want the job id %q", keys.GetApiKeys()[0].GetJobId(), job.GetId())
	}
}

func (e *opEnv) reconcileNamed(name string) {
	e.t.Helper()
	if _, err := e.r.Reconcile(e.ctx, opNS, name); err != nil {
		e.t.Fatalf("Reconcile(%s/%.20s…): %v", opNS, name, err)
	}
}

func (e *opEnv) readRJNamed(name string) *v1alpha1.RangerJob { return e.readRJ(name) }
