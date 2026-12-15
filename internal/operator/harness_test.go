package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	testingclock "k8s.io/utils/clock/testing"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

const testAdvertiseURL = "https://ranger.example.test"

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// env is one reconciler wired to a fake Ranger and a fake Kubernetes API.
type env struct {
	t      *testing.T
	ranger *fakeRanger
	kube   *fake.FakeDynamicClient
	rec    *record.FakeRecorder
	clock  *testingclock.FakeClock
	logs   *syncBuffer
	r      *Reconciler
	deps   Deps
}

type envOpt func(*Deps)

func withAllowNamespaceOverride() envOpt { return func(d *Deps) { d.AllowJobNamespaceOverride = true } }

func withInstance(name string) envOpt { return func(d *Deps) { d.Instance = name } }

func withPolicy(p v1alpha1.Policy) envOpt { return func(d *Deps) { d.Policy = p } }

// installConcurrencyControl makes the fake API server do what the real one
// does on writes: every stored object has a resourceVersion that changes with
// each write, and an update that carries a stale one is a Conflict. Without it
// the fake accepts any write and the "conditional on resourceVersion" claims
// of the operator would be untested.
func (e *env) installConcurrencyControl() {
	var rv atomic.Int64
	stamp := func(a clienttesting.Action) runtime.Object {
		if act, ok := a.(interface{ GetObject() runtime.Object }); ok {
			return act.GetObject()
		}
		return nil
	}
	e.kube.PrependReactor("create", "*", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if u, ok := stamp(a).(*unstructured.Unstructured); ok {
			u.SetResourceVersion(strconv.FormatInt(rv.Add(1), 10))
		}
		return false, nil, nil
	})
	e.kube.PrependReactor("update", "*", func(a clienttesting.Action) (bool, runtime.Object, error) {
		u, ok := stamp(a).(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		if have := u.GetResourceVersion(); have != "" {
			cur, err := e.kube.Tracker().Get(a.GetResource(), u.GetNamespace(), u.GetName())
			if err == nil {
				if stored, ok := cur.(*unstructured.Unstructured); ok && stored.GetResourceVersion() != have {
					return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), u.GetName(), errors.New("the object has been modified"))
				}
			}
		}
		u.SetResourceVersion(strconv.FormatInt(rv.Add(1), 10))
		return false, nil, nil
	})
}

// failKube makes every verb call on resource (and subresource, "" for the
// object) fail with err until the returned heal is called.
func (e *env) failKube(verb, resource, subresource string, err error) (heal func()) {
	var healed atomic.Bool
	e.kube.PrependReactor(verb, resource, func(a clienttesting.Action) (bool, runtime.Object, error) {
		if healed.Load() || a.GetSubresource() != subresource {
			return false, nil, nil
		}
		return true, nil, err
	})
	return func() { healed.Store(true) }
}

// reconcilerFor builds another reconciler over the same Ranger and the same
// cluster, as a second operator instance (or the same one after a restart with
// other flags) would be.
func (e *env) reconcilerFor(edit func(*Deps)) *Reconciler {
	e.t.Helper()
	d := e.deps
	edit(&d)
	r, err := NewReconciler(d)
	if err != nil {
		e.t.Fatal(err)
	}
	return r
}

func newEnv(t *testing.T, opts ...envOpt) *env {
	t.Helper()
	clk := testingclock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	fr := newFakeRanger(t, clk)
	jobs, keys := fr.clients()
	scheme := runtime.NewScheme()
	kube := fake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		v1alpha1.GroupVersionResource:       "RangerJobList",
		secretsGVR:                          "SecretList",
		{Version: "v1", Resource: "events"}: "EventList",
	})
	e := &env{t: t, ranger: fr, kube: kube, rec: record.NewFakeRecorder(100), clock: clk, logs: &syncBuffer{}}
	e.deps = Deps{
		Jobs: jobs, APIKeys: keys, Dynamic: kube,
		RangerJobs: e.get(v1alpha1.GroupVersionResource),
		Secrets:    e.get(secretsGVR),
		Recorder:   e.rec, AdvertiseURL: testAdvertiseURL, ClaimUnassigned: true,
		ResyncInterval: 30 * time.Second, Clock: clk,
		Logger: slog.New(slog.NewTextHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
	for _, o := range opts {
		o(&e.deps)
	}
	e.installConcurrencyControl()
	r, err := NewReconciler(e.deps)
	if err != nil {
		t.Fatal(err)
	}
	e.r = r
	return e
}

// get reads straight from the fake client, as an always-fresh informer cache.
func (e *env) get(gvr schema.GroupVersionResource) ObjectGetter {
	return func(namespace, name string) (*unstructured.Unstructured, error) {
		return e.kube.Resource(gvr).Namespace(namespace).Get(context.Background(), name, metav1.GetOptions{})
	}
}

// rangerJob builds a RangerJob object. edit may change the spec first.
func mkRJ(namespace, name, uid string, edit func(*v1alpha1.RangerJob)) *v1alpha1.RangerJob {
	rj := &v1alpha1.RangerJob{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Generation: 1},
	}
	rj.UID = types.UID(uid)
	if edit != nil {
		edit(rj)
	}
	return rj
}

// addRJ stores a RangerJob in the fake API server.
func (e *env) addRJ(rj *v1alpha1.RangerJob) {
	e.t.Helper()
	u, err := v1alpha1.ToUnstructured(rj)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.kube.Resource(v1alpha1.GroupVersionResource).Namespace(rj.Namespace).Create(context.Background(), u, metav1.CreateOptions{}); err != nil {
		e.t.Fatal(err)
	}
}

// updateRJ edits the stored RangerJob as a user would.
func (e *env) updateRJ(namespace, name string, edit func(*v1alpha1.RangerJob)) {
	e.t.Helper()
	rj := e.readRJ(namespace, name)
	rj.TypeMeta = metav1.TypeMeta{}
	edit(rj)
	u, err := v1alpha1.ToUnstructured(rj)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.kube.Resource(v1alpha1.GroupVersionResource).Namespace(namespace).Update(context.Background(), u, metav1.UpdateOptions{}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) readRJ(namespace, name string) *v1alpha1.RangerJob {
	e.t.Helper()
	u, err := e.kube.Resource(v1alpha1.GroupVersionResource).Namespace(namespace).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		e.t.Fatalf("get RangerJob %s/%s: %v", namespace, name, err)
	}
	rj, err := v1alpha1.FromUnstructured(u)
	if err != nil {
		e.t.Fatal(err)
	}
	return rj
}

// markDeleted sets the deletion timestamp, as the API server does for an
// object that has finalizers.
func (e *env) markDeleted(namespace, name string) {
	e.t.Helper()
	e.updateRJ(namespace, name, func(rj *v1alpha1.RangerJob) {
		now := metav1.NewTime(e.clock.Now())
		rj.DeletionTimestamp = &now
	})
}

func (e *env) readSecret(namespace, name string) *corev1.Secret {
	e.t.Helper()
	u, err := e.kube.Resource(secretsGVR).Namespace(namespace).Get(context.Background(), name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		e.t.Fatal(err)
	}
	s, err := secretFromUnstructured(u)
	if err != nil {
		e.t.Fatal(err)
	}
	return s
}

func (e *env) putSecret(s *corev1.Secret) {
	e.t.Helper()
	u, err := secretToUnstructured(s)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.kube.Resource(secretsGVR).Namespace(s.Namespace).Create(context.Background(), u, metav1.CreateOptions{}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) deleteSecret(namespace, name string) {
	e.t.Helper()
	if err := e.kube.Resource(secretsGVR).Namespace(namespace).Delete(context.Background(), name, metav1.DeleteOptions{}); err != nil {
		e.t.Fatal(err)
	}
}

// reconcile runs one Reconcile and returns what it returned.
func (e *env) reconcile(namespace, name string) (Result, error) {
	e.t.Helper()
	return e.r.Reconcile(context.Background(), namespace, name)
}

// mustReconcile runs one Reconcile that must not fail.
func (e *env) mustReconcile(namespace, name string) Result {
	e.t.Helper()
	res, err := e.reconcile(namespace, name)
	if err != nil {
		e.t.Fatalf("Reconcile(%s/%s): %v", namespace, name, err)
	}
	return res
}

// settle reconciles until the RangerJob's status stops changing, as the
// controller would after each informer event.
func (e *env) settle(namespace, name string) Result {
	e.t.Helper()
	var res Result
	for i := 0; i < 6; i++ {
		before := e.writes()
		res = e.mustReconcile(namespace, name)
		if e.writes() == before {
			return res
		}
	}
	e.t.Fatalf("RangerJob %s/%s did not settle", namespace, name)
	return res
}

// writes counts mutating calls to the fake API server so far.
func (e *env) writes() int {
	n := 0
	for _, a := range e.kube.Actions() {
		switch a.GetVerb() {
		case "create", "update", "patch", "delete":
			n++
		}
	}
	return n
}

// actions counts the API server calls of verb on resource (and subresource).
func (e *env) actions(verb, resource, subresource string) int {
	n := 0
	for _, a := range e.kube.Actions() {
		if a.GetVerb() == verb && a.GetResource().Resource == resource && a.GetSubresource() == subresource {
			n++
		}
	}
	return n
}

func (e *env) condition(rj *v1alpha1.RangerJob, typ string) *metav1.Condition {
	for i := range rj.Status.Conditions {
		if rj.Status.Conditions[i].Type == typ {
			return &rj.Status.Conditions[i]
		}
	}
	return nil
}

// wantCondition fails unless the RangerJob has the condition with this status and reason.
func (e *env) wantCondition(rj *v1alpha1.RangerJob, typ string, status metav1.ConditionStatus, reason string) {
	e.t.Helper()
	c := e.condition(rj, typ)
	if c == nil {
		e.t.Fatalf("no %s condition; conditions = %+v", typ, rj.Status.Conditions)
	}
	if c.Status != status || c.Reason != reason {
		e.t.Fatalf("%s = %s/%s (%s), want %s/%s", typ, c.Status, c.Reason, c.Message, status, reason)
	}
}

// events drains the recorded events as "Type Reason message" lines.
func (e *env) events() []string {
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

func hasEvent(events []string, typ, reason string) bool {
	for _, ev := range events {
		if strings.HasPrefix(ev, typ+" "+reason+" ") {
			return true
		}
	}
	return false
}

// liveTask is a task of a published assignment.
func liveTask(id string) *jobsv1.TaskStatus { return &jobsv1.TaskStatus{TaskId: id, Live: true} }

func secretKey(s *corev1.Secret) string { return string(s.Data[v1alpha1.SecretKeyAPIKey]) }

type unstructuredT = unstructured.Unstructured

func notFound() error {
	return apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, "x")
}

func toJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return err.Error()
	}
	return string(b)
}

// secretOf is a Secret in the test namespace that no RangerJob owns.
func secretOf(name string, data map[string][]byte) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: name}, Data: data}
}
