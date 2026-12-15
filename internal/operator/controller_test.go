package operator

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/utils/ptr"

	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

const testInstance = "default"

func rangerJob(namespace, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": v1alpha1.APIVersion,
		"kind":       v1alpha1.Kind,
		"metadata":   map[string]any{"namespace": namespace, "name": name, "uid": "uid-" + name},
		"spec":       map[string]any{},
	}}
}

func credentialSecret(namespace, name string, mutate func(*unstructured.Unstructured)) *unstructured.Unstructured {
	s := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata":   map[string]any{"namespace": namespace, "name": name},
	}}
	s.SetLabels(map[string]string{v1alpha1.LabelManagedBy: v1alpha1.ManagedBy, v1alpha1.LabelOperatorInstance: testInstance})
	if mutate != nil {
		mutate(s)
	}
	return s
}

// recorder collects the keys a Controller reconciles.
type recorder struct {
	mu   sync.Mutex
	keys []types.NamespacedName
	ch   chan types.NamespacedName
}

func newRecorder() *recorder { return &recorder{ch: make(chan types.NamespacedName, 1000)} }

func (r *recorder) record(k types.NamespacedName) {
	r.mu.Lock()
	r.keys = append(r.keys, k)
	r.mu.Unlock()
	r.ch <- k
}

func (r *recorder) wait(t *testing.T, want types.NamespacedName) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case k := <-r.ch:
			if k == want {
				return
			}
		case <-timeout:
			t.Fatalf("%v was never reconciled", want)
		}
	}
}

// nothing fails if any key is reconciled within d.
func (r *recorder) nothing(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case k := <-r.ch:
		t.Fatalf("unexpected reconcile of %v", k)
	case <-time.After(d):
	}
}

func (r *recorder) none(t *testing.T, key types.NamespacedName, within time.Duration) {
	t.Helper()
	timeout := time.After(within)
	for {
		select {
		case k := <-r.ch:
			if k == key {
				t.Fatalf("%v was reconciled but should not have been", key)
			}
		case <-timeout:
			return
		}
	}
}

// startController runs a Controller over objs until the test ends, returning
// it once its caches have synced.
func startController(t *testing.T, namespaces []string, workers int, reconcile ReconcileFunc, objs ...runtime.Object) (*Controller, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	fake := newFakeDynamic(objs...)
	c, err := NewController(ControllerConfig{Client: fake, Namespaces: namespaces, Workers: workers, Instance: testInstance})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, reconcile) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("Run did not return after its context ended")
		}
	})
	deadline := time.Now().Add(10 * time.Second)
	for !c.Ready() {
		if time.Now().After(deadline) {
			t.Fatal("caches never synced")
		}
		time.Sleep(5 * time.Millisecond)
	}
	return c, fake
}

func TestControllerReconcilesExistingAndNewRangerJobs(t *testing.T) {
	rec := newRecorder()
	_, fake := startController(t, []string{"shop"}, 2, func(_ context.Context, ns, name string) (Result, error) {
		rec.record(types.NamespacedName{Namespace: ns, Name: name})
		return Result{}, nil
	}, rangerJob("shop", "cart"))
	rec.wait(t, types.NamespacedName{Namespace: "shop", Name: "cart"})

	if _, err := fake.Resource(v1alpha1.GroupVersionResource).Namespace("shop").Create(t.Context(), rangerJob("shop", "orders"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	rec.wait(t, types.NamespacedName{Namespace: "shop", Name: "orders"})

	// A delete event enqueues too: the reconcile finds the object gone (or
	// finalizing) and cleans up.
	if err := fake.Resource(v1alpha1.GroupVersionResource).Namespace("shop").Delete(t.Context(), "cart", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	rec.wait(t, types.NamespacedName{Namespace: "shop", Name: "cart"})
}

func TestControllerSecretEventsEnqueueTheOwningRangerJob(t *testing.T) {
	tests := []struct {
		name   string
		secret *unstructured.Unstructured
		want   string // owner name; "" means no reconcile
	}{
		{
			name: "controller owner reference",
			secret: credentialSecret("shop", "cart-proxy", func(s *unstructured.Unstructured) {
				s.SetOwnerReferences([]metav1.OwnerReference{
					{APIVersion: "apps/v1", Kind: "Deployment", Name: "unrelated", UID: "u0", Controller: ptr.To(true)},
					{APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.Kind, Name: "cart", UID: "u1", Controller: ptr.To(true)},
				})
			}),
			want: "cart",
		},
		{
			// The first version also mapped a name label; a name does not fit a
			// label value (H2), so the owner reference is the only link.
			name: "the uid label alone is not an owner",
			secret: credentialSecret("shop", "cart-routing", func(s *unstructured.Unstructured) {
				l := s.GetLabels()
				l[v1alpha1.LabelRangerJobUID] = "uid-orders"
				s.SetLabels(l)
			}),
			want: "",
		},
		{
			name: "another operator instance's Secret is not watched",
			secret: credentialSecret("shop", "cart-other", func(s *unstructured.Unstructured) {
				l := s.GetLabels()
				l[v1alpha1.LabelOperatorInstance] = "other"
				s.SetLabels(l)
				s.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.Kind, Name: "cart", UID: "u1", Controller: ptr.To(true)}})
			}),
			want: "",
		},
		{
			name: "a Secret without an instance label is not watched",
			secret: credentialSecret("shop", "cart-legacy", func(s *unstructured.Unstructured) {
				s.SetLabels(map[string]string{v1alpha1.LabelManagedBy: v1alpha1.ManagedBy})
				s.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.Kind, Name: "cart", UID: "u1", Controller: ptr.To(true)}})
			}),
			want: "",
		},
		{
			name: "non-controller RangerJob reference is not an owner",
			secret: credentialSecret("shop", "stray", func(s *unstructured.Unstructured) {
				s.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.Kind, Name: "cart", UID: "u1"}})
			}),
			want: "",
		},
		{
			name:   "no owner and no label",
			secret: credentialSecret("shop", "orphan", nil),
			want:   "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := newRecorder()
			_, fake := startController(t, []string{"shop"}, 1, func(_ context.Context, ns, name string) (Result, error) {
				rec.record(types.NamespacedName{Namespace: ns, Name: name})
				return Result{}, nil
			})
			if _, err := fake.Resource(secretInformerGVR).Namespace("shop").Create(t.Context(), tt.secret, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			if tt.want == "" {
				rec.nothing(t, 300*time.Millisecond)
				return
			}
			rec.wait(t, types.NamespacedName{Namespace: "shop", Name: tt.want})
			// Deleting the Secret re-enqueues its owner so the credential is re-minted.
			if err := fake.Resource(secretInformerGVR).Namespace("shop").Delete(t.Context(), tt.secret.GetName(), metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			rec.wait(t, types.NamespacedName{Namespace: "shop", Name: tt.want})
		})
	}
}

func TestControllerGettersReadTheCaches(t *testing.T) {
	c, _ := startController(t, []string{"shop"}, 1, func(context.Context, string, string) (Result, error) { return Result{}, nil },
		rangerJob("shop", "cart"), credentialSecret("shop", "cart-proxy", nil))

	got, err := c.RangerJobs("shop", "cart")
	if err != nil || got.GetName() != "cart" {
		t.Fatalf("RangerJobs = %v, %v", got, err)
	}
	// A returned object is the caller's to modify: the cache must not change.
	got.SetLabels(map[string]string{"mutated": "yes"})
	again, _ := c.RangerJobs("shop", "cart")
	if len(again.GetLabels()) != 0 {
		t.Fatalf("the getter returned the cached object itself: labels %v", again.GetLabels())
	}
	if _, err := c.Secrets("shop", "cart-proxy"); err != nil {
		t.Fatalf("Secrets: %v", err)
	}

	for name, get := range map[string]func() error{
		"missing RangerJob":        func() error { _, err := c.RangerJobs("shop", "nope"); return err },
		"RangerJob, other ns":      func() error { _, err := c.RangerJobs("other", "cart"); return err },
		"missing Secret":           func() error { _, err := c.Secrets("shop", "nope"); return err },
		"Secret in unwatched ns":   func() error { _, err := c.Secrets("other", "cart-proxy"); return err },
		"RangerJob read as Secret": func() error { _, err := c.Secrets("shop", "cart"); return err },
	} {
		if err := get(); !apierrors.IsNotFound(err) {
			t.Errorf("%s: err = %v, want NotFound", name, err)
		}
	}
}

func TestControllerWatchesAllNamespaces(t *testing.T) {
	rec := newRecorder()
	c, _ := startController(t, []string{metav1.NamespaceAll}, 1, func(_ context.Context, ns, name string) (Result, error) {
		rec.record(types.NamespacedName{Namespace: ns, Name: name})
		return Result{}, nil
	}, rangerJob("a", "one"), rangerJob("b", "two"))
	rec.wait(t, types.NamespacedName{Namespace: "a", Name: "one"})
	rec.wait(t, types.NamespacedName{Namespace: "b", Name: "two"})
	if _, err := c.RangerJobs("b", "two"); err != nil {
		t.Fatalf("a cluster-wide cache must serve any namespace: %v", err)
	}
}

func TestControllerOnlyWatchesConfiguredNamespaces(t *testing.T) {
	rec := newRecorder()
	startController(t, []string{"a"}, 1, func(_ context.Context, ns, name string) (Result, error) {
		rec.record(types.NamespacedName{Namespace: ns, Name: name})
		return Result{}, nil
	}, rangerJob("a", "one"), rangerJob("b", "two"))
	rec.wait(t, types.NamespacedName{Namespace: "a", Name: "one"})
	rec.none(t, types.NamespacedName{Namespace: "b", Name: "two"}, 300*time.Millisecond)
}

func TestControllerRequeuesAfterWithJitterAndRetriesErrors(t *testing.T) {
	var calls atomic.Int32
	rec := newRecorder()
	c, _ := startController(t, []string{"shop"}, 1, func(_ context.Context, ns, name string) (Result, error) {
		n := calls.Add(1)
		rec.record(types.NamespacedName{Namespace: ns, Name: name})
		switch n {
		case 1:
			return Result{}, errors.New("ranger unavailable") // → rate-limited retry (≥1s)
		case 2:
			return Result{RequeueAfter: 50 * time.Millisecond}, nil // → resync
		}
		return Result{}, nil
	}, rangerJob("shop", "cart"))
	_ = c
	start := time.Now()
	for range 3 {
		rec.wait(t, types.NamespacedName{Namespace: "shop", Name: "cart"})
	}
	if d := time.Since(start); d < retryBaseDelay {
		t.Fatalf("the retry after a failure came after %s, before the %s backoff", d, retryBaseDelay)
	}
	rec.none(t, types.NamespacedName{Namespace: "shop", Name: "cart"}, 300*time.Millisecond)
}

func TestControllerWithJitterBounds(t *testing.T) {
	c := &Controller{}
	d := 30 * time.Second
	for _, tt := range []struct {
		j        float64
		min, max time.Duration
	}{
		{-1, 27 * time.Second, 27 * time.Second},
		{0, 30 * time.Second, 30 * time.Second},
		{0.999999, 32*time.Second + 900*time.Millisecond, 33 * time.Second},
	} {
		c.jitter = func() float64 { return tt.j }
		if got := c.withJitter(d); got < tt.min || got > tt.max {
			t.Errorf("jitter %v: %s outside [%s, %s]", tt.j, got, tt.min, tt.max)
		}
	}
}

func TestControllerConflictRetriesQuicklyWithoutBackoff(t *testing.T) {
	var calls atomic.Int32
	rec := newRecorder()
	startController(t, []string{"shop"}, 1, func(_ context.Context, ns, name string) (Result, error) {
		rec.record(types.NamespacedName{Namespace: ns, Name: name})
		if calls.Add(1) == 1 {
			return Result{}, apierrors.NewConflict(v1alpha1.GroupVersionResource.GroupResource(), name, errors.New("stale"))
		}
		return Result{}, nil
	}, rangerJob("shop", "cart"))
	start := time.Now()
	rec.wait(t, types.NamespacedName{Namespace: "shop", Name: "cart"})
	rec.wait(t, types.NamespacedName{Namespace: "shop", Name: "cart"})
	if d := time.Since(start); d >= retryBaseDelay {
		t.Fatalf("a write conflict took %s to retry; it must not wait out the failure backoff", d)
	}
}

func TestControllerRecoversFromPanics(t *testing.T) {
	var bad, good atomic.Int32
	startController(t, []string{"shop"}, 1, func(_ context.Context, _, name string) (Result, error) {
		if name == "good" {
			good.Add(1)
			return Result{}, nil
		}
		if bad.Add(1) == 1 {
			panic("boom")
		}
		return Result{}, nil
	}, rangerJob("shop", "bad"), rangerJob("shop", "good"))
	// The other RangerJob is reconciled, the operator survives, and the
	// panicking one is retried with backoff.
	deadline := time.Now().Add(10 * time.Second)
	for good.Load() < 1 || bad.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("good reconciled %d times, bad %d times; want >=1 and >=2", good.Load(), bad.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestControllerNeverReconcilesOneKeyConcurrently(t *testing.T) {
	var (
		mu      sync.Mutex
		running = map[string]int{}
		overlap atomic.Bool
		peak    atomic.Int32
		total   atomic.Int32
		active  atomic.Int32
	)
	objs := []runtime.Object{}
	for _, n := range []string{"a", "b", "c", "d"} {
		objs = append(objs, rangerJob("shop", n))
	}
	var ctrl atomic.Pointer[Controller]
	var sawFinal atomic.Bool
	c, fake := startController(t, []string{"shop"}, 8, func(_ context.Context, _, name string) (Result, error) {
		if cc := ctrl.Load(); cc != nil && name == "a" {
			if cur, err := cc.RangerJobs("shop", name); err == nil && cur.GetLabels()["i"] == "final" {
				sawFinal.Store(true)
			}
		}
		mu.Lock()
		running[name]++
		if running[name] > 1 {
			overlap.Store(true)
		}
		mu.Unlock()
		if n := active.Add(1); n > peak.Load() {
			peak.Store(n)
		}
		time.Sleep(20 * time.Millisecond)
		active.Add(-1)
		mu.Lock()
		running[name]--
		mu.Unlock()
		total.Add(1)
		return Result{}, nil
	}, objs...)
	ctrl.Store(c)
	// Hammer one key with updates while it reconciles; the last one is "final".
	for i := range 20 {
		label := string(rune('a' + i))
		if i == 19 {
			label = "final"
		}
		cur, err := fake.Resource(v1alpha1.GroupVersionResource).Namespace("shop").Get(t.Context(), "a", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		cur.SetLabels(map[string]string{"i": label})
		if _, err := fake.Resource(v1alpha1.GroupVersionResource).Namespace("shop").Update(t.Context(), cur, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	for deadline := time.Now().Add(10 * time.Second); !sawFinal.Load(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the final update was never reconciled")
		}
	}
	if overlap.Load() {
		t.Fatal("one RangerJob was reconciled by two workers at once")
	}
	if peak.Load() < 2 {
		t.Logf("peak concurrency %d: different RangerJobs did not overlap on this run", peak.Load())
	}
}

func TestNewControllerValidates(t *testing.T) {
	c := newFakeDynamic()
	for name, cfg := range map[string]ControllerConfig{
		"no client":        {Namespaces: []string{"a"}, Workers: 1},
		"no namespaces":    {Client: c, Workers: 1},
		"zero workers":     {Client: c, Namespaces: []string{"a"}, Workers: 0},
		"too many workers": {Client: c, Namespaces: []string{"a"}, Workers: MaxWorkers + 1},
		"bad instance":     {Client: c, Namespaces: []string{"a"}, Workers: 1, Instance: "Not_A_Label"},
		"long instance":    {Client: c, Namespaces: []string{"a"}, Workers: 1, Instance: strings.Repeat("a", 41)},
	} {
		if _, err := NewController(cfg); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	for _, w := range []int{MinWorkers, MaxWorkers} {
		if _, err := NewController(ControllerConfig{Client: c, Namespaces: []string{"a"}, Workers: w}); err != nil {
			t.Errorf("workers %d: %v", w, err)
		}
	}
}

func TestControllerSecretGetterOnlySeesItsInstance(t *testing.T) {
	other := credentialSecret("shop", "theirs", func(s *unstructured.Unstructured) {
		l := s.GetLabels()
		l[v1alpha1.LabelOperatorInstance] = "other"
		s.SetLabels(l)
	})
	c, _ := startController(t, []string{"shop"}, 1, func(context.Context, string, string) (Result, error) { return Result{}, nil },
		credentialSecret("shop", "mine", nil), other)
	if _, err := c.Secrets("shop", "mine"); err != nil {
		t.Fatalf("own Secret: %v", err)
	}
	if _, err := c.Secrets("shop", "theirs"); !apierrors.IsNotFound(err) {
		t.Fatalf("another instance's Secret: err = %v, want NotFound", err)
	}
}

// TestSelectorFilterPassesBookmarks: the instance filter on the Secret watch
// must never drop a BOOKMARK. With client-go's streaming list, the bookmark
// annotated k8s.io/initial-events-end is what ends the initial list; the
// first version filtered it out by its (absent) labels, and on a real API
// server the Secret informer never synced, so the leader never became ready.
func TestSelectorFilterPassesBookmarks(t *testing.T) {
	match, err := labels.Parse("app.kubernetes.io/managed-by=ranger-operator,ranger.reliantlabs.io/operator-instance=a")
	if err != nil {
		t.Fatal(err)
	}
	filter := selectorFilter(match)
	obj := func(l map[string]string) *unstructured.Unstructured {
		u := &unstructured.Unstructured{}
		u.SetLabels(l)
		return u
	}
	bookmark := obj(nil)
	bookmark.SetAnnotations(map[string]string{"k8s.io/initial-events-end": "true"})
	mine := map[string]string{"app.kubernetes.io/managed-by": "ranger-operator", "ranger.reliantlabs.io/operator-instance": "a"}
	theirs := map[string]string{"app.kubernetes.io/managed-by": "ranger-operator", "ranger.reliantlabs.io/operator-instance": "b"}
	for _, tt := range []struct {
		name string
		ev   watch.Event
		keep bool
	}{
		{"initial-events-end bookmark", watch.Event{Type: watch.Bookmark, Object: bookmark}, true},
		{"error event", watch.Event{Type: watch.Error, Object: obj(nil)}, true},
		{"this instance's Secret", watch.Event{Type: watch.Added, Object: obj(mine)}, true},
		{"another instance's Secret added", watch.Event{Type: watch.Added, Object: obj(theirs)}, false},
		{"another instance's Secret modified", watch.Event{Type: watch.Modified, Object: obj(theirs)}, false},
		{"another instance's Secret deleted", watch.Event{Type: watch.Deleted, Object: obj(theirs)}, false},
	} {
		if _, keep := filter(tt.ev); keep != tt.keep {
			t.Errorf("%s: kept = %v, want %v", tt.name, keep, tt.keep)
		}
	}
}
