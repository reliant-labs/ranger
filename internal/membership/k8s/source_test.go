package k8s

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/reliant-labs/ranger/internal/membership"
	"github.com/reliant-labs/ranger/internal/store"
)

// typed adapts client-go's fake Clientset to SliceClient.
type typed struct{ cs *fake.Clientset }

func (c typed) List(ctx context.Context, ns string, opts metav1.ListOptions) (*discoveryv1.EndpointSliceList, error) {
	return c.cs.DiscoveryV1().EndpointSlices(ns).List(ctx, opts)
}

func (c typed) Watch(ctx context.Context, ns string, opts metav1.ListOptions) (watch.Interface, error) {
	return c.cs.DiscoveryV1().EndpointSlices(ns).Watch(ctx, opts)
}

var cartParams = membership.KubernetesParams{Namespace: "shop", Service: "cart", Port: "http", AddressType: membership.AddressIPv4, ManagedBy: membership.DefaultManagedBy}

func newSource(t *testing.T, cs *fake.Clientset, allow string) *Source {
	t.Helper()
	a, err := membership.ParseAllowlist(allow)
	if err != nil {
		t.Fatal(err)
	}
	return NewForClient(typed{cs}, a, nil, 0)
}

// waitMembers polls sub until its members satisfy ok.
func waitMembers(t *testing.T, sub membership.Subscription, ok func([]store.Member, membership.Status) bool) []store.Member {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		m, st, err := sub.Members()
		if err == nil && ok(m, st) {
			return m
		}
		if time.Now().After(deadline) {
			t.Fatalf("members never matched: last %+v %+v %v", m, st, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitFor polls cond until it holds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func cartSlice(eps ...discoveryv1.Endpoint) *discoveryv1.EndpointSlice {
	return slice("cart-abc", discoveryv1.AddressTypeIPv4, []discoveryv1.EndpointPort{port("http", 8000)}, eps...)
}

func TestSourceFollowsTheService(t *testing.T) {
	other := slice("other-x", discoveryv1.AddressTypeIPv4, []discoveryv1.EndpointPort{port("http", 8000)}, ep("other", "u9", "10.0.9.9", yes, yes, no))
	other.Labels[discoveryv1.LabelServiceName] = "other"
	cs := fake.NewClientset(cartSlice(ep("cart-1", "u1", "10.0.0.1", yes, yes, no), ep("cart-2", "u2", "10.0.0.2", yes, yes, no)), other)
	src := newSource(t, cs, "shop")
	var changes atomic.Int32
	sub, err := src.Subscribe(cartParams, func() { changes.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()

	got := waitMembers(t, sub, func(m []store.Member, st membership.Status) bool { return st.Synced && len(m) == 2 })
	if got[0].TaskID != "cart-1" || got[1].TaskID != "cart-2" {
		t.Fatalf("members = %+v (another Service's slice must not count)", got)
	}
	// Notifications are delivered asynchronously, after the cache is filled.
	waitFor(t, "a change notification on sync", func() bool { return changes.Load() > 0 })
	_, st, _ := sub.Members()
	if st.LastHeard.IsZero() || st.Err != nil {
		t.Fatalf("status = %+v", st)
	}

	// cart-2 is deleted: terminating and serving, then gone; cart-1 is
	// recreated under a new UID.
	ctx := context.Background()
	slices := cs.DiscoveryV1().EndpointSlices("shop")
	before := changes.Load()
	if _, err := slices.Update(ctx, cartSlice(ep("cart-1", "u1", "10.0.0.1", yes, yes, no), ep("cart-2", "u2", "10.0.0.2", no, yes, yes)), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitMembers(t, sub, func(m []store.Member, _ membership.Status) bool {
		return len(m) == 2 && m[1].State == store.TaskStateDraining
	})
	waitFor(t, "a change notification on update", func() bool { return changes.Load() > before })
	if _, err := slices.Update(ctx, cartSlice(ep("cart-1", "u1b", "10.0.0.7", yes, yes, no)), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	got = waitMembers(t, sub, func(m []store.Member, _ membership.Status) bool { return len(m) == 1 && m[0].Incarnation == "u1b" })
	if got[0].Address != "10.0.0.7:8000" {
		t.Fatalf("recreated member = %+v", got[0])
	}
	if err := slices.Delete(ctx, "cart-abc", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	waitMembers(t, sub, func(m []store.Member, st membership.Status) bool { return st.Synced && len(m) == 0 })
}

// TestSourceRemembersTerminatingPods covers M1: a pod that goes from ready to
// terminating-and-not-serving to gone between two reads still counts as
// drained, because every slice update the informer delivered is inspected.
func TestSourceRemembersTerminatingPods(t *testing.T) {
	cs := fake.NewClientset(cartSlice(ep("cart-1", "u1", "10.0.0.1", yes, yes, no), ep("cart-2", "u2", "10.0.0.2", yes, yes, no)))
	src := newSource(t, cs, "shop")
	var changes atomic.Int32
	sub, err := src.Subscribe(cartParams, func() { changes.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	waitMembers(t, sub, func(m []store.Member, st membership.Status) bool { return st.Synced && len(m) == 2 })

	ctx := context.Background()
	slices := cs.DiscoveryV1().EndpointSlices("shop")
	before := changes.Load()
	if _, err := slices.Update(ctx, cartSlice(ep("cart-1", "u1", "10.0.0.1", yes, yes, no), ep("cart-2", "u2", "10.0.0.2", no, no, yes)), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := slices.Update(ctx, cartSlice(ep("cart-1", "u1", "10.0.0.1", yes, yes, no)), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "both updates delivered", func() bool { return changes.Load() >= before+2 })
	waitMembers(t, sub, func(m []store.Member, st membership.Status) bool {
		return len(m) == 1 && st.Terminating["cart-2"] && !st.Terminating["cart-1"]
	})
}

// TestSourceTrustsOnlyTheControllersSlices covers L4: a slice that carries
// the Service's name but not the endpoint-slice controller's managed-by
// label (anyone with create on endpointslices could write one) is not read,
// unless the job names that manager or opts out with "*".
func TestSourceTrustsOnlyTheControllersSlices(t *testing.T) {
	forged := slice("cart-forged", discoveryv1.AddressTypeIPv4, []discoveryv1.EndpointPort{port("http", 8000)}, ep("intruder", "u9", "10.9.9.9", yes, yes, no))
	forged.Labels[discoveryv1.LabelManagedBy] = "someone-else"
	unlabelled := slice("cart-bare", discoveryv1.AddressTypeIPv4, []discoveryv1.EndpointPort{port("http", 8000)}, ep("bare", "u8", "10.8.8.8", yes, yes, no))
	delete(unlabelled.Labels, discoveryv1.LabelManagedBy)
	cs := fake.NewClientset(cartSlice(ep("cart-1", "u1", "10.0.0.1", yes, yes, no)), forged, unlabelled)
	src := newSource(t, cs, "shop")
	ids := func(p membership.KubernetesParams) []string {
		t.Helper()
		sub, err := src.Subscribe(p, func() {})
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()
		var out []string
		for _, m := range waitMembers(t, sub, func(_ []store.Member, st membership.Status) bool { return st.Synced }) {
			out = append(out, m.TaskID)
		}
		return out
	}
	if got := ids(cartParams); len(got) != 1 || got[0] != "cart-1" {
		t.Fatalf("default: members %v, want only the controller's cart-1", got)
	}
	other := cartParams
	other.ManagedBy = "someone-else"
	if got := ids(other); len(got) != 1 || got[0] != "intruder" {
		t.Fatalf("managed_by someone-else: members %v", got)
	}
	any := cartParams
	any.ManagedBy = membership.AnyManager
	if got := ids(any); len(got) != 3 {
		t.Fatalf("managed_by *: members %v, want all three", got)
	}
}

// TestSourceNotifiesEverySubscriber pins the notification contract: it is
// level-triggered — onChange means "something may have changed since you
// last read" — so a subscriber that has never read is always told at least
// once, however its Subscribe interleaves with the watch's own events. A
// notification the watch sent before the subscriber registered (its sync, or
// the initial list's events) must not be the only one: the old source sent
// the sync notification to whoever was registered then, and a subscriber
// joining a synced, quiet Service was never told at all.
func TestSourceNotifiesEverySubscriber(t *testing.T) {
	cs := fake.NewClientset(cartSlice(ep("cart-1", "u1", "10.0.0.1", yes, yes, no)))
	src := newSource(t, cs, "shop")
	var firstTold atomic.Int32
	first, err := src.Subscribe(cartParams, func() { firstTold.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	waitMembers(t, first, func(m []store.Member, st membership.Status) bool { return st.Synced && len(m) == 1 })
	// Every notification the initial list causes (its Add event, and the
	// sync) has been delivered: at least two beyond Subscribe's own.
	waitFor(t, "the initial list's notifications", func() bool { return firstTold.Load() >= 2 })

	// The watch is synced and the Service quiet: nothing will happen on its
	// own, so only Subscribe itself can tell the newcomer.
	told := make(chan struct{}, 1)
	late, err := src.Subscribe(cartParams, func() {
		select {
		case told <- struct{}{}:
		default:
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer late.Close()
	select {
	case <-told:
	case <-time.After(5 * time.Second):
		t.Fatal("a subscriber that joined a synced Service was never notified")
	}
}

func TestSourceNeverSyncedReportsNothing(t *testing.T) {
	cs := fake.NewClientset(cartSlice(ep("cart-1", "u1", "10.0.0.1", yes, yes, no)))
	var failing atomic.Bool
	failing.Store(true)
	cs.PrependReactor("list", "endpointslices", func(k8stesting.Action) (bool, runtime.Object, error) {
		if failing.Load() {
			return true, nil, errors.New("connection refused")
		}
		return false, nil, nil
	})
	src := newSource(t, cs, "shop")
	sub, err := src.Subscribe(cartParams, func() {})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	// Fail static: no members, not synced, and the error is visible.
	waitMembers(t, sub, func(m []store.Member, st membership.Status) bool { return !st.Synced && m == nil && st.Err != nil })
	failing.Store(false)
	waitMembers(t, sub, func(m []store.Member, st membership.Status) bool { return st.Synced && len(m) == 1 && st.Err == nil })
}

func TestSourceKeepsCacheWhenTheAPIFails(t *testing.T) {
	cs := fake.NewClientset(cartSlice(ep("cart-1", "u1", "10.0.0.1", yes, yes, no), ep("cart-2", "u2", "10.0.0.2", yes, yes, no)))
	var failing atomic.Bool
	cs.PrependReactor("list", "endpointslices", func(k8stesting.Action) (bool, runtime.Object, error) {
		if failing.Load() {
			return true, nil, errors.New("apiserver unavailable")
		}
		return false, nil, nil
	})
	watches := make(chan *watch.FakeWatcher, 8)
	cs.PrependWatchReactor("endpointslices", func(k8stesting.Action) (bool, watch.Interface, error) {
		w := watch.NewFake()
		watches <- w
		return true, w, nil
	})
	src := newSource(t, cs, "shop")
	sub, err := src.Subscribe(cartParams, func() {})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	waitMembers(t, sub, func(m []store.Member, st membership.Status) bool { return st.Synced && len(m) == 2 })

	// The API server goes away: the watch ends and every relist fails.
	failing.Store(true)
	(<-watches).Stop()
	got := waitMembers(t, sub, func(m []store.Member, st membership.Status) bool { return st.Err != nil })
	if len(got) != 2 {
		t.Fatalf("members after the API failed = %+v, want the last known two", got)
	}
}

func TestSourceSharesOneWatchPerService(t *testing.T) {
	cs := fake.NewClientset()
	src := newSource(t, cs, "shop")
	a, err := src.Subscribe(cartParams, func() {})
	if err != nil {
		t.Fatal(err)
	}
	b, err := src.Subscribe(cartParams, func() {})
	if err != nil {
		t.Fatal(err)
	}
	if n := src.Watching(); n != 1 {
		t.Fatalf("watching %d, want 1 shared", n)
	}
	a.Close()
	a.Close() // idempotent
	if n := src.Watching(); n != 1 {
		t.Fatalf("watching %d after one close, want 1", n)
	}
	// An empty Service syncs, and is empty: not the same as unsynced.
	waitMembers(t, b, func(m []store.Member, st membership.Status) bool { return st.Synced && len(m) == 0 })
	b.Close()
	if n := src.Watching(); n != 0 {
		t.Fatalf("watching %d after the last close, want 0", n)
	}

	other := cartParams
	other.Namespace = "kube-system"
	if _, err := src.Subscribe(other, func() {}); !errors.Is(err, ErrNotAllowed) {
		t.Fatalf("subscribe outside the allowlist: %v", err)
	}
}

func TestSourceBoundsMembers(t *testing.T) {
	cs := fake.NewClientset(cartSlice(ep("cart-1", "u1", "10.0.0.1", yes, yes, no), ep("cart-2", "u2", "10.0.0.2", yes, yes, no)))
	a, _ := membership.ParseAllowlist("*")
	src := NewForClient(typed{cs}, a, nil, 1)
	sub, err := src.Subscribe(cartParams, func() {})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, st, err := sub.Members()
		if st.Synced {
			if err == nil {
				t.Fatal("a Service over MaxMembers was accepted")
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("never synced")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
