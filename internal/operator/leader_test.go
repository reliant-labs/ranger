package operator

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"
	clocktesting "k8s.io/utils/clock/testing"
)

const (
	testLeaseNS   = "ranger-system"
	testLeaseName = "ranger-operator"
)

func newFakeDynamic(objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		leaseGVR:          "LeaseList",
		eventsGVR:         "EventList",
		secretInformerGVR: "SecretList",
		{Group: "ranger.reliantlabs.io", Version: "v1alpha1", Resource: "rangerjobs"}: "RangerJobList",
	}, objs...)
}

func leaseObject(holder string, renew time.Time, durationSeconds int64) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "coordination.k8s.io/v1",
		"kind":       "Lease",
		"metadata":   map[string]any{"name": testLeaseName, "namespace": testLeaseNS},
		"spec": map[string]any{
			"holderIdentity":       holder,
			"leaseDurationSeconds": durationSeconds,
			"renewTime":            formatMicro(renew),
			"leaseTransitions":     int64(3),
		},
	}}
}

func holderOf(t *testing.T, c *dynamicfake.FakeDynamicClient) string {
	t.Helper()
	u, err := c.Resource(leaseGVR).Namespace(testLeaseNS).Get(t.Context(), testLeaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get lease: %v", err)
	}
	h, _, _ := unstructured.NestedString(u.Object, "spec", "holderIdentity")
	return h
}

func newTestElector(t *testing.T, c *dynamicfake.FakeDynamicClient, id string, clk *clocktesting.FakeClock) *Elector {
	t.Helper()
	e, err := NewElector(ElectorConfig{Client: c, Namespace: testLeaseNS, Name: testLeaseName, Identity: id, Clock: clk})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestElectorAcquiresAbsentLease(t *testing.T) {
	c := newFakeDynamic()
	clk := clocktesting.NewFakeClock(time.Unix(1000, 0))
	e := newTestElector(t, c, "a", clk)
	if err := e.tryAcquireOrRenew(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := holderOf(t, c); got != "a" {
		t.Fatalf("holder = %q, want a", got)
	}
}

func TestElectorFollowerWaitsWhileFreshThenTakesOverAfterExpiry(t *testing.T) {
	start := time.Unix(1000, 0)
	// The remote renewTime is wildly in the past: expiry must be judged on
	// what we observed locally, not on the holder's clock.
	c := newFakeDynamic(leaseObject("leader", start.Add(-24*time.Hour), 15))
	clk := clocktesting.NewFakeClock(start)
	e := newTestElector(t, c, "b", clk)

	var held errHeldByOther
	if err := e.tryAcquireOrRenew(t.Context()); !errors.As(err, &held) || held.holder != "leader" {
		t.Fatalf("first attempt = %v, want held by leader (an old renewTime must not count as expiry)", err)
	}
	clk.Step(14 * time.Second)
	if err := e.tryAcquireOrRenew(t.Context()); !errors.As(err, &held) {
		t.Fatalf("at 14s = %v, want still held", err)
	}
	clk.Step(2 * time.Second) // 16s since first observed > 15s
	if err := e.tryAcquireOrRenew(t.Context()); err != nil {
		t.Fatalf("after expiry: %v", err)
	}
	if got := holderOf(t, c); got != "b" {
		t.Fatalf("holder = %q, want b", got)
	}
	u, _ := c.Resource(leaseGVR).Namespace(testLeaseNS).Get(t.Context(), testLeaseName, metav1.GetOptions{})
	if n := nestedInt(u, "spec", "leaseTransitions"); n != 4 {
		t.Fatalf("leaseTransitions = %d, want 4", n)
	}
}

func TestElectorLeaderRenewalResetsFollowerClock(t *testing.T) {
	start := time.Unix(1000, 0)
	c := newFakeDynamic(leaseObject("leader", start, 15))
	clk := clocktesting.NewFakeClock(start)
	e := newTestElector(t, c, "b", clk)
	var held errHeldByOther
	if err := e.tryAcquireOrRenew(t.Context()); !errors.As(err, &held) {
		t.Fatalf("got %v", err)
	}
	clk.Step(10 * time.Second)
	// The leader renews: renewTime changes.
	renewed := leaseObject("leader", start.Add(10*time.Second), 15)
	cur, _ := c.Resource(leaseGVR).Namespace(testLeaseNS).Get(t.Context(), testLeaseName, metav1.GetOptions{})
	renewed.SetResourceVersion(cur.GetResourceVersion())
	if _, err := c.Resource(leaseGVR).Namespace(testLeaseNS).Update(t.Context(), renewed, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := e.tryAcquireOrRenew(t.Context()); !errors.As(err, &held) {
		t.Fatalf("got %v", err)
	}
	clk.Step(10 * time.Second) // 20s since the first sight, 10s since the renewal
	if err := e.tryAcquireOrRenew(t.Context()); !errors.As(err, &held) {
		t.Fatalf("lease renewed 10s ago must still be held, got %v", err)
	}
}

func TestElectorReleasedLeaseIsTakenAtOnce(t *testing.T) {
	start := time.Unix(1000, 0)
	c := newFakeDynamic(leaseObject("", start, 15))
	e := newTestElector(t, c, "b", clocktesting.NewFakeClock(start))
	if err := e.tryAcquireOrRenew(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := holderOf(t, c); got != "b" {
		t.Fatalf("holder = %q", got)
	}
}

func TestElectorConflictLosesTheRace(t *testing.T) {
	start := time.Unix(1000, 0)
	c := newFakeDynamic(leaseObject("", start, 15))
	c.PrependReactor("update", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewConflict(leaseGVR.GroupResource(), testLeaseName, errors.New("changed"))
	})
	e := newTestElector(t, c, "b", clocktesting.NewFakeClock(start))
	err := e.tryAcquireOrRenew(t.Context())
	if !apierrors.IsConflict(err) {
		t.Fatalf("got %v, want a conflict", err)
	}
	if got := holderOf(t, c); got != "" {
		t.Fatalf("holder = %q: a conflicted update must not take the lease", got)
	}
}

func TestNewElectorValidates(t *testing.T) {
	c := newFakeDynamic()
	tests := []struct {
		name string
		cfg  ElectorConfig
	}{
		{"no client", ElectorConfig{Namespace: "n", Name: "l", Identity: "i"}},
		{"no namespace", ElectorConfig{Client: c, Name: "l", Identity: "i"}},
		{"no name", ElectorConfig{Client: c, Namespace: "n", Identity: "i"}},
		{"no identity", ElectorConfig{Client: c, Namespace: "n", Name: "l"}},
		{"renew >= lease", ElectorConfig{Client: c, Namespace: "n", Name: "l", Identity: "i", LeaseDuration: 5 * time.Second, RenewDeadline: 5 * time.Second, RetryPeriod: time.Second}},
		{"retry >= renew", ElectorConfig{Client: c, Namespace: "n", Name: "l", Identity: "i", LeaseDuration: 15 * time.Second, RenewDeadline: 2 * time.Second, RetryPeriod: 2 * time.Second}},
	}
	for _, tt := range tests {
		if _, err := NewElector(tt.cfg); err == nil {
			t.Errorf("%s: want an error", tt.name)
		}
	}
	if _, err := NewElector(ElectorConfig{Client: c, Namespace: "n", Name: "l", Identity: "i"}); err != nil {
		t.Errorf("defaults: %v", err)
	}
}

// realTime runs the elector loops on short real timings: the fake clock cannot
// drive goroutines blocked in timers without racy stepping.
func fastElector(t *testing.T, c *dynamicfake.FakeDynamicClient, id string) *Elector {
	t.Helper()
	e, err := NewElector(ElectorConfig{
		Client: c, Namespace: testLeaseNS, Name: testLeaseName, Identity: id,
		LeaseDuration: 3 * time.Second, RenewDeadline: 600 * time.Millisecond, RetryPeriod: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestElectorRunLeadsAndReleasesOnStop(t *testing.T) {
	c := newFakeDynamic()
	e := fastElector(t, c, "a")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	leading := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- e.Run(ctx, func(ctx context.Context) error {
			close(leading)
			<-ctx.Done()
			return nil
		})
	}()
	select {
	case <-leading:
	case <-time.After(5 * time.Second):
		t.Fatal("never led")
	}
	if got := holderOf(t, c); got != "a" {
		t.Fatalf("holder while leading = %q", got)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want nil on graceful stop", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
	if got := holderOf(t, c); got != "" {
		t.Fatalf("holder after stop = %q, want released", got)
	}
}

func TestElectorRunLosesLeaseWhenRenewalFails(t *testing.T) {
	c := newFakeDynamic()
	e := fastElector(t, c, "a")
	var mu sync.Mutex
	fail := false
	c.PrependReactor("update", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		if fail {
			return true, nil, errors.New("api server unreachable")
		}
		return false, nil, nil
	})
	leading := make(chan struct{})
	stopped := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- e.Run(t.Context(), func(ctx context.Context) error {
			close(leading)
			<-ctx.Done()
			close(stopped)
			return nil
		})
	}()
	select {
	case <-leading:
	case <-time.After(5 * time.Second):
		t.Fatal("never led")
	}
	mu.Lock()
	fail = true
	mu.Unlock()
	select {
	case err := <-done:
		if !errors.Is(err, ErrLeadershipLost) {
			t.Fatalf("Run = %v, want ErrLeadershipLost", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after the renewals failed")
	}
	select {
	case <-stopped:
	default:
		t.Fatal("lead's context was not cancelled before Run returned")
	}
}

func TestElectorRunLosesLeaseWhenAnotherHoldsIt(t *testing.T) {
	c := newFakeDynamic()
	e := fastElector(t, c, "a")
	leading := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- e.Run(t.Context(), func(ctx context.Context) error {
			close(leading)
			<-ctx.Done()
			return nil
		})
	}()
	<-leading
	// Another replica steals the Lease (as if ours had expired during a pause).
	cur, err := c.Resource(leaseGVR).Namespace(testLeaseNS).Get(t.Context(), testLeaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = unstructured.SetNestedField(cur.Object, "thief", "spec", "holderIdentity")
	if _, err := c.Resource(leaseGVR).Namespace(testLeaseNS).Update(t.Context(), cur, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrLeadershipLost) {
			t.Fatalf("Run = %v, want ErrLeadershipLost", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
	if got := holderOf(t, c); got != "thief" {
		t.Fatalf("holder = %q: a deposed leader must not release the new leader's lease", got)
	}
}

func TestElectorRunStopsWhileWaitingAsFollower(t *testing.T) {
	c := newFakeDynamic(leaseObject("other", time.Now(), 3600))
	e := fastElector(t, c, "b")
	ctx, cancel := context.WithCancel(t.Context())
	called := false
	done := make(chan error, 1)
	go func() {
		done <- e.Run(ctx, func(context.Context) error { called = true; return nil })
	}()
	time.Sleep(300 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
	if called {
		t.Fatal("a follower must not lead")
	}
	if got := holderOf(t, c); got != "other" {
		t.Fatalf("holder = %q: a follower must leave the lease alone", got)
	}
}

func TestElectorRunPropagatesLeadError(t *testing.T) {
	c := newFakeDynamic()
	e := fastElector(t, c, "a")
	want := errors.New("boom")
	err := e.Run(t.Context(), func(context.Context) error { return want })
	if !errors.Is(err, want) {
		t.Fatalf("Run = %v, want %v", err, want)
	}
	if got := holderOf(t, c); got != "" {
		t.Fatalf("holder = %q, want released", got)
	}
}
