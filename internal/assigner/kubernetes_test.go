package assigner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/structpb"

	"github.com/reliant-labs/forge/pkg/testkit"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/membership"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// fakeKube is a scripted kubernetes membership source.
type fakeKube struct {
	mu      sync.Mutex
	members []store.Member
	status  membership.Status
	err     error
	subErr  error
	subs    []*fakeSub
	// allowed is the namespaces it may watch; nil allows every one.
	allowed map[string]bool
}

func (k *fakeKube) Allows(ns string) bool { return k.allowed == nil || k.allowed[ns] }

type fakeSub struct {
	k        *fakeKube
	params   membership.KubernetesParams
	onChange func()
	closed   bool
}

func (k *fakeKube) Subscribe(p membership.KubernetesParams, onChange func()) (membership.Subscription, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.subErr != nil {
		return nil, k.subErr
	}
	s := &fakeSub{k: k, params: p, onChange: onChange}
	k.subs = append(k.subs, s)
	return s, nil
}

func (s *fakeSub) Members() ([]store.Member, membership.Status, error) {
	s.k.mu.Lock()
	defer s.k.mu.Unlock()
	if !s.k.status.Synced {
		return nil, s.k.status, s.k.err
	}
	return append([]store.Member(nil), s.k.members...), s.k.status, s.k.err
}

func (s *fakeSub) Close() {
	s.k.mu.Lock()
	s.closed = true
	s.k.mu.Unlock()
}

func (k *fakeKube) set(members ...store.Member) {
	k.mu.Lock()
	k.members = members
	k.status = membership.Status{Synced: true, LastHeard: time.Now()}
	k.mu.Unlock()
}

// terminating marks pods as reported terminating by the source.
func (k *fakeKube) terminating(ids ...string) {
	k.mu.Lock()
	k.status.Terminating = map[string]bool{}
	for _, id := range ids {
		k.status.Terminating[id] = true
	}
	k.mu.Unlock()
}

func pod(id string, state store.TaskState) store.Member {
	return store.Member{TaskID: id, Incarnation: "uid-" + id, Address: id + ":8000", State: state}
}

// kubeWorld wires SyncMembers into the world's task rows, as the store does:
// the rows become exactly the members, freshly heartbeated.
func kubeWorld() (*world, *[]store.Lease) {
	w := newWorld()
	var leases []store.Lease
	w.m.SyncMembersFunc = func(_ context.Context, l store.Lease, members []store.Member) (store.SyncResult, error) {
		leases = append(leases, l)
		tasks := make([]store.Task, 0, len(members))
		for _, m := range members {
			tasks = append(tasks, store.Task{JobID: l.JobID, TaskID: m.TaskID, Incarnation: m.Incarnation, Address: m.Address,
				Zone: m.Zone, Capacity: 1, State: m.State})
		}
		w.setTasks(tasks...)
		return store.SyncResult{Changed: true}, nil
	}
	return w, &leases
}

func kubeSpec(service string) *jobsv1.JobSpec {
	params, err := structpb.NewStruct(map[string]any{"namespace": "shop", "service": service})
	if err != nil {
		panic(err)
	}
	return &jobsv1.JobSpec{MembershipSource: "kubernetes", MembershipSourceParams: params}
}

func newKubeRunner(t *testing.T, w *world, k KubernetesMembership, spec *jobsv1.JobSpec) *runner {
	t.Helper()
	svc, err := New(Deps{Store: w.m, Config: config.DefaultsRangerConfig(), Logger: testkit.DiscardLogger(), Kubernetes: k})
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(svc.(*service), testJob(spec), store.Lease{JobID: "job-1", Holder: "me", Epoch: 1}, time.Now(), func() {})
	r.leadSince = r.leadSince.Add(-time.Hour)
	return r
}

func TestKubernetesMembersBecomeTheAssignment(t *testing.T) {
	w, leases := kubeWorld()
	k := &fakeKube{}
	k.set(pod("cart-1", store.TaskStateActive), pod("cart-2", store.TaskStateActive), pod("cart-3", store.TaskStateActive))
	r := newKubeRunner(t, w, k, kubeSpec("cart"))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	a := w.lastPublished()
	if a == nil || len(a.GetTasks()) != 3 {
		t.Fatalf("published %v, want an assignment over the three pods", a)
	}
	if len(*leases) != 1 || (*leases)[0].Epoch != 1 {
		t.Fatalf("SyncMembers leases = %+v, want one sync under the runner's lease", *leases)
	}
	if len(k.subs) != 1 || k.subs[0].params.Service != "cart" {
		t.Fatalf("subscriptions = %+v", k.subs)
	}
	if r.refreshIn <= 0 {
		t.Fatal("no refresh scheduled: the rows would age out")
	}
}

func TestKubernetesDeletedPodLeavesWithoutWaitingForTTL(t *testing.T) {
	w, _ := kubeWorld()
	k := &fakeKube{}
	k.set(pod("cart-1", store.TaskStateActive), pod("cart-2", store.TaskStateActive), pod("cart-3", store.TaskStateActive))
	r := newKubeRunner(t, w, k, kubeSpec("cart"))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	gen := w.lastPublished().GetGeneration()

	// kubectl delete pod cart-2: its endpoint turns terminating (DRAINING).
	// Its ranges move on the very next step — no task_ttl involved.
	k.set(pod("cart-1", store.TaskStateActive), pod("cart-2", store.TaskStateDraining), pod("cart-3", store.TaskStateActive))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	a, err := keyspace.FromProto(w.lastPublished())
	if err != nil {
		t.Fatal(err)
	}
	if a.Generation <= gen {
		t.Fatal("no new generation after the pod started terminating")
	}
	for _, rg := range a.Ranges {
		for _, rep := range rg.Replicas {
			if rep.Task == "cart-2" {
				t.Fatalf("range %v still on the terminating pod", rg.Start)
			}
		}
	}
	// Then the pod is gone: a removal of a task that holds nothing.
	k.set(pod("cart-1", store.TaskStateActive), pod("cart-3", store.TaskStateActive))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if n := len(w.currentTasks()); n != 2 {
		t.Fatalf("rows = %d, want 2", n)
	}
}

func TestKubernetesFailStatic(t *testing.T) {
	t.Run("never synced", func(t *testing.T) {
		w, leases := kubeWorld()
		k := &fakeKube{status: membership.Status{Err: errors.New("forbidden")}}
		r := newKubeRunner(t, w, k, kubeSpec("cart"))
		if err := r.step(t.Context(), trigMembership); err != nil {
			t.Fatal(err)
		}
		if len(*leases) != 0 || w.lastPublished() != nil {
			t.Fatal("an unsynced source synced rows or published")
		}
		if r.kubeProblem == "" {
			t.Fatal("problem not recorded")
		}
		if r.refreshIn <= 0 {
			t.Fatal("no retry scheduled")
		}
	})
	t.Run("source error", func(t *testing.T) {
		w, leases := kubeWorld()
		k := &fakeKube{}
		k.set(pod("cart-1", store.TaskStateActive))
		k.err = errors.New("too many members")
		r := newKubeRunner(t, w, k, kubeSpec("cart"))
		if err := r.step(t.Context(), trigMembership); err != nil {
			t.Fatal(err)
		}
		if len(*leases) != 0 || w.lastPublished() != nil {
			t.Fatal("a failing source synced rows or published")
		}
	})
	t.Run("no source configured", func(t *testing.T) {
		w, leases := kubeWorld()
		r := newKubeRunner(t, w, nil, kubeSpec("cart"))
		if err := r.step(t.Context(), trigMembership); err != nil {
			t.Fatal(err)
		}
		if len(*leases) != 0 || w.lastPublished() != nil || r.kubeProblem == "" {
			t.Fatal("a replica without a source synced, published or stayed silent")
		}
	})
	t.Run("subscribe refused", func(t *testing.T) {
		w, leases := kubeWorld()
		k := &fakeKube{subErr: errors.New("namespace not allowed")}
		r := newKubeRunner(t, w, k, kubeSpec("cart"))
		if err := r.step(t.Context(), trigMembership); err != nil {
			t.Fatal(err)
		}
		if len(*leases) != 0 || w.lastPublished() != nil {
			t.Fatal("published without a subscription")
		}
	})
	t.Run("sync fenced", func(t *testing.T) {
		w, _ := kubeWorld()
		w.m.SyncMembersFunc = func(context.Context, store.Lease, []store.Member) (store.SyncResult, error) {
			return store.SyncResult{}, store.ErrFenced
		}
		k := &fakeKube{}
		k.set(pod("cart-1", store.TaskStateActive))
		r := newKubeRunner(t, w, k, kubeSpec("cart"))
		if err := r.step(t.Context(), trigMembership); !errors.Is(err, errFenced) {
			t.Fatalf("step = %v, want errFenced", err)
		}
		if w.lastPublished() != nil {
			t.Fatal("published after a fenced sync")
		}
	})
	t.Run("empty service keeps the assignment", func(t *testing.T) {
		w, _ := kubeWorld()
		k := &fakeKube{}
		k.set(pod("cart-1", store.TaskStateActive))
		r := newKubeRunner(t, w, k, kubeSpec("cart"))
		if err := r.step(t.Context(), trigMembership); err != nil {
			t.Fatal(err)
		}
		n := len(w.published)
		k.set()
		if err := r.step(t.Context(), trigMembership); err != nil {
			t.Fatal(err)
		}
		if len(w.published) != n {
			t.Fatal("an empty Service changed the assignment")
		}
	})
}

func TestKubernetesResubscribesWhenTheSpecChanges(t *testing.T) {
	w, _ := kubeWorld()
	k := &fakeKube{}
	k.set(pod("cart-1", store.TaskStateActive))
	r := newKubeRunner(t, w, k, kubeSpec("cart"))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	r.setJob(testJob(kubeSpec("basket")))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if len(k.subs) != 2 || !k.subs[0].closed || k.subs[1].params.Service != "basket" {
		t.Fatalf("subs = %+v, want cart closed and basket open", k.subs)
	}
	// Back to heartbeats: the watch ends.
	r.setJob(testJob(&jobsv1.JobSpec{}))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if !k.subs[1].closed || r.kube != nil {
		t.Fatal("the watch outlived the switch back to heartbeats")
	}
}

func TestKubernetesGuardHoldsAMassDisappearance(t *testing.T) {
	w, _ := kubeWorld()
	k := &fakeKube{}
	all := []store.Member{pod("c1", store.TaskStateActive), pod("c2", store.TaskStateActive), pod("c3", store.TaskStateActive), pod("c4", store.TaskStateActive)}
	k.set(all...)
	r := newKubeRunner(t, w, k, kubeSpec("cart"))
	now := time.Now()
	r.s.now = func() time.Time { return now }
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	// A selector typo: three of four vanish at once, none draining.
	k.set(all[0])
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if n := len(w.currentTasks()); n != 4 {
		t.Fatalf("rows = %d, want all four held", n)
	}
	// Still gone after task_ttl: released.
	now = now.Add(testTTL + time.Second)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if n := len(w.currentTasks()); n != 1 {
		t.Fatalf("rows = %d after task_ttl, want the held three released", n)
	}
}

func TestMemberGuard(t *testing.T) {
	a, d := store.TaskStateActive, store.TaskStateDraining
	t0 := time.Now()
	ids := func(ms []store.Member) []string {
		var out []string
		for _, m := range ms {
			out = append(out, m.TaskID)
		}
		return out
	}
	t.Run("drained removals never trip it", func(t *testing.T) {
		var g memberGuard
		g.apply([]store.Member{pod("a", a), pod("b", a), pod("c", a), pod("d", a)}, nil, t0, testTTL)
		g.apply([]store.Member{pod("a", a), pod("b", d), pod("c", d), pod("d", d)}, nil, t0, testTTL)
		out, res := g.apply([]store.Member{pod("a", a)}, nil, t0, testTTL)
		if len(out) != 1 || res.newly != 0 {
			t.Fatalf("out %v res %+v", ids(out), res)
		}
	})
	t.Run("a minority leaving is not held", func(t *testing.T) {
		var g memberGuard
		g.apply([]store.Member{pod("a", a), pod("b", a), pod("c", a), pod("d", a)}, nil, t0, testTTL)
		out, res := g.apply([]store.Member{pod("a", a), pod("b", a)}, nil, t0, testTTL) // exactly half
		if len(out) != 2 || res.newly != 0 {
			t.Fatalf("out %v res %+v", ids(out), res)
		}
	})
	t.Run("one of one is not held", func(t *testing.T) {
		var g memberGuard
		g.apply([]store.Member{pod("a", a)}, nil, t0, testTTL)
		out, res := g.apply(nil, nil, t0, testTTL)
		if len(out) != 0 || res.newly != 0 {
			t.Fatalf("out %v res %+v", ids(out), res)
		}
	})
	t.Run("held members return, or are released after ttl", func(t *testing.T) {
		var g memberGuard
		g.apply([]store.Member{pod("a", a), pod("b", a), pod("c", a)}, nil, t0, testTTL)
		out, res := g.apply([]store.Member{pod("a", a)}, nil, t0, testTTL)
		if len(out) != 3 || res.newly != 2 || res.total != 2 {
			t.Fatalf("hold: out %v res %+v", ids(out), res)
		}
		// b comes back; c stays gone.
		out, res = g.apply([]store.Member{pod("a", a), pod("b", a)}, nil, t0.Add(time.Second), testTTL)
		if len(out) != 3 || res.total != 1 {
			t.Fatalf("return: out %v res %+v", ids(out), res)
		}
		out, res = g.apply([]store.Member{pod("a", a), pod("b", a)}, nil, t0.Add(testTTL), testTTL)
		if len(out) != 2 || res.released != 1 || res.newly != 0 {
			t.Fatalf("release: out %v res %+v", ids(out), res)
		}
	})
	t.Run("seeded baseline guards the first sync after a takeover", func(t *testing.T) {
		var g memberGuard
		g.seed([]store.Member{pod("a", a), pod("b", a), pod("c", a)}, t0)
		out, res := g.apply(nil, nil, t0, testTTL)
		if len(out) != 3 || res.newly != 3 {
			t.Fatalf("out %v res %+v", ids(out), res)
		}
	})
}

// fleet is n ACTIVE pods p00..p<n-1>.
func fleet(n int) []store.Member {
	out := make([]store.Member, n)
	for i := range out {
		out[i] = pod(fmt.Sprintf("p%02d", i), store.TaskStateActive)
	}
	return out
}

// TestMemberGuardWindow covers H1: the guard judges departures over one
// task_ttl, not sync by sync.
func TestMemberGuardWindow(t *testing.T) {
	t0 := time.Now()
	t.Run("one departure per sync trips it", func(t *testing.T) {
		// A fleet-wide readiness failure: probes on independent timers take
		// the pods out one at a time, 200ms apart.
		var g memberGuard
		all := fleet(10)
		g.apply(all, nil, t0, testTTL)
		for i := 1; i <= 5; i++ {
			out, res := g.apply(all[i:], nil, t0.Add(time.Duration(i)*200*time.Millisecond), testTTL)
			if len(out) != 10-i || res.newly != 0 {
				t.Fatalf("departure %d: %d members, res %+v; a minority leaves at once", i, len(out), res)
			}
		}
		out, res := g.apply(all[6:], nil, t0.Add(1200*time.Millisecond), testTTL)
		if len(out) != 10 || res.newly != 6 {
			t.Fatalf("sixth departure: %d members, res %+v; want all six restored and held", len(out), res)
		}
	})
	t.Run("departures older than task_ttl are forgotten", func(t *testing.T) {
		var g memberGuard
		all := fleet(10)
		g.apply(all, nil, t0, testTTL)
		// Two departures per window at most, never more than half of the
		// fleet as it stood within the window.
		for i := 1; i <= 8; i++ {
			out, res := g.apply(all[i:], nil, t0.Add(time.Duration(i)*(testTTL*6/10)), testTTL)
			if len(out) != 10-i || res.newly != 0 {
				t.Fatalf("departure %d: %d members, res %+v; slow attrition is not a mass failure", i, len(out), res)
			}
		}
	})
	t.Run("a second wave while held is not diluted", func(t *testing.T) {
		var g memberGuard
		all := fleet(10)
		g.apply(all, nil, t0, testTTL)
		out, res := g.apply(all[6:], nil, t0.Add(time.Second), testTTL) // six at once: held
		if len(out) != 10 || res.newly != 6 {
			t.Fatalf("first wave: %d members, res %+v", len(out), res)
		}
		out, res = g.apply(all[7:], nil, t0.Add(2*time.Second), testTTL) // one more
		if len(out) != 10 || res.newly != 1 || res.total != 7 {
			t.Fatalf("second wave: %d members, res %+v; want it held with the first", len(out), res)
		}
	})
}

// TestKubernetesGuardHoldsAGradualFailure is H1 through the runner: a
// fleet-wide readiness failure takes one pod out per sync.
func TestKubernetesGuardHoldsAGradualFailure(t *testing.T) {
	w, _ := kubeWorld()
	k := &fakeKube{}
	all := fleet(6)
	k.set(all...)
	r := newKubeRunner(t, w, k, kubeSpec("cart"))
	now := time.Now()
	r.s.now = func() time.Time { return now }
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 4; i++ {
		now = now.Add(200 * time.Millisecond)
		k.set(all[i:]...)
		if err := r.step(t.Context(), trigMembership); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(w.currentTasks()); n != 6 {
		t.Fatalf("rows = %d after four of six pods left one by one, want all six held", n)
	}
}

// TestKubernetesDrainedScaleDownIsNotHeld covers M1: an HPA scaling in at
// night takes six of ten pods away; apps exit on SIGTERM, so between two
// syncs each goes from ACTIVE to terminating-and-not-serving to gone and no
// sync ever sees it DRAINING. The source reported them terminating: they
// drained, and must leave at once rather than be held.
func TestKubernetesDrainedScaleDownIsNotHeld(t *testing.T) {
	w, _ := kubeWorld()
	k := &fakeKube{}
	all := fleet(10)
	k.set(all...)
	r := newKubeRunner(t, w, k, kubeSpec("cart"))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	k.set(all[6:]...)
	k.terminating("p00", "p01", "p02", "p03", "p04", "p05")
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if n := len(w.currentTasks()); n != 4 {
		t.Fatalf("rows = %d after a drained scale-down to 4, want 4 (nothing held)", n)
	}
}

// TestKubernetesTakeoverReseedsTheGuard covers L2: a runner that takes its
// job back under a new epoch must judge departures against what the other
// leader left, not against what it saw before.
func TestKubernetesTakeoverReseedsTheGuard(t *testing.T) {
	w, _ := kubeWorld()
	sync := w.m.SyncMembersFunc
	synced := make(chan int, 16)
	w.m.SyncMembersFunc = func(ctx context.Context, l store.Lease, ms []store.Member) (store.SyncResult, error) {
		res, err := sync(ctx, l, ms)
		synced <- len(ms)
		return res, err
	}
	// We led the job while it had one pod.
	ours := &fakeKube{}
	ours.set(pod("a", store.TaskStateActive))
	r := newKubeRunner(t, w, ours, kubeSpec("cart"))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	<-synced
	// Another replica led meanwhile; four pods joined.
	theirs := &fakeKube{}
	theirs.set(pod("a", store.TaskStateActive), pod("e", store.TaskStateActive), pod("f", store.TaskStateActive),
		pod("g", store.TaskStateActive), pod("h", store.TaskStateActive))
	r2 := newKubeRunner(t, w, theirs, kubeSpec("cart"))
	if err := r2.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	<-synced
	// We take the job back under a new epoch while a selector typo hides
	// all but one pod: four of five departing must be held.
	ours.set(pod("a", store.TaskStateActive))
	r.takeover <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); r.loop(ctx) }()
	defer func() { cancel(); <-done }()
	select {
	case n := <-synced:
		if n != 5 {
			t.Fatalf("first sync after the takeover wrote %d members, want all five (four held)", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no sync after the takeover")
	}
}

// TestKubernetesStaleWatchStopsBalancing covers M4: after the first sync, a
// watch that has been failing and silent for longer than task_ttl still
// returns its cache; the rows are kept (fail static) but nothing is balanced
// on members that may be long gone.
func TestKubernetesStaleWatchStopsBalancing(t *testing.T) {
	w, leases := kubeWorld()
	k := &fakeKube{}
	k.set(pod("a", store.TaskStateActive), pod("b", store.TaskStateActive))
	r := newKubeRunner(t, w, k, kubeSpec("cart"))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	published, synced := len(w.published), len(*leases)

	k.set(pod("a", store.TaskStateActive), pod("b", store.TaskStateActive), pod("c", store.TaskStateActive))
	k.mu.Lock()
	k.status.Err = errors.New("watch: connection refused")
	k.status.LastHeard = time.Now().Add(-2 * testTTL)
	k.mu.Unlock()
	for _, trig := range []trigger{trigMembership, trigRebalance, trigRequested} {
		if err := r.step(t.Context(), trig); err != nil {
			t.Fatal(err)
		}
	}
	if len(w.published) != published {
		t.Fatalf("published %d generations on a watch silent for 2x task_ttl", len(w.published)-published)
	}
	if len(*leases) == synced {
		t.Fatal("rows were not kept fresh from the cache (fail static)")
	}
	if r.kubeProblem == "" {
		t.Fatal("the stale watch was not reported")
	}

	// A recent failure is fine: the cache is still current enough.
	k.mu.Lock()
	k.status.LastHeard = time.Now()
	k.mu.Unlock()
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if len(w.published) == published {
		t.Fatal("no publish once the watch was heard from again")
	}
}

// TestKubernetesSkipsIdenticalWrites covers L3: every timer runs a step, and
// each would rewrite all N rows; a sync identical to the last write within
// one heartbeat interval is skipped, without letting the rows age out.
func TestKubernetesSkipsIdenticalWrites(t *testing.T) {
	w, leases := kubeWorld()
	k := &fakeKube{}
	k.set(pod("a", store.TaskStateActive), pod("b", store.TaskStateActive))
	r := newKubeRunner(t, w, k, kubeSpec("cart"))
	now := time.Now()
	r.s.now = func() time.Time { return now }
	hb := 5 * time.Second // the default heartbeat interval tasks are told
	for _, trig := range []trigger{trigMembership, trigPoll, trigRebalance} {
		if err := r.step(t.Context(), trig); err != nil {
			t.Fatal(err)
		}
		now = now.Add(hb / 10)
	}
	if n := len(*leases); n != 1 {
		t.Fatalf("%d writes of unchanged members within one heartbeat interval, want 1", n)
	}
	// A change is written at once.
	k.set(pod("a", store.TaskStateActive), pod("b", store.TaskStateDraining))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if n := len(*leases); n != 2 {
		t.Fatalf("writes = %d after a change, want 2", n)
	}
	// Unchanged, but a heartbeat interval later: refreshed, so the rows
	// stay live.
	now = now.Add(hb)
	if err := r.step(t.Context(), trigPoll); err != nil {
		t.Fatal(err)
	}
	if n := len(*leases); n != 3 {
		t.Fatalf("writes = %d a heartbeat interval later, want 3 (the liveness refresh)", n)
	}
	// After a takeover nothing remembered is trusted: the next sync writes.
	r.forgetForTakeover()
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if n := len(*leases); n != 4 {
		t.Fatalf("writes = %d after a takeover, want 4", n)
	}
}

// TestSweepSkipsKubernetesJobsItCannotWatch covers M3: a replica with no
// Kubernetes source, or whose allowlist excludes the job's namespace, must
// neither take a kubernetes job's lease nor keep it, or it freezes the job
// while a capable replica stands by.
func TestSweepSkipsKubernetesJobsItCannotWatch(t *testing.T) {
	kubeJob := testJob(kubeSpec("cart"))
	// countSweeps counts the sweeps (each lists the jobs once), so a test can
	// wait for several to have run before asserting nothing was acquired.
	countSweeps := func(lw *leaderWorld) *atomic.Int32 {
		var n atomic.Int32
		list := lw.m.ListJobsFunc
		lw.m.ListJobsFunc = func(ctx context.Context) ([]store.Job, error) {
			n.Add(1)
			return list(ctx)
		}
		return &n
	}
	t.Run("no source configured", func(t *testing.T) {
		lw := newLeaderWorld()
		lw.setJobs(kubeJob)
		sweeps := countSweeps(lw)
		s, stop := runAssigner(t, lw, nil)
		eventually(t, "ten sweeps", func() bool { return sweeps.Load() >= 10 })
		stop()
		if n := lw.acquires.Load(); n != 0 || len(s.LedJobs()) != 0 {
			t.Fatalf("acquired %d times; led %v", n, s.LedJobs())
		}
	})
	t.Run("namespace not allowed", func(t *testing.T) {
		lw := newLeaderWorld()
		lw.setJobs(kubeJob)
		sweeps := countSweeps(lw)
		_, stop := runAssignerWith(t, lw, nil, func(s *service) {
			s.deps.Kubernetes = &fakeKube{allowed: map[string]bool{"other": true}}
		})
		eventually(t, "ten sweeps", func() bool { return sweeps.Load() >= 10 })
		stop()
		if n := lw.acquires.Load(); n != 0 {
			t.Fatalf("acquired %d times for a namespace this replica may not watch", n)
		}
	})
	t.Run("allowed", func(t *testing.T) {
		lw := newLeaderWorld()
		lw.setJobs(kubeJob)
		k := &fakeKube{allowed: map[string]bool{"shop": true}}
		k.set(pod("a", store.TaskStateActive))
		lw.m.SyncMembersFunc = func(context.Context, store.Lease, []store.Member) (store.SyncResult, error) {
			return store.SyncResult{}, nil
		}
		s, _ := runAssignerWith(t, lw, nil, func(s *service) { s.deps.Kubernetes = k })
		eventually(t, "the job led", func() bool { return len(s.LedJobs()) == 1 })
	})
	t.Run("led, then the spec turns kubernetes", func(t *testing.T) {
		lw := newLeaderWorld()
		s, _ := runAssigner(t, lw, nil) // a heartbeat job: led
		eventually(t, "the job led", func() bool { return len(s.LedJobs()) == 1 })
		lw.setJobs(kubeJob)
		testkit.Receive(t, "lease release", lw.released, testkit.Within(5*time.Second))
		eventually(t, "the job let go", func() bool { return len(s.LedJobs()) == 0 })
	})
}
