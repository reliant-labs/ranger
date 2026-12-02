package assigner

import (
	"context"
	"errors"
	"sync"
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
}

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
	r := newRunner(svc.(*service), testJob(spec), store.Lease{JobID: "job-1", Holder: "me", Epoch: 1}, func() {})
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
		g.apply([]store.Member{pod("a", a), pod("b", a), pod("c", a), pod("d", a)}, t0, testTTL)
		g.apply([]store.Member{pod("a", a), pod("b", d), pod("c", d), pod("d", d)}, t0, testTTL)
		out, res := g.apply([]store.Member{pod("a", a)}, t0, testTTL)
		if len(out) != 1 || res.newly != 0 {
			t.Fatalf("out %v res %+v", ids(out), res)
		}
	})
	t.Run("a minority leaving is not held", func(t *testing.T) {
		var g memberGuard
		g.apply([]store.Member{pod("a", a), pod("b", a), pod("c", a), pod("d", a)}, t0, testTTL)
		out, res := g.apply([]store.Member{pod("a", a), pod("b", a)}, t0, testTTL) // exactly half
		if len(out) != 2 || res.newly != 0 {
			t.Fatalf("out %v res %+v", ids(out), res)
		}
	})
	t.Run("one of one is not held", func(t *testing.T) {
		var g memberGuard
		g.apply([]store.Member{pod("a", a)}, t0, testTTL)
		out, res := g.apply(nil, t0, testTTL)
		if len(out) != 0 || res.newly != 0 {
			t.Fatalf("out %v res %+v", ids(out), res)
		}
	})
	t.Run("held members return, or are released after ttl", func(t *testing.T) {
		var g memberGuard
		g.apply([]store.Member{pod("a", a), pod("b", a), pod("c", a)}, t0, testTTL)
		out, res := g.apply([]store.Member{pod("a", a)}, t0, testTTL)
		if len(out) != 3 || res.newly != 2 || res.total != 2 {
			t.Fatalf("hold: out %v res %+v", ids(out), res)
		}
		// b comes back; c stays gone.
		out, res = g.apply([]store.Member{pod("a", a), pod("b", a)}, t0.Add(time.Second), testTTL)
		if len(out) != 3 || res.total != 1 {
			t.Fatalf("return: out %v res %+v", ids(out), res)
		}
		out, res = g.apply([]store.Member{pod("a", a), pod("b", a)}, t0.Add(testTTL), testTTL)
		if len(out) != 2 || res.released != 1 || res.newly != 0 {
			t.Fatalf("release: out %v res %+v", ids(out), res)
		}
	})
	t.Run("seeded baseline guards the first sync after a takeover", func(t *testing.T) {
		var g memberGuard
		g.seed([]store.Member{pod("a", a), pod("b", a), pod("c", a)})
		out, res := g.apply(nil, t0, testTTL)
		if len(out) != 3 || res.newly != 3 {
			t.Fatalf("out %v res %+v", ids(out), res)
		}
	})
}
