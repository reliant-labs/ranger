package distributor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/svcerr"
	"github.com/reliant-labs/forge/pkg/testkit"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
)

const wait = 5 * time.Second

// fakeStore is an in-memory assignment history behind the generated
// MockStore. publish changes a job's latest generation (creating the job)
// without notifying; remove deletes the job; notify delivers what
// ListenAssignments would.
type fakeStore struct {
	*MockStore
	mu     sync.Mutex
	latest map[string]uint64 // job -> latest generation; absent = no such job
	listen chan func(string, uint64)

	loads   atomic.Int64 // LatestAssignment calls
	batches atomic.Int64 // LatestGenerations calls
}

func newFakeStore() *fakeStore {
	f := &fakeStore{MockStore: &MockStore{}, latest: map[string]uint64{}, listen: make(chan func(string, uint64), 1)}
	f.LatestAssignmentFunc = func(_ context.Context, job string) (*sharedv1.Assignment, store.AssignmentMeta, error) {
		f.loads.Add(1)
		f.mu.Lock()
		defer f.mu.Unlock()
		g := f.latest[job]
		if g == 0 {
			return nil, store.AssignmentMeta{}, store.ErrNotFound
		}
		return &sharedv1.Assignment{JobId: job, Generation: g}, store.AssignmentMeta{JobID: job, Generation: g}, nil
	}
	f.LatestGenerationsFunc = func(_ context.Context, ids []string) (map[string]uint64, error) {
		f.batches.Add(1)
		f.mu.Lock()
		defer f.mu.Unlock()
		out := map[string]uint64{}
		for _, id := range ids {
			if g, ok := f.latest[id]; ok {
				out[id] = g
			}
		}
		return out, nil
	}
	f.ListenAssignmentsFunc = func(ctx context.Context, fn func(string, uint64)) error {
		f.listen <- fn
		<-ctx.Done()
		return ctx.Err()
	}
	return f
}

func (f *fakeStore) publish(job string, gen uint64) {
	f.mu.Lock()
	f.latest[job] = gen
	f.mu.Unlock()
}

func (f *fakeStore) remove(job string) {
	f.mu.Lock()
	delete(f.latest, job)
	f.mu.Unlock()
}

// start runs a distributor over f until the test ends and returns it with
// the listener callback Run registered.
func start(t *testing.T, f *fakeStore, cfg *config.RangerConfig) (*service, func(string, uint64)) {
	t.Helper()
	svc, err := New(Deps{Store: f, Config: cfg, Logger: testkit.DiscardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	s := svc.(*service)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := testkit.Receive(t, "Run exit", done, testkit.Within(wait)); err != nil {
			t.Errorf("Run = %v", err)
		}
	})
	fn := testkit.Receive(t, "listener registration", f.listen, testkit.Within(wait))
	return s, fn
}

// waitGen waits until sub holds exactly generation gen.
func waitGen(t *testing.T, sub *Subscription, gen uint64) {
	t.Helper()
	testkit.Eventually(t, fmt.Sprintf("subscription to hold generation %d", gen),
		func() bool { return sub.Latest().GetGeneration() == gen }, testkit.Within(wait))
}

func subscribe(t *testing.T, s *service, job string) *Subscription {
	t.Helper()
	sub, err := s.Subscribe(t.Context(), job, "key:test")
	if err != nil {
		t.Fatalf("Subscribe(%s): %v", job, err)
	}
	t.Cleanup(sub.Close)
	return sub
}

func TestSubscribeLoadsLatest(t *testing.T) {
	f := newFakeStore()
	f.publish("j1", 7)
	s, _ := start(t, f, nil)

	sub := subscribe(t, s, "j1")
	if g := sub.Latest().GetGeneration(); g != 7 {
		t.Errorf("initial generation = %d, want 7", g)
	}
	// A job with nothing published subscribes fine and holds nil.
	empty := subscribe(t, s, "j2")
	if empty.Latest() != nil {
		t.Errorf("Subscribe(j2) holds %v, want nil assignment", empty.Latest())
	}
	if _, err := s.Subscribe(t.Context(), "", "key:test"); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("Subscribe(\"\") = %v, want ErrInvalid", err)
	}
}

func TestNotifyFansOutWithoutBlocking(t *testing.T) {
	f := newFakeStore()
	f.publish("j1", 1)
	s, notify := start(t, f, nil)

	fast := subscribe(t, s, "j1")
	// slow never reads its channel.
	slow := subscribe(t, s, "j1")
	if s.Watchers() != 2 {
		t.Errorf("Watchers = %d, want 2", s.Watchers())
	}

	const last = 200
	for g := uint64(2); g <= last; g++ {
		f.publish("j1", g)
		notify("j1", g)
	}
	waitGen(t, fast, last)
	waitGen(t, slow, last) // latest-value slot: it skipped straight to the newest
	// A stale or duplicate notification reloads and finds nothing new.
	notify("j1", 3)
	notify("j1", last)
	testkit.Eventually(t, "the stale notifications to be handled", func() bool { return f.loads.Load() > 1 }, testkit.Within(wait))
	if g := fast.Latest().GetGeneration(); g != last {
		t.Errorf("generation went to %d, want %d", g, last)
	}
}

func TestResyncReloads(t *testing.T) {
	f := newFakeStore()
	f.publish("j1", 1)
	s, notify := start(t, f, nil)
	sub := subscribe(t, s, "j1")

	f.publish("j1", 5) // a publish whose NOTIFY was lost...
	notify("", 0)      // ...and the listener reconnecting
	waitGen(t, sub, 5)
}

func TestPollBackstop(t *testing.T) {
	f := newFakeStore()
	f.publish("j1", 1)
	cfg := &config.RangerConfig{DistributorPollInterval: durationpb.New(10 * time.Millisecond)}
	s, _ := start(t, f, cfg)
	sub := subscribe(t, s, "j1")

	f.publish("j1", 2) // never notified
	waitGen(t, sub, 2)
}

// The distributor is the authority: a history that went backwards (a
// database restore) is installed and offered, by the poll and by NOTIFY.
func TestRegressedHistoryIsInstalled(t *testing.T) {
	tests := []struct {
		name   string
		reload func(notify func(string, uint64))
	}{
		{"resync", func(notify func(string, uint64)) { notify("", 0) }},
		{"notify of the lower generation", func(notify func(string, uint64)) { notify("j1", 3) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeStore()
			f.publish("j1", 9)
			s, notify := start(t, f, nil)
			sub := subscribe(t, s, "j1")
			waitGen(t, sub, 9)

			f.publish("j1", 3) // restored from an older backup
			tc.reload(notify)
			waitGen(t, sub, 3)

			// And it keeps working forwards from the lower history.
			f.publish("j1", 4)
			notify("j1", 4)
			waitGen(t, sub, 4)
		})
	}
}

func TestPollInstallsRegression(t *testing.T) {
	f := newFakeStore()
	f.publish("j1", 9)
	cfg := &config.RangerConfig{DistributorPollInterval: durationpb.New(10 * time.Millisecond)}
	s, _ := start(t, f, cfg)
	sub := subscribe(t, s, "j1")

	f.publish("j1", 2) // never notified
	waitGen(t, sub, 2)
}

func TestSameAssignmentIsJobAndGeneration(t *testing.T) {
	a := func(job string, gen uint64) *sharedv1.Assignment {
		return &sharedv1.Assignment{JobId: job, Generation: gen}
	}
	tests := []struct {
		name string
		x, y *sharedv1.Assignment
		want bool
	}{
		{"both nil", nil, nil, true},
		{"nil and set", nil, a("j", 1), false},
		{"equal", a("j", 1), a("j", 1), true},
		{"higher", a("j", 1), a("j", 2), false},
		{"lower", a("j", 2), a("j", 1), false},
		{"another job, same generation", a("j", 1), a("k", 1), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := sameAssignment(tc.x, tc.y); got != tc.want {
				t.Errorf("sameAssignment = %v, want %v", got, tc.want)
			}
			// A subscription follows the same rule, in both directions.
			if tc.x == nil {
				return
			}
			sub := &Subscription{wake: make(chan struct{}, 1), done: make(chan struct{})}
			sub.offer(&Version{wire: tc.x})
			<-sub.C()
			sub.offer(&Version{wire: tc.y})
			if signalled := len(sub.wake) > 0; signalled == tc.want {
				t.Errorf("offer signalled = %v, want %v", signalled, !tc.want)
			}
		})
	}
}

func TestDeletedJobEndsSubscriptions(t *testing.T) {
	f := newFakeStore()
	f.publish("j1", 4)
	f.publish("j2", 1)
	s, notify := start(t, f, nil)
	doomed := subscribe(t, s, "j1")
	other := subscribe(t, s, "j2")

	f.remove("j1")
	notify("", 0)
	select {
	case <-doomed.Done():
	case <-time.After(wait):
		t.Fatal("the deleted job's subscription never ended")
	}
	err := doomed.Err()
	if !errors.Is(err, ErrJobDeleted) || !svcerr.IsNotFound(err) {
		t.Errorf("Err = %v, want ErrJobDeleted classified NotFound", err)
	}
	if other.Err() != nil {
		t.Errorf("an unrelated subscription ended: %v", other.Err())
	}
	s.mu.Lock()
	_, cached := s.jobs["j1"]
	s.mu.Unlock()
	if cached {
		t.Error("deleted job still cached")
	}
	doomed.Close()
	if s.Watchers() != 1 {
		t.Errorf("Watchers = %d, want 1", s.Watchers())
	}

	// The same name recreated is a new job: a fresh subscribe works.
	f.publish("j1", 1)
	again := subscribe(t, s, "j1")
	if again.Err() != nil || again.Latest().GetGeneration() != 1 {
		t.Errorf("re-subscribed = %v, %v", again.Latest(), again.Err())
	}
}

func TestRefreshAllIsOneBatchedQuery(t *testing.T) {
	const jobs = 20
	f := newFakeStore()
	subs := make([]*Subscription, jobs)
	for i := range jobs {
		f.publish(fmt.Sprintf("j%d", i), 1)
	}
	s, notify := start(t, f, nil)
	for i := range jobs {
		subs[i] = subscribe(t, s, fmt.Sprintf("j%d", i))
	}
	loads := f.loads.Load()

	f.publish("j7", 2) // one job moved; NOTIFY lost
	notify("", 0)
	waitGen(t, subs[7], 2)
	if got := f.batches.Load(); got != 1 {
		t.Errorf("LatestGenerations calls = %d, want 1 for all %d jobs", got, jobs)
	}
	if got := f.loads.Load() - loads; got != 1 {
		t.Errorf("LatestAssignment calls = %d, want 1 (only the changed job)", got)
	}
}

// A store read of one job that hangs delays neither the install of another
// job's publish nor another job's first load.
func TestHungLoadDoesNotDelayOtherJobs(t *testing.T) {
	f := newFakeStore()
	f.publish("a", 1)
	f.publish("b", 1)
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	inner := f.LatestAssignmentFunc
	var hangA atomic.Bool
	f.LatestAssignmentFunc = func(ctx context.Context, job string) (*sharedv1.Assignment, store.AssignmentMeta, error) {
		if job == "a" && hangA.Load() {
			started <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return inner(ctx, job)
	}
	s, notify := start(t, f, nil)
	subB := subscribe(t, s, "b")
	subA := subscribe(t, s, "a") // loads fine; then loads hang
	waitGen(t, subA, 1)

	hangA.Store(true)
	f.publish("a", 2)
	notify("a", 2)
	testkit.Receive(t, "job a's load to start", started, testkit.Within(wait))

	f.publish("b", 2)
	notify("b", 2)
	waitGen(t, subB, 2) // installed while a's read is still hung

	f.publish("c", 1)
	subscribe(t, s, "c") // a first load of another job is not delayed either

	once.Do(func() { close(release) })
	waitGen(t, subA, 2)
}

// A publish heard while a load is already reading the store (which may have
// read before the publish) is not lost: the load reads again.
func TestPublishDuringLoadIsNotLost(t *testing.T) {
	f := newFakeStore()
	f.publish("j1", 1)
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	inner := f.LatestAssignmentFunc
	var first atomic.Bool
	f.LatestAssignmentFunc = func(ctx context.Context, job string) (*sharedv1.Assignment, store.AssignmentMeta, error) {
		a, m, err := inner(ctx, job) // reads generation 1...
		if first.CompareAndSwap(false, true) {
			started <- struct{}{}
			<-release // ...and is slow to return it
		}
		return a, m, err
	}
	s, notify := start(t, f, nil)

	got := make(chan *Subscription, 1)
	go func() {
		sub, err := s.Subscribe(t.Context(), "j1", "key:test")
		if err != nil {
			t.Error(err)
		}
		got <- sub
	}()
	testkit.Receive(t, "the first load to start", started, testkit.Within(wait))
	f.publish("j1", 2)
	notify("j1", 2)
	// Let the refresh find the load in flight before releasing it.
	testkit.Eventually(t, "the refresh to mark the load stale", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.jobs["j1"].stale
	}, testkit.Within(wait))
	close(release)
	sub := testkit.Receive(t, "Subscribe", got, testkit.Within(wait))
	t.Cleanup(sub.Close)
	waitGen(t, sub, 2)
}

func TestConcurrentFirstSubscribesShareOneLoad(t *testing.T) {
	f := newFakeStore()
	f.publish("j1", 3)
	s, _ := start(t, f, nil)

	const n = 16
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			sub, err := s.Subscribe(t.Context(), "j1", "key:test")
			if err != nil {
				t.Error(err)
				return
			}
			defer sub.Close()
			if sub.Latest().GetGeneration() != 3 {
				t.Errorf("subscriber holds %v", sub.Latest())
			}
		})
	}
	wg.Wait()
	if got := f.loads.Load(); got != 1 {
		t.Errorf("LatestAssignment calls = %d, want 1", got)
	}
}

func TestLatestServesUnwatchedJobFromCache(t *testing.T) {
	f := newFakeStore()
	f.publish("j1", 1)
	s, notify := start(t, f, nil)
	now := time.Unix(1000, 0)
	var nowMu sync.Mutex
	s.now = func() time.Time { nowMu.Lock(); defer nowMu.Unlock(); return now }

	const n = 25
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			a, err := s.Latest(t.Context(), "j1")
			if err != nil || a.GetGeneration() != 1 {
				t.Errorf("Latest = %v, %v", a, err)
			}
		})
	}
	wg.Wait()
	if got := f.loads.Load(); got != 1 {
		t.Fatalf("%d concurrent Latest calls made %d LatestAssignment calls, want 1", n, got)
	}
	if _, err := s.Latest(t.Context(), "j1"); err != nil || f.loads.Load() != 1 {
		t.Fatalf("a repeated Latest went to the store (%d loads, %v)", f.loads.Load(), err)
	}
	if s.Watchers() != 0 {
		t.Errorf("Latest left %d watchers", s.Watchers())
	}

	// The unwatched entry is kept fresh by refresh...
	f.publish("j1", 2)
	notify("j1", 2)
	testkit.Eventually(t, "the cache to refresh", func() bool {
		a, err := s.Latest(t.Context(), "j1")
		return err == nil && a.GetGeneration() == 2
	}, testkit.Within(wait))

	// ...and dropped after EvictAfter.
	nowMu.Lock()
	now = now.Add(2 * defaultEvictAfter)
	nowMu.Unlock()
	s.evictIdle()
	before := f.loads.Load()
	if _, err := s.Latest(t.Context(), "j1"); err != nil || f.loads.Load() != before+1 {
		t.Errorf("Latest after eviction: loads %d -> %d, err %v; want one more load", before, f.loads.Load(), err)
	}

	// A job with no assignment answers ErrNotFound, also from the cache.
	f.publish("empty", 0)
	for range 3 {
		if _, err := s.Latest(t.Context(), "empty"); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Latest(empty) = %v, want ErrNotFound", err)
		}
	}
	if _, err := s.Latest(t.Context(), ""); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("Latest(\"\") = %v, want ErrInvalid", err)
	}
}

func TestEvictsIdleJobs(t *testing.T) {
	f := newFakeStore()
	f.publish("j1", 1)
	svc, err := New(Deps{Store: f, Config: &config.RangerConfig{DistributorEvictAfter: durationpb.New(time.Minute)}})
	if err != nil {
		t.Fatal(err)
	}
	s := svc.(*service)
	now := time.Unix(1000, 0)
	s.now = func() time.Time { return now }

	sub, err := s.Subscribe(t.Context(), "j1", "key:test")
	if err != nil {
		t.Fatal(err)
	}
	s.evictIdle()
	if _, ok := s.jobs["j1"]; !ok {
		t.Fatal("watched job evicted")
	}
	sub.Close()
	sub.Close() // idempotent
	if s.Watchers() != 0 {
		t.Errorf("Watchers = %d after Close", s.Watchers())
	}
	now = now.Add(59 * time.Second)
	s.evictIdle()
	if _, ok := s.jobs["j1"]; !ok {
		t.Fatal("evicted before EvictAfter")
	}
	now = now.Add(2 * time.Second)
	s.evictIdle()
	if _, ok := s.jobs["j1"]; ok {
		t.Fatal("idle job not evicted")
	}

	// Latest still answers for an evicted job, from the store.
	a, err := s.Latest(t.Context(), "j1")
	if err != nil || a.GetGeneration() != 1 {
		t.Errorf("Latest = %v, %v", a, err)
	}
	if _, err := s.Latest(t.Context(), "nope"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Latest(nope) = %v, want ErrNotFound", err)
	}
}

func TestSubscribeStoreFailure(t *testing.T) {
	f := newFakeStore()
	boom := errors.New("db down")
	f.LatestAssignmentFunc = func(context.Context, string) (*sharedv1.Assignment, store.AssignmentMeta, error) {
		return nil, store.AssignmentMeta{}, boom
	}
	svc, err := New(Deps{Store: f})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Subscribe(t.Context(), "j1", "key:test"); !errors.Is(err, boom) {
		t.Errorf("Subscribe = %v, want %v", err, boom)
	}
	if svc.Watchers() != 0 {
		t.Errorf("failed Subscribe left %d watchers", svc.Watchers())
	}
	// The failed subscribe released the principal's slot.
	s := svc.(*service)
	if n := len(s.perPrincipal); n != 0 {
		t.Errorf("failed Subscribe left %d principal counters", n)
	}
}

func TestPerPrincipalWatchCap(t *testing.T) {
	f := newFakeStore()
	f.publish("j1", 1)
	f.publish("j2", 1)
	cfg := &config.RangerConfig{MaxWatchesPerPrincipal: 2}
	s, _ := start(t, f, cfg)

	sub := func(job, principal string) (*Subscription, error) {
		return s.Subscribe(t.Context(), job, principal)
	}
	first, err := sub("j1", "key:a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sub("j2", "key:a"); err != nil { // the cap spans jobs
		t.Fatal(err)
	}
	_, err = sub("j1", "key:a")
	if !errors.Is(err, ErrTooManyWatches) || !svcerr.IsResourceExhausted(err) {
		t.Fatalf("third watch = %v, want ErrTooManyWatches (ResourceExhausted)", err)
	}
	if s.Watchers() != 2 {
		t.Errorf("a refused Subscribe changed Watchers to %d", s.Watchers())
	}
	// Another credential is unaffected.
	if b, err := sub("j1", "key:b"); err != nil {
		t.Errorf("another principal refused: %v", err)
	} else {
		defer b.Close()
	}
	// Closing releases the slot (and closing twice releases it once).
	first.Close()
	first.Close()
	again, err := sub("j1", "key:a")
	if err != nil {
		t.Fatalf("after Close: %v", err)
	}
	defer again.Close()
	if _, err := sub("j1", "key:a"); !errors.Is(err, ErrTooManyWatches) {
		t.Errorf("double Close freed two slots: %v", err)
	}
}

func TestDefaultWatchCap(t *testing.T) {
	svc, err := New(Deps{Store: newFakeStore()})
	if err != nil {
		t.Fatal(err)
	}
	if got := svc.(*service).maxWatches; got != 4096 {
		t.Errorf("default max watches = %d, want 4096", got)
	}
}
