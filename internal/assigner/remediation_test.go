package assigner

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/testkit"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/loadsource"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Extension points that misbehave, registered under names no real job uses.
func init() {
	balancer.Register("test-panic-balancer", func(balancer.Params) (balancer.Balancer, error) { return panicBalancer{}, nil })
	balancer.Register("test-panic-factory", func(balancer.Params) (balancer.Balancer, error) { panic("factory boom") })
	loadsource.Register("test-panic-source", func(loadsource.Params, loadsource.Env) (loadsource.Source, error) {
		return panicSource{}, nil
	})
}

type panicBalancer struct{}

func (panicBalancer) Name() string                                    { return "test-panic-balancer" }
func (panicBalancer) Balance(balancer.Input) (balancer.Result, error) { panic("balancer boom") }

type panicSource struct{}

func (panicSource) Load(context.Context, store.Job, []store.Task, *keyspace.Assignment) ([]keyspace.RangeLoad, error) {
	panic("load source boom")
}

func TestStepSurvivesPanickingBalancer(t *testing.T) {
	for _, name := range []string{"test-panic-balancer", "test-panic-factory"} {
		t.Run(name, func(t *testing.T) {
			w := newWorld()
			w.tasks = []store.Task{task("a", 0)}
			r := newTestRunner(t, w, &jobsv1.JobSpec{Balancer: name})
			for range 3 {
				if err := r.step(t.Context(), trigMembership); err != nil {
					t.Fatalf("step = %v, want the panic contained", err)
				}
			}
			if len(w.published) != 0 {
				t.Fatalf("published %d generations from a panicking balancer", len(w.published))
			}
			// Fixing the spec makes the very next step work: the runner was
			// never damaged.
			r.setJob(testJob(&jobsv1.JobSpec{}))
			if err := r.step(t.Context(), trigMembership); err != nil {
				t.Fatal(err)
			}
			if len(w.published) != 1 {
				t.Errorf("published %d generations after the spec was fixed, want 1", len(w.published))
			}
		})
	}
}

func TestStepSurvivesPanickingLoadSource(t *testing.T) {
	w := newWorld()
	w.tasks = []store.Task{task("a", 0), task("b", 0)}
	r := newTestRunner(t, w, &jobsv1.JobSpec{LoadSource: "test-panic-source"})
	// A step that can do without load balances without it: load is advisory.
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if len(w.published) != 1 {
		t.Fatalf("bootstrap under a panicking load source published %d generations, want 1", len(w.published))
	}
	// A rebalance exists only to use load: with none, it is skipped and the
	// previous assignment stands.
	if err := r.step(t.Context(), trigRequested); err != nil {
		t.Fatalf("step = %v, want the panic contained", err)
	}
	if len(w.published) != 1 {
		t.Errorf("a load-driven rebalance published without load: %d generations", len(w.published))
	}
}

func TestGuardedRecoversEveryComponent(t *testing.T) {
	r := newTestRunner(t, newWorld(), nil)
	for _, component := range []string{"balancer", "check_result", "load_source"} {
		err := r.guarded(t.Context(), component, func() error { panic("kaboom") })
		if err == nil {
			t.Errorf("%s: panic was not turned into an error", component)
		}
	}
	want := errors.New("plain")
	if got := r.guarded(t.Context(), "balancer", func() error { return want }); !errors.Is(got, want) {
		t.Errorf("guarded changed an ordinary error: %v", got)
	}
}

// TestStepOversizeAssignmentNotPublished is H1: an assignment above the byte
// budget is refused and the previous generation stands.
func TestStepOversizeAssignmentNotPublished(t *testing.T) {
	w := newWorld()
	w.tasks = []store.Task{task("a", 0), task("b", 0), task("c", 0)}
	r := newTestRunner(t, w, nil)
	r.s.deps.Config.MaxAssignmentBytes = 100
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if len(w.published) != 0 {
		t.Fatalf("published an assignment over a 100 byte budget")
	}
	if r.lastFP != "" {
		t.Error("an oversize refusal advanced the fingerprint; the next check would not retry")
	}
	// Under a sane budget the same state publishes, and reports its size.
	r.s.deps.Config.MaxAssignmentBytes = 1 << 20
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if len(w.published) != 1 {
		t.Fatalf("published %d generations under a sane budget, want 1", len(w.published))
	}
}

// TestStepTakeoverClearsGenerationFloor is H2: tasks that applied generation
// 50 against a store whose latest is 3 (a restored database) must not be
// given generation 4, which they would ignore.
func TestStepTakeoverClearsGenerationFloor(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(w *world)
		reason string
	}{
		{"balancer changes something", func(w *world) { w.tasks = w.tasks[:2] }, reasonMembership},
		{"nothing to change", func(*world) {}, reasonResync},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, old := bootstrapped(t)
			stored := proto.Clone(w.published[0]).(*sharedv1.Assignment)
			stored.Generation = 3
			w.latest = stored
			w.published = nil
			for i := range w.tasks {
				w.tasks[i].AppliedGeneration = 50
			}
			tc.change(w)

			r := newRunner(old.s, old.currentJob(), store.Lease{JobID: "job-1", Holder: "new", Epoch: 2}, time.Now(), func() {})
			r.leadSince = r.leadSince.Add(-time.Hour)
			if err := r.step(t.Context(), trigMembership); err != nil {
				t.Fatal(err)
			}
			a := decodeLast(t, w)
			if a.Generation != 51 || a.Stats.Reason != tc.reason {
				t.Errorf("first publish = generation %d reason %q, want 51 %q", a.Generation, a.Stats.Reason, tc.reason)
			}
		})
	}
}

// TestStepResyncsWhenTasksAreAheadOfTheLeader: history regressing under a
// live leader (tasks report a generation above its own) republishes even
// though the balancer would say unchanged.
func TestStepResyncsWhenTasksAreAheadOfTheLeader(t *testing.T) {
	w, r := bootstrapped(t)
	if err := r.step(t.Context(), trigMembership); err != nil || len(w.published) != 1 {
		t.Fatalf("an unchanged step published (err %v, %d generations)", err, len(w.published))
	}
	w.tasks[1].AppliedGeneration = 40
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	a := decodeLast(t, w)
	if len(w.published) != 2 || a.Generation != 41 || a.Stats.Reason != reasonResync {
		t.Fatalf("published %d generations, last %d %q; want a resync at 41", len(w.published), a.Generation, a.Stats.Reason)
	}
	// Once republished above them, it is quiet again.
	if err := r.step(t.Context(), trigMembership); err != nil || len(w.published) != 2 {
		t.Errorf("republished again with nothing new (err %v, %d generations)", err, len(w.published))
	}
	// And the next real change continues from the new floor.
	w.tasks = w.tasks[:2]
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if g := decodeLast(t, w).Generation; g != 42 {
		t.Errorf("next generation = %d, want 42", g)
	}
}

// TestPollDetectsStoreRegressUnderLiveLeader: the store loses history while
// the same leader keeps running (tasks may even report applied == the
// leader's own generation, which is not "above" it). The poll notices the
// store's latest is below the held one and republishes above everything seen.
func TestPollDetectsStoreRegressUnderLiveLeader(t *testing.T) {
	w, r := bootstrapped(t)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if err := r.step(t.Context(), trigPoll); err != nil || len(w.published) != 1 {
		t.Fatalf("a healthy poll published (err %v, %d generations)", err, len(w.published))
	}
	w.tasks[0].AppliedGeneration = 1 // == the leader's own generation
	w.latest = nil                   // the restore: nothing stored any more
	w.published = nil
	if err := r.step(t.Context(), trigPoll); err != nil {
		t.Fatal(err)
	}
	a := decodeLast(t, w)
	if a.Generation != 2 || a.Stats.Reason != reasonResync {
		t.Fatalf("poll after a regress published generation %d reason %q, want a resync at 2", a.Generation, a.Stats.Reason)
	}
	if ownerSet(a)["a"] == 0 || ownerSet(a)["b"] == 0 || ownerSet(a)["c"] == 0 {
		t.Errorf("a resync changed the assignment: %v", ownerSet(a))
	}
	// A membership trigger alone does not read the store's generation.
	w.latest = nil
	w.published = nil
	if err := r.step(t.Context(), trigMembership); err != nil || len(w.published) != 0 {
		t.Errorf("a membership trigger republished (err %v)", err)
	}
}

// TestStepFlappingIncarnationIsRateLimited is M1: a task whose incarnation
// flips every 50ms moves no keys, so generations are bounded by the minimum
// publish interval rather than by the flapping.
func TestStepFlappingIncarnationIsRateLimited(t *testing.T) {
	w, r := bootstrapped(t)
	clock := r.s.now()
	r.s.now = func() time.Time { return clock }
	r.lastPublish = clock

	const flips, every = 200, 50 * time.Millisecond // 10 s of flapping
	deferredSeen := false
	for i := range flips {
		clock = clock.Add(every)
		w.tasks[0].Incarnation = "inc-" + string(rune('A'+i%26)) + string(rune('a'+i/26))
		if err := r.step(t.Context(), trigMembership); err != nil {
			t.Fatal(err)
		}
		if r.recheckIn > 0 {
			deferredSeen = true
			if r.recheckIn > 2*time.Second {
				t.Fatalf("recheckIn = %v, longer than the interval", r.recheckIn)
			}
			r.recheckIn = 0
		}
	}
	elapsed := time.Duration(flips) * every
	maxGens := 1 + int(elapsed/defaultMinPublishInterval) + 1
	if got := len(w.published); got > maxGens || got < 2 {
		t.Errorf("%d generations in %v of flapping, want 2..%d", got, elapsed, maxGens)
	}
	if !deferredSeen {
		t.Error("no publish was ever deferred")
	}
	// The deferred state is not lost: once the interval passes, the latest
	// incarnation is published.
	clock = clock.Add(3 * time.Second)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if got, want := decodeLast(t, w).Tasks["a"].Incarnation, keyspace.IncarnationDigest("job-1", "a", w.tasks[0].Incarnation); got != want {
		t.Errorf("published incarnation %q, want the latest's digest %q", got, want)
	}
}

// TestStepKeyMovingChangeIsNeverDeferred: a departure re-routes keys, so the
// publish rate limit must not delay it.
func TestStepKeyMovingChangeIsNeverDeferred(t *testing.T) {
	w, r := bootstrapped(t)
	w.tasks[2].HeartbeatAge = 2 * testTTL
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if len(w.published) != 2 || r.recheckIn != 0 {
		t.Errorf("departure right after a publish: %d generations, recheckIn %v", len(w.published), r.recheckIn)
	}
}

func TestMovesNoKeys(t *testing.T) {
	mk := func(owners ...string) *keyspace.Assignment {
		a := &keyspace.Assignment{Tasks: map[keyspace.TaskID]keyspace.Task{}}
		for i, o := range owners {
			a.Ranges = append(a.Ranges, keyspace.RangeAssignment{Start: uint64(i), Replicas: []keyspace.Replica{{Task: keyspace.TaskID(o)}}})
			a.Tasks[keyspace.TaskID(o)] = keyspace.Task{ID: keyspace.TaskID(o)}
		}
		return a
	}
	if movesNoKeys(nil, mk("a")) {
		t.Error("a first generation moves keys")
	}
	if !movesNoKeys(mk("a", "b"), mk("a", "b")) {
		t.Error("identical routing reported as moving keys")
	}
	if movesNoKeys(mk("a", "b"), mk("a", "c")) {
		t.Error("a changed owner reported as moving no keys")
	}
	if movesNoKeys(mk("a", "b"), mk("a", "b", "b")) {
		t.Error("a changed range count reported as moving no keys")
	}
	cut := mk("a", "b")
	cut.Ranges[1].Start = 99
	if movesNoKeys(mk("a", "b"), cut) {
		t.Error("a moved boundary reported as moving no keys")
	}
}

func TestStepContextEndsWithTheLease(t *testing.T) {
	r := newTestRunner(t, newWorld(), nil)
	r.leaseMu.Lock()
	r.lastRenew = time.Now().Add(-r.s.knobs.leaseTTL)
	r.leaseMu.Unlock()
	ctx, cancel := r.stepContext(t.Context())
	defer cancel()
	if ctx.Err() == nil {
		t.Error("a step context outlives a lease renewed one full ttl ago")
	}
	r.leaseMu.Lock()
	r.lastRenew = time.Now()
	r.leaseMu.Unlock()
	ctx2, cancel2 := r.stepContext(t.Context())
	defer cancel2()
	if ctx2.Err() != nil {
		t.Error("a step context is already over right after a renewal")
	}
	if d, ok := ctx2.Deadline(); !ok || time.Until(d) >= r.s.knobs.leaseTTL {
		t.Errorf("step deadline %v is not inside the lease ttl", time.Until(d))
	}
}

// slowSourceDelay is how long "test-slow-source" blocks, deaf to its context.
var slowSourceDelay atomic.Int64

func init() {
	loadsource.Register("test-slow-source", func(loadsource.Params, loadsource.Env) (loadsource.Source, error) {
		return slowSource{}, nil
	})
}

type slowSource struct{}

func (slowSource) Load(context.Context, store.Job, []store.Task, *keyspace.Assignment) ([]keyspace.RangeLoad, error) {
	time.Sleep(time.Duration(slowSourceDelay.Load()))
	return nil, nil
}

func shortLeaseConfig(ttl time.Duration) *config.RangerConfig {
	cfg := config.DefaultsRangerConfig()
	cfg.LeaseTtl = durationpb.New(ttl)
	return cfg
}

// TestSlowLoadSourceDoesNotBlockDeparture is the review's H3 test: a load
// source that sleeps 1.5x the lease TTL, with a task dying, must still
// publish the departure, and the leader must never lose its lease doing so.
func TestSlowLoadSourceDoesNotBlockDeparture(t *testing.T) {
	const ttl = 400 * time.Millisecond
	slowSourceDelay.Store(int64(ttl * 3 / 2))
	lw := newLeaderWorld()
	lw.setJobs(testJob(&jobsv1.JobSpec{LoadSource: "test-slow-source"}))
	lw.tasks = []store.Task{task("a", 0), task("b", 0), task("c", 0)}
	s, _ := runAssigner(t, lw, shortLeaseConfig(ttl))
	fn := testkit.Receive(t, "listener", lw.events, testkit.Within(5*time.Second))

	eventually(t, "bootstrap publish", func() bool { return lw.m.CallCount("PublishAssignment") == 1 })
	lw.setTasks(task("a", 0), task("b", 0), func() store.Task { c := task("c", 0); c.State = store.TaskStateDraining; return c }())
	fn("job-1", store.JobEventMembership)
	eventually(t, "the departure to be published", func() bool { return lw.m.CallCount("PublishAssignment") == 2 })

	if got := s.LedJobs(); len(got) != 1 {
		t.Fatalf("LedJobs = %v: the leader lost its lease to a slow load source", got)
	}
	select {
	case l := <-lw.released:
		t.Errorf("lease released: %+v", l)
	default:
	}
	last := lw.lastPublished()
	if ownerSet(mustDecode(t, last))["c"] != 0 {
		t.Error("the departed task still holds ranges")
	}
}

func mustDecode(t *testing.T, pa *sharedv1.Assignment) *keyspace.Assignment {
	t.Helper()
	a, err := keyspace.FromProto(pa)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// TestStuckStepEndsWithTheLease: when the lease is refused, the runner stops
// at once even though a step is blocked in the store — renewal has its own
// goroutine, and losing the lease cancels the step.
func TestStuckStepEndsWithTheLease(t *testing.T) {
	lw := newLeaderWorld()
	lw.setAcquire(func(n int64) bool { return n <= 2 })
	stuck := make(chan struct{}, 1)
	lw.m.ListTasksFunc = func(ctx context.Context, _ string) ([]store.Task, error) {
		select {
		case stuck <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	s, _ := runAssigner(t, lw, shortLeaseConfig(450*time.Millisecond))
	testkit.Receive(t, "a step to block in the store", stuck, testkit.Within(5*time.Second))
	eventually(t, "the runner to stop", func() bool { return len(s.LedJobs()) == 0 })
	select {
	case l := <-lw.released:
		t.Errorf("released a lease it had lost: %+v", l)
	default:
	}
}

// TestRenewalErrorsEndLeadershipAfterTheTTL: renewal errors are tolerated
// while the lease may still be ours and fatal once lastRenew+ttl has passed.
func TestRenewalErrorsEndLeadershipAfterTheTTL(t *testing.T) {
	lw := newLeaderWorld()
	var calls atomic.Int64
	lw.m.AcquireLeaseFunc = func(_ context.Context, jobID, holder string, _ time.Duration) (store.Lease, bool, error) {
		if calls.Add(1) == 1 {
			return store.Lease{JobID: jobID, Holder: holder, Epoch: 7}, true, nil
		}
		return store.Lease{}, false, errors.New("database unreachable")
	}
	s, _ := runAssigner(t, lw, shortLeaseConfig(300*time.Millisecond))
	eventually(t, "leading", func() bool { return len(s.LedJobs()) == 1 })
	started := time.Now()
	eventually(t, "the runner to step down", func() bool { return len(s.LedJobs()) == 0 })
	if d := time.Since(started); d < 150*time.Millisecond {
		t.Errorf("stepped down after %v, before the lease could have lapsed", d)
	}
}

// TestEpochChangeIsATakeover is M12: a renewal that returns a different
// epoch means another replica led in between, so the runner forgets its view
// and reloads the latest assignment.
func TestEpochChangeIsATakeover(t *testing.T) {
	lw := newLeaderWorld()
	var epoch atomic.Uint64
	epoch.Store(7)
	lw.m.AcquireLeaseFunc = func(_ context.Context, jobID, holder string, _ time.Duration) (store.Lease, bool, error) {
		return store.Lease{JobID: jobID, Holder: holder, Epoch: epoch.Load()}, true, nil
	}
	s, _ := runAssigner(t, lw, shortLeaseConfig(300*time.Millisecond))
	eventually(t, "bootstrap publish", func() bool { return lw.m.CallCount("PublishAssignment") == 1 })
	loads := lw.m.CallCount("LatestAssignment")

	epoch.Store(9)
	eventually(t, "a reload after the epoch change", func() bool { return lw.m.CallCount("LatestAssignment") > loads })
	if len(s.LedJobs()) != 1 {
		t.Error("the runner stopped leading on an epoch change")
	}
	// The next publish is fenced under the NEW lease, not the stale one.
	lw.setTasks(append(lw.currentTasks(), task("z", 0))...)
	s.runners["job-1"].signal(store.JobEventMembership)
	eventually(t, "a publish under the new epoch", func() bool {
		for _, c := range lw.m.Calls("PublishAssignment") {
			if l, ok := c.Args[1].(store.Lease); ok && l.Epoch == 9 {
				return true
			}
		}
		return false
	})
}

// TestChangedRebalanceIntervalTakesEffectPromptly is Low 12: a job whose
// rebalance_interval drops from an hour to a second is rebalanced within
// about a second, not after the old hour-long timer fires.
func TestChangedRebalanceIntervalTakesEffectPromptly(t *testing.T) {
	lw := newLeaderWorld()
	hourly := &jobsv1.JobSpec{RebalanceInterval: durationpb.New(time.Hour)}
	lw.setJobs(testJob(hourly))
	var loadReads atomic.Int64
	lw.m.ListLoadReportsFunc = func(context.Context, string, time.Duration) ([]store.LoadReport, error) {
		loadReads.Add(1)
		return nil, nil
	}
	_, _ = runAssigner(t, lw, nil)
	eventually(t, "bootstrap publish", func() bool { return lw.m.CallCount("PublishAssignment") == 1 })
	before := loadReads.Load() // the bootstrap's own load read

	lw.setJobs(testJob(&jobsv1.JobSpec{RebalanceInterval: durationpb.New(time.Second)}))
	eventually(t, "a load-driven rebalance within a few seconds", func() bool { return loadReads.Load() > before })
}

// TestForgetJobWhenLeadershipEnds: per-job gauges are dropped on every way a
// runner can stop leading.
func TestForgetJobWhenLeadershipEnds(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(lw *leaderWorld, stop func())
	}{
		{"shutdown", func(_ *leaderWorld, stop func()) { stop() }},
		{"job deleted", func(lw *leaderWorld, _ func()) { lw.setJobs() }},
		{"lease lost", func(lw *leaderWorld, _ func()) { lw.setAcquire(func(int64) bool { return false }) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lw := newLeaderWorld()
			forgotten := make(chan string, 4)
			_, stop := runAssignerWith(t, lw, shortLeaseConfig(300*time.Millisecond), func(s *service) {
				s.forgetJob = func(job string) { forgotten <- job }
			})
			eventually(t, "bootstrap publish", func() bool { return lw.m.CallCount("PublishAssignment") == 1 })
			tc.end(lw, stop)
			if got := testkit.Receive(t, "ForgetJob", forgotten, testkit.Within(5*time.Second)); got != "default/kv" {
				t.Errorf("ForgetJob(%q), want the job's label", got)
			}
		})
	}
}

// TestSweepOnlyAcquiresCandidates is M4: jobs led elsewhere under a live
// lease cost no AcquireLease, and events for them poke no sweep.
func TestSweepOnlyAcquiresCandidates(t *testing.T) {
	lw := newLeaderWorld()
	var jobs []store.Job
	lw.ledElsewhere = map[string]bool{}
	for i := range 50 {
		id := fmt.Sprintf("far-%d", i)
		jobs = append(jobs, store.Job{ID: id, Namespace: "default", Name: id, Spec: &jobsv1.JobSpec{}})
		lw.ledElsewhere[id] = true
	}
	lw.jobs = jobs
	svc, err := New(Deps{Store: lw.m, Config: config.DefaultsRangerConfig(), Logger: testkit.DiscardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	s := svc.(*service)
	for range 3 {
		s.sweep(t.Context())
	}
	if n := lw.m.CallCount("AcquireLease"); n != 0 {
		t.Errorf("AcquireLease called %d times for jobs led elsewhere, want 0", n)
	}
	if n := lw.m.CallCount("LeaseCandidates"); n != 3 {
		t.Errorf("LeaseCandidates called %d times over 3 sweeps, want 3", n)
	}

	s.dispatch("far-7", store.JobEventMembership)
	if len(s.poke) != 0 {
		t.Error("an event for a job led elsewhere poked a sweep")
	}
	s.dispatch("brand-new", store.JobEventMembership)
	if len(s.poke) != 1 {
		t.Error("an event for an unknown job did not poke a sweep")
	}
	<-s.poke

	// The job's lease expires: it becomes a candidate, is acquired, and led.
	delete(lw.ledElsewhere, "far-3")
	s.sweep(t.Context())
	if n := lw.m.CallCount("AcquireLease"); n != 1 {
		t.Errorf("AcquireLease called %d times after one lease expired, want 1", n)
	}
	s.mu.Lock()
	_, led := s.runners["far-3"]
	s.mu.Unlock()
	if !led {
		t.Error("a candidate job was not taken")
	}
	// Led here now: events go to the runner, not to a sweep.
	s.dispatch("far-3", store.JobEventMembership)
	if len(s.poke) != 0 {
		t.Error("an event for a led job poked a sweep")
	}
	s.mu.Lock()
	for _, r := range s.runners {
		r.cancel()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// TestSweepFallsBackWhenCandidatesFail: a failing candidate read must not
// stop failover; every job is attempted as before.
func TestSweepFallsBackWhenCandidatesFail(t *testing.T) {
	lw := newLeaderWorld()
	lw.m.LeaseCandidatesFunc = func(context.Context, string) ([]string, error) { return nil, errors.New("db down") }
	svc, err := New(Deps{Store: lw.m, Config: config.DefaultsRangerConfig(), Logger: testkit.DiscardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	s := svc.(*service)
	s.sweep(t.Context())
	if n := lw.m.CallCount("AcquireLease"); n != 1 {
		t.Errorf("AcquireLease called %d times with the candidate read failing, want 1", n)
	}
	s.mu.Lock()
	for _, r := range s.runners {
		r.cancel()
	}
	s.mu.Unlock()
	s.wg.Wait()
}
