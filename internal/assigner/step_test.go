package assigner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/reliant-labs/forge/pkg/testkit"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

const testTTL = 15 * time.Second

// world is a scripted store for driving one runner's steps.
//
// mu guards tasks, latest and published against a runner goroutine (the
// whole-assigner tests); step tests that drive a runner synchronously read
// the fields directly.
type world struct {
	m         *MockStore
	mu        sync.Mutex
	tasks     []store.Task
	latest    *sharedv1.Assignment
	published []*sharedv1.Assignment
	pubErr    error
	loadErr   error
}

func newWorld() *world {
	w := &world{m: &MockStore{}}
	w.m.LatestAssignmentFunc = func(context.Context, string) (*sharedv1.Assignment, store.AssignmentMeta, error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.latest == nil {
			return nil, store.AssignmentMeta{}, store.ErrNotFound
		}
		return w.latest, store.AssignmentMeta{Generation: w.latest.Generation}, nil
	}
	w.m.ListTasksFunc = func(context.Context, string) ([]store.Task, error) { return w.currentTasks(), nil }
	w.m.MaxAppliedGenerationFunc = func(context.Context, string) (uint64, error) { return maxApplied(w.currentTasks()), nil }
	w.m.LatestAssignmentMetaFunc = func(context.Context, string) (store.AssignmentMeta, error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.latest == nil {
			return store.AssignmentMeta{}, store.ErrNotFound
		}
		return store.AssignmentMeta{Generation: w.latest.Generation, PublishID: w.latest.PublishId}, nil
	}
	w.m.ListLoadReportsFunc = func(context.Context, string, time.Duration) ([]store.LoadReport, error) { return nil, w.loadErr }
	w.m.LeaseTombstoneFunc = func(context.Context, string, string) (time.Duration, error) { return 0, nil }
	w.m.PublishAssignmentFunc = func(_ context.Context, _ store.Lease, a *sharedv1.Assignment, _ int) (store.AssignmentMeta, error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.pubErr != nil {
			return store.AssignmentMeta{}, w.pubErr
		}
		w.published = append(w.published, a)
		w.latest = a
		return store.AssignmentMeta{Generation: a.Generation}, nil
	}
	return w
}

func (w *world) currentTasks() []store.Task {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.tasks
}

// setTasks replaces the registered tasks; safe while a runner reads them.
func (w *world) setTasks(tasks ...store.Task) {
	w.mu.Lock()
	w.tasks = tasks
	w.mu.Unlock()
}

// lastPublished is the newest published assignment (nil before any); safe
// while a runner publishes.
func (w *world) lastPublished() *sharedv1.Assignment {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.published) == 0 {
		return nil
	}
	return w.published[len(w.published)-1]
}

func task(id string, age time.Duration) store.Task {
	return store.Task{TaskID: id, Incarnation: "inc-" + id, Address: id + ":80", Capacity: 1, State: store.TaskStateActive, HeartbeatAge: age}
}

func testJob(spec *jobsv1.JobSpec) store.Job {
	if spec == nil {
		spec = &jobsv1.JobSpec{}
	}
	return store.Job{ID: "job-1", Namespace: "default", Name: "kv", Spec: spec}
}

func newTestRunner(t *testing.T, w *world, spec *jobsv1.JobSpec) *runner {
	t.Helper()
	svc, err := New(Deps{Store: w.m, Config: config.DefaultsRangerConfig(), Logger: testkit.DiscardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(svc.(*service), testJob(spec), store.Lease{JobID: "job-1", Holder: "me", Epoch: 1}, time.Now(), func() {})
	// A runner that has led the job for a long time: no takeover grace.
	r.leadSince = r.leadSince.Add(-time.Hour)
	return r
}

func decodeLast(t *testing.T, w *world) *keyspace.Assignment {
	t.Helper()
	if len(w.published) == 0 {
		t.Fatal("nothing published")
	}
	a, err := keyspace.FromProto(w.published[len(w.published)-1])
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func ownerSet(a *keyspace.Assignment) map[keyspace.TaskID]int {
	out := map[keyspace.TaskID]int{}
	for _, s := range a.Ranges {
		for _, r := range s.Replicas {
			out[r.Task]++
		}
	}
	return out
}

func TestStepBootstrap(t *testing.T) {
	w := newWorld()
	w.tasks = []store.Task{task("a", time.Second), task("b", time.Second), task("c", 2*time.Second)}
	r := newTestRunner(t, w, nil)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	a := decodeLast(t, w)
	if a.Generation != 1 || a.JobID != "job-1" || a.Namespace != "default" || a.JobName != "kv" {
		t.Errorf("identity = %s %s/%s gen %d", a.JobID, a.Namespace, a.JobName, a.Generation)
	}
	if got := ownerSet(a); len(got) != 3 {
		t.Errorf("bootstrap owners = %v, want all 3 tasks", got)
	}
	if a.Stats.Reason != reasonBootstrap || a.Stats.KeyChurn != 1 || a.Stats.RangeCount != len(a.Ranges) || a.Stats.TaskCount != 3 || a.Stats.Balancer != "weighted-move" {
		t.Errorf("stats = %+v", a.Stats)
	}
	for _, s := range a.Ranges {
		for _, rep := range s.Replicas {
			if rep.Since != 1 {
				t.Fatalf("since = %d, want 1", rep.Since)
			}
		}
	}
	// The TTL timer is armed for the oldest live task.
	if r.nextExpiry != testTTL-2*time.Second {
		t.Errorf("nextExpiry = %v", r.nextExpiry)
	}

	// Same membership again: nothing to do, the balancer does not even run.
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if len(w.published) != 1 {
		t.Errorf("published %d generations, want 1", len(w.published))
	}
}

func TestStepNoEligibleTasksPublishesNothing(t *testing.T) {
	w := newWorld()
	dead := task("a", testTTL)
	draining := task("b", time.Second)
	draining.State = store.TaskStateDraining
	w.tasks = []store.Task{dead, draining}
	r := newTestRunner(t, w, nil)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if err := r.step(t.Context(), trigRebalance); err != nil {
		t.Fatal(err)
	}
	if len(w.published) != 0 {
		t.Errorf("published with no eligible task: %v", w.published)
	}
}

// bootstrapped returns a runner whose job has published generation 1 over
// tasks a, b, c.
func bootstrapped(t *testing.T) (*world, *runner) {
	t.Helper()
	w := newWorld()
	w.tasks = []store.Task{task("a", time.Second), task("b", time.Second), task("c", time.Second)}
	r := newTestRunner(t, w, nil)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	return w, r
}

func TestStepDepartureMovesOnlyOrphans(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*store.Task)
	}{
		{"silent past ttl", func(tk *store.Task) { tk.HeartbeatAge = testTTL + time.Millisecond }},
		{"draining", func(tk *store.Task) { tk.State = store.TaskStateDraining }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, r := bootstrapped(t)
			before := decodeLast(t, w)
			tc.edit(&w.tasks[2]) // task c
			if err := r.step(t.Context(), trigMembership); err != nil {
				t.Fatal(err)
			}
			after := decodeLast(t, w)
			if after.Generation != 2 || after.Stats.Reason != reasonMembership {
				t.Fatalf("gen %d reason %q", after.Generation, after.Stats.Reason)
			}
			if n := ownerSet(after)["c"]; n != 0 {
				t.Errorf("departed task still holds %d ranges", n)
			}
			// Membership-only: the survivors keep every range they had.
			for _, id := range []keyspace.TaskID{"a", "b"} {
				for _, i := range before.TaskRanges(id) {
					rg := before.Range(i)
					j := after.Find(keyspace.Key(rg.Start))
					if !after.Ranges[j].HasTask(id) {
						t.Errorf("task %s lost %v", id, rg)
					}
				}
			}
			if c := after.Stats.KeyChurn; c <= 0 || c >= 0.5 {
				t.Errorf("key churn = %v, want roughly c's third", c)
			}
		})
	}
}

func TestStepJoinerGetsRanges(t *testing.T) {
	w, r := bootstrapped(t)
	w.tasks = append(w.tasks, task("d", 0))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	after := decodeLast(t, w)
	if after.Stats.Reason != reasonMembership {
		t.Errorf("reason %q", after.Stats.Reason)
	}
	if ownerSet(after)["d"] == 0 {
		t.Error("joining task got no ranges")
	}
	if after.Stats.KeyChurn > 0.1 {
		t.Errorf("join churned %v of the key space; the move budget is 9%%", after.Stats.KeyChurn)
	}
}

func TestStepRestartRefreshesIdentity(t *testing.T) {
	w, r := bootstrapped(t)
	r.lastPublish = r.lastPublish.Add(-time.Hour) // past the minimum publish interval
	w.tasks[0].Incarnation = "reborn"
	w.tasks[0].Address = "a:81"
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	after := decodeLast(t, w)
	if got := after.Tasks["a"]; got.Incarnation != keyspace.IncarnationDigest("job-1", "a", "reborn") || got.Address != "a:81" {
		t.Errorf("task a = %+v", got)
	}
	if after.Stats.KeyChurn != 0 {
		t.Errorf("a restart moved keys: churn %v", after.Stats.KeyChurn)
	}
}

func TestStepFencedStopsLeading(t *testing.T) {
	w := newWorld()
	w.tasks = []store.Task{task("a", 0)}
	w.pubErr = fmt.Errorf("wrapped: %w", store.ErrFenced)
	r := newTestRunner(t, w, nil)
	if err := r.step(t.Context(), trigMembership); !errors.Is(err, errFenced) {
		t.Errorf("step = %v, want errFenced", err)
	}
}

func TestStepConflictReloads(t *testing.T) {
	w, r := bootstrapped(t)
	// Another leader published generation 2 behind our back.
	w.latest = proto.Clone(w.published[0]).(*sharedv1.Assignment)
	w.latest.Generation = 2
	w.pubErr = store.ErrConflict
	w.tasks = w.tasks[:2]
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if r.prevLoaded || r.lastFP != "" {
		t.Fatal("conflict did not invalidate the runner's view")
	}
	w.pubErr = nil
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if a := decodeLast(t, w); a.Generation != 3 {
		t.Errorf("after reload published generation %d, want 3", a.Generation)
	}
}

func TestStepRebalanceNeedsLoad(t *testing.T) {
	w, r := bootstrapped(t)
	w.loadErr = errors.New("db down")
	if err := r.step(t.Context(), trigRebalance); err != nil {
		t.Fatal(err)
	}
	// A membership change still goes ahead without load.
	w.tasks = w.tasks[:2]
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if len(w.published) != 2 || decodeLast(t, w).Stats.Reason != reasonMembership {
		t.Errorf("published %d generations", len(w.published))
	}
}

func TestStepRequestedRebalanceUsesLoad(t *testing.T) {
	w, r := bootstrapped(t)
	a := decodeLast(t, w)
	// Task a's ranges are very hot, b's and c's nearly idle.
	now := time.Now()
	var reports []store.LoadReport
	for _, id := range []keyspace.TaskID{"a", "b", "c"} {
		per := 1.0
		if id == "a" {
			per = 1000
		}
		var ranges []*sharedv1.Range
		for _, i := range a.TaskRanges(id) {
			rg := a.Range(i)
			ranges = append(ranges, &sharedv1.Range{Start: rg.Start, End: rg.End, Load: per})
		}
		reports = append(reports, store.LoadReport{
			TaskID: string(id), WindowStart: now.Add(-10 * time.Second), WindowEnd: now, Age: time.Second,
			Report: &sharedv1.LoadReport{Generation: 1, Ranges: ranges},
		})
	}
	w.m.ListLoadReportsFunc = func(context.Context, string, time.Duration) ([]store.LoadReport, error) { return reports, nil }
	if err := r.step(t.Context(), trigRequested); err != nil {
		t.Fatal(err)
	}
	next := decodeLast(t, w)
	if next.Generation != 2 || next.Stats.Reason != reasonRequested {
		t.Fatalf("gen %d reason %q", next.Generation, next.Stats.Reason)
	}
	if next.Stats.Imbalance >= 3 {
		t.Errorf("imbalance %v not reduced from 3", next.Stats.Imbalance)
	}
	// What the tasks reported serving: a nearly all of it, so max/mean of
	// the three is just under 3 (the projection above is for next).
	if m := next.Stats.MeasuredImbalance; m < 2.9 || m > 3 {
		t.Errorf("measured imbalance %v, want just under 3", m)
	}
}

// TestStepLoadWindowFollowsRebalanceInterval: the rangelet load source
// measures over the job's rebalance_interval (it reads back twice that, to
// cover each task's newest report), not over one heartbeat.
func TestStepLoadWindowFollowsRebalanceInterval(t *testing.T) {
	w := newWorld()
	w.tasks = []store.Task{task("a", time.Second), task("b", time.Second)}
	var within []time.Duration
	w.m.ListLoadReportsFunc = func(_ context.Context, _ string, d time.Duration) ([]store.LoadReport, error) {
		within = append(within, d)
		return nil, nil
	}
	r := newTestRunner(t, w, &jobsv1.JobSpec{RebalanceInterval: durationpb.New(20 * time.Second)})
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if err := r.step(t.Context(), trigRequested); err != nil {
		t.Fatal(err)
	}
	if len(within) == 0 {
		t.Fatal("load never read")
	}
	for _, d := range within {
		if d != 40*time.Second {
			t.Errorf("load read over %v, want 40s (twice the 20s window)", d)
		}
	}
}

func TestStepBadSpecPublishesNothing(t *testing.T) {
	w := newWorld()
	w.tasks = []store.Task{task("a", 0)}
	for _, spec := range []*jobsv1.JobSpec{
		{Balancer: "does-not-exist"},
		{MinReplicas: 3, MaxReplicas: 1},
		{TaskTtl: durationpb.New(-time.Second)},
	} {
		r := newTestRunner(t, w, spec)
		if err := r.step(t.Context(), trigMembership); err != nil {
			t.Fatal(err)
		}
	}
	if len(w.published) != 0 {
		t.Errorf("published under an invalid spec")
	}
}

func TestDecide(t *testing.T) {
	prev := &keyspace.Assignment{
		Tasks:  map[keyspace.TaskID]keyspace.Task{"a": {ID: "a"}},
		Ranges: []keyspace.RangeAssignment{{Start: 0, Replicas: []keyspace.Replica{{Task: "a"}}}},
	}
	a, b := task("a", 0), task("b", 0)
	cases := []struct {
		name string
		prev *keyspace.Assignment
		el   []store.Task
		trig trigger
		want plan
	}{
		{"bootstrap", nil, []store.Task{a}, trigMembership, plan{reason: reasonBootstrap}},
		{"bootstrap beats requested", nil, []store.Task{a}, trigRequested, plan{reason: reasonBootstrap}},
		{"departure", prev, nil, trigMembership, plan{reason: reasonMembership, membershipOnly: true}},
		{"same tasks", prev, []store.Task{a}, trigMembership, plan{reason: reasonMembership, membershipOnly: true}},
		{"joiner", prev, []store.Task{a, b}, trigMembership, plan{reason: reasonMembership}},
		{"rebalance", prev, []store.Task{a}, trigRebalance, plan{reason: reasonRebalance, needLoad: true}},
		{"requested", prev, []store.Task{a}, trigRequested, plan{reason: reasonRequested, needLoad: true}},
	}
	for _, tc := range cases {
		if got := decide(tc.prev, tc.el, tc.trig); got != tc.want {
			t.Errorf("%s: decide = %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

func TestClassifyAndFingerprint(t *testing.T) {
	draining := task("d", time.Second)
	draining.State = store.TaskStateDraining
	tasks := []store.Task{task("a", 3*time.Second), task("dead", testTTL), draining, task("b", 10*time.Second)}
	eligible, live, next := classify(tasks, testTTL)
	if len(eligible) != 2 || len(live) != 3 || next != 5*time.Second {
		t.Errorf("classify = %d eligible, %d live, next %v", len(eligible), len(live), next)
	}
	if _, _, n := classify(nil, testTTL); n != 0 {
		t.Errorf("nextExpiry with no tasks = %v", n)
	}

	fp := fingerprint(eligible)
	if fp != fingerprint([]store.Task{eligible[1], eligible[0]}) {
		t.Error("fingerprint depends on order")
	}
	aged := append([]store.Task(nil), eligible...)
	aged[0].HeartbeatAge = 0
	if fingerprint(aged) != fp {
		t.Error("a heartbeat changed the fingerprint")
	}
	for _, edit := range []func(*store.Task){
		func(t *store.Task) { t.Incarnation = "x" },
		func(t *store.Task) { t.Address = "x" },
		func(t *store.Task) { t.Zone = "x" },
		func(t *store.Task) { t.Capacity = 2 },
	} {
		changed := append([]store.Task(nil), eligible...)
		edit(&changed[0])
		if fingerprint(changed) == fp {
			t.Errorf("fingerprint missed a change: %+v", changed[0])
		}
	}
}

func TestStepJoinFollowUpUntilNoTaskIdle(t *testing.T) {
	params, err := structpb.NewStruct(map[string]any{"bootstrap_ranges_per_task": 8.0, "move_churn": 0.05})
	if err != nil {
		t.Fatal(err)
	}
	w := newWorld()
	w.tasks = []store.Task{task("a", 0), task("b", 0), task("c", 0)}
	r := newTestRunner(t, w, &jobsv1.JobSpec{BalancerParams: params})
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if r.followUp {
		t.Error("bootstrap asked for a follow-up")
	}
	// Two joiners; the budget moves one 1/24 range per round.
	w.tasks = append(w.tasks, task("d", 0), task("e", 0))
	rounds := 0
	for trig := trigMembership; ; trig = trigMembership {
		if err := r.step(t.Context(), trig); err != nil {
			t.Fatal(err)
		}
		rounds++
		if !r.followUp {
			break
		}
		if rounds > 10 {
			t.Fatal("follow-up rounds never converged")
		}
		r.lastFP = "" // what the runner's follow-up timer does
	}
	owners := ownerSet(decodeLast(t, w))
	if owners["d"] == 0 || owners["e"] == 0 {
		t.Errorf("after %d rounds owners = %v; every joiner should hold a range", rounds, owners)
	}
	if rounds < 2 {
		t.Errorf("converged in %d round(s); the budget should have forced a follow-up", rounds)
	}
}

// TestStepTakeoverGrace: a new leader whose rows say every task went silent
// (the whole control plane was down for longer than task_ttl) must not move
// their ranges before they have had a task_ttl to heartbeat to it.
// Regression: after a restart the first task to reconnect was handed every
// range (key churn 0.68 in the walkthrough), and the rest moved back as the
// other tasks reconnected.
func TestStepTakeoverGrace(t *testing.T) {
	w, old := bootstrapped(t)
	before := decodeLast(t, w)
	for i := range w.tasks {
		w.tasks[i].HeartbeatAge = 4 * testTTL // silent while nobody was listening
	}
	w.tasks[2].HeartbeatAge = 0 // c reconnected first
	w.tasks = append(w.tasks, task("gone", 4*testTTL))

	now := time.Now()
	r := newRunner(old.s, old.currentJob(), store.Lease{JobID: "job-1", Holder: "new", Epoch: 2}, time.Now(), func() {})
	r.s.now = func() time.Time { return now }
	r.leadSince = now
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if got := len(w.published); got != 1 {
		t.Fatalf("takeover published %d new generations, want none", got-1)
	}
	if r.nextExpiry != testTTL {
		t.Errorf("nextExpiry = %v, want the full task_ttl", r.nextExpiry)
	}

	// a heartbeats within the grace; b stays silent through it.
	now = now.Add(testTTL)
	w.tasks[0].HeartbeatAge = time.Second
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	after := decodeLast(t, w)
	if after.Generation != before.Generation+1 || after.Stats.Reason != reasonMembership {
		t.Fatalf("gen %d reason %q, want a membership change after the grace", after.Generation, after.Stats.Reason)
	}
	owners := ownerSet(after)
	if owners["b"] != 0 || owners["gone"] != 0 || owners["a"] == 0 || owners["c"] == 0 {
		t.Errorf("owners after the grace = %v, want only a and c", owners)
	}
}

// TestStepStampsMinReplicas: every published assignment carries the job's raw
// min_replicas (not min(min, tasks)), on bootstrap, a membership change and a
// resync, so routers can tell load replicas from the floor.
func TestStepStampsMinReplicas(t *testing.T) {
	w := newWorld()
	w.tasks = []store.Task{task("a", time.Second), task("b", time.Second)}
	// min 3 over two tasks: the balancer's effective floor is 2, the stamp 3.
	r := newTestRunner(t, w, &jobsv1.JobSpec{MinReplicas: 3, MaxReplicas: 4})
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if got := decodeLast(t, w); got.MinReplicas != 3 || got.Generation != 1 {
		t.Fatalf("bootstrap: min_replicas %d at generation %d, want 3", got.MinReplicas, got.Generation)
	}
	w.tasks = append(w.tasks, task("c", time.Second))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if got := decodeLast(t, w); got.Generation != 2 || got.MinReplicas != 3 {
		t.Fatalf("membership: min_replicas %d at generation %d, want 3 at 2", got.MinReplicas, got.Generation)
	}

	// A job that sets no min_replicas publishes its default floor of 1.
	w2, _ := bootstrapped(t)
	if got := decodeLast(t, w2); got.MinReplicas != 1 {
		t.Fatalf("default job: min_replicas %d, want 1", got.MinReplicas)
	}
}
