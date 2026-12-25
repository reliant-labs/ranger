package assigner

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/internal/metrics"
)

// minTasksRunner is a runner of a job with min_tasks min and a 30s timeout,
// on a clock the test advances.
func minTasksRunner(t *testing.T, w *world, spec *jobsv1.JobSpec, min uint32) (*runner, *time.Time) {
	t.Helper()
	spec.MinTasks, spec.MinTasksTimeout = min, durationpb.New(30*time.Second)
	r := newTestRunner(t, w, spec)
	clock := time.Now()
	r.s.now = func() time.Time { return clock }
	// The leader quarantine of a LEASED job is not what is tested here.
	r.quarantineFrom = clock.Add(-time.Hour)
	return r, &clock
}

func stepNow(t *testing.T, r *runner, trig trigger) {
	t.Helper()
	r.recheckIn = 0
	if err := r.step(t.Context(), trig); err != nil {
		t.Fatal(err)
	}
}

func TestMinTasksHoldsTheFirstAssignment(t *testing.T) {
	w := newWorld()
	w.setTasks(task("a", time.Second))
	r, clock := minTasksRunner(t, w, &jobsv1.JobSpec{}, 3)

	stepNow(t, r, trigMembership)
	if w.lastPublished() != nil {
		t.Fatal("published with 1 of 3 tasks")
	}
	if r.status.stepOutcome != metrics.StepAwaitingMin || r.recheckIn != 30*time.Second {
		t.Errorf("outcome %q, recheck in %s; want awaiting, 30s", r.status.stepOutcome, r.recheckIn)
	}
	if rep := r.report(); rep.AwaitingHave != 1 || rep.AwaitingLeft != 30*time.Second {
		t.Errorf("report = %d tasks, %s left; want 1, 30s", rep.AwaitingHave, rep.AwaitingLeft)
	}

	// No trigger gets past the wait, and the deadline does not move.
	*clock = clock.Add(10 * time.Second)
	w.setTasks(task("a", time.Second), task("b", time.Second))
	for _, trig := range []trigger{trigMembership, trigPoll, trigRebalance, trigRequested} {
		stepNow(t, r, trig)
	}
	if w.lastPublished() != nil {
		t.Fatal("published with 2 of 3 tasks")
	}
	if rep := r.report(); rep.AwaitingHave != 2 || rep.AwaitingLeft != 20*time.Second {
		t.Errorf("report = %d tasks, %s left; want 2, 20s", rep.AwaitingHave, rep.AwaitingLeft)
	}

	w.setTasks(task("a", time.Second), task("b", time.Second), task("c", time.Second))
	stepNow(t, r, trigMembership)
	if got := ownerSet(decodeLast(t, w)); len(got) != 3 {
		t.Errorf("first assignment owners = %v, want all 3 tasks", got)
	}
	if rep := r.report(); rep.AwaitingLeft != 0 {
		t.Errorf("still reports a wait: %s", rep.AwaitingLeft)
	}
}

// Tasks leaving and coming back, even all of them, do not restart the clock.
func TestMinTasksTimeoutIsNotRestartedByFlappingTasks(t *testing.T) {
	timeouts := counter(t, "ranger_assigner_min_tasks_timeouts")
	before := timeouts("default/kv", "")
	w := newWorld()
	w.setTasks(task("a", time.Second))
	r, clock := minTasksRunner(t, w, &jobsv1.JobSpec{}, 3)
	stepNow(t, r, trigMembership)

	for i := range 5 {
		*clock = clock.Add(5 * time.Second)
		if i%2 == 0 {
			w.setTasks() // crashed
		} else {
			restarted := task("a", time.Second)
			restarted.Incarnation = "again"
			w.setTasks(restarted)
		}
		stepNow(t, r, trigMembership)
	}
	if w.lastPublished() != nil {
		t.Fatal("published before the timeout")
	}
	*clock = clock.Add(5 * time.Second) // 30s after the first task
	w.setTasks(task("a", time.Second))
	stepNow(t, r, trigMembership)
	if got := ownerSet(decodeLast(t, w)); len(got) != 1 {
		t.Errorf("owners at the timeout = %v, want the 1 task there", got)
	}
	if got := timeouts("default/kv", "") - before; got != 1 {
		t.Errorf("timeouts counted = %d, want 1", got)
	}
}

// A job that has an assignment is never held, however few tasks it has left.
func TestMinTasksNeverStallsAnAssignedJob(t *testing.T) {
	w := newWorld()
	w.setTasks(task("a", time.Second), task("b", time.Second), task("c", time.Second))
	r, clock := minTasksRunner(t, w, &jobsv1.JobSpec{}, 3)
	stepNow(t, r, trigMembership)
	if w.lastPublished() == nil {
		t.Fatal("not published with min_tasks tasks")
	}

	*clock = clock.Add(time.Minute)
	w.setTasks(task("a", time.Second))
	stepNow(t, r, trigMembership)
	if got := ownerSet(decodeLast(t, w)); len(got) != 1 {
		t.Errorf("owners = %v, want the 1 task left", got)
	}

	// Nor is it by the leader that takes it over.
	next := newTestRunner(t, w, &jobsv1.JobSpec{MinTasks: 3})
	w.setTasks(task("d", time.Second))
	stepNow(t, next, trigMembership)
	if got := ownerSet(decodeLast(t, w)); got["d"] == 0 {
		t.Errorf("new leader's owners = %v, want d", got)
	}
}

// A leader that takes over during the wait starts its own clock, both as a new
// runner and as one whose lease came back under a new epoch.
func TestMinTasksLeaderTakeoverRestartsTheClock(t *testing.T) {
	w := newWorld()
	w.setTasks(task("a", time.Second))
	first, clock := minTasksRunner(t, w, &jobsv1.JobSpec{}, 2)
	stepNow(t, first, trigMembership)

	*clock = clock.Add(25 * time.Second)
	second, secondClock := minTasksRunner(t, w, &jobsv1.JobSpec{}, 2)
	*secondClock = *clock
	stepNow(t, second, trigMembership)
	if w.lastPublished() != nil {
		t.Fatal("published by the new leader before the count or its timeout")
	}
	if rep := second.report(); rep.AwaitingLeft != 30*time.Second {
		t.Errorf("new leader waits %s more, want 30s", rep.AwaitingLeft)
	}

	*secondClock = secondClock.Add(10 * time.Second)
	second.forgetForTakeover()
	stepNow(t, second, trigMembership)
	if rep := second.report(); rep.AwaitingLeft != 30*time.Second {
		t.Errorf("after a new epoch it waits %s more, want 30s", rep.AwaitingLeft)
	}

	*secondClock = secondClock.Add(30 * time.Second)
	stepNow(t, second, trigMembership)
	if w.lastPublished() == nil {
		t.Fatal("not published at the new leader's timeout")
	}
}

// A replica that loses its lease and takes it back under the same epoch keeps
// the clock: no other leader ran, and a starved control plane that did this
// repeatedly must not hold the job forever.
func TestMinTasksClockSurvivesAResumedLease(t *testing.T) {
	w := newWorld()
	w.setTasks(task("a", time.Second))
	first, clock := minTasksRunner(t, w, &jobsv1.JobSpec{}, 2)
	stepNow(t, first, trigMembership)
	prior := resumeStateOf(first)

	*clock = clock.Add(25 * time.Second)
	second, secondClock := minTasksRunner(t, w, &jobsv1.JobSpec{}, 2)
	*secondClock = *clock
	l := second.currentLease()
	l.Holder = second.s.holder
	second.resumeQuarantine(prior, l)
	stepNow(t, second, trigMembership)
	if rep := second.report(); rep.AwaitingLeft != 5*time.Second {
		t.Errorf("resumed runner waits %s more, want 5s", rep.AwaitingLeft)
	}
}

func TestMinTasksHoldsALeasedBootstrap(t *testing.T) {
	w, _ := leasedWorld()
	w.setTasks(leasedTask("a", 0, 0))
	r, _ := minTasksRunner(t, w, leasedSpec(), 2)
	stepNow(t, r, trigMembership)
	if w.lastPublished() != nil {
		t.Fatal("published with 1 of 2 tasks")
	}
	w.setTasks(leasedTask("a", 0, 0), leasedTask("b", 0, 0))
	stepNow(t, r, trigMembership)
	if got := ownerSet(decodeLast(t, w)); len(got) != 2 {
		t.Errorf("owners = %v, want both", got)
	}
}

// A wait that ran out is counted once, however many steps it then takes to
// publish.
func TestMinTasksTimeoutIsCountedOnce(t *testing.T) {
	timeouts := counter(t, "ranger_assigner_min_tasks_timeouts")
	before := timeouts("default/kv", "")
	w := newWorld()
	w.setTasks(task("a", time.Second))
	r, clock := minTasksRunner(t, w, &jobsv1.JobSpec{}, 2)
	stepNow(t, r, trigMembership)

	*clock = clock.Add(30 * time.Second)
	w.pubErr = errTest
	for range 3 {
		stepNow(t, r, trigRebalance)
	}
	w.pubErr = nil
	stepNow(t, r, trigRebalance)
	if w.lastPublished() == nil {
		t.Fatal("not published once publishing works")
	}
	if got := timeouts("default/kv", "") - before; got != 1 {
		t.Errorf("timeouts counted = %d, want 1", got)
	}
}
