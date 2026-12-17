package assigner

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
)

// TestStartOverLostAckRestartsQuarantine: a start-over publish (after a
// history regression) that commits with its acknowledgement lost must still
// restart the quarantine at (or after) the commit, as a successful one does
// (design fix 14). The reload that follows clears the regression, so only
// the publish_id it left tells the commit happened.
func TestStartOverLostAckRestartsQuarantine(t *testing.T) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	r.quarantineFrom = r.s.now().Add(-time.Hour)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g1 := decodeLast(t, w)
	w.tasks = []store.Task{leasedTask("a", g1.Generation+20, 0), leasedTask("b", g1.Generation, 0)}
	clock := r.s.now()
	r.s.now = func() time.Time { return clock }
	publish := w.m.PublishLeasedAssignmentFunc
	w.m.PublishLeasedAssignmentFunc = func(ctx context.Context, l store.Lease, a *sharedv1.Assignment, h int, f store.Fencing) (store.AssignmentMeta, error) {
		clock = clock.Add(time.Minute)
		if _, err := publish(ctx, l, a, h, f); err != nil {
			return store.AssignmentMeta{}, err
		}
		return store.AssignmentMeta{}, errTest // committed, acknowledgement lost
	}
	commit := clock.Add(time.Minute)
	if err := r.step(t.Context(), trigPoll); err != nil {
		t.Fatal(err)
	}
	if !decodeLast(t, w).Leased || w.latest.GetPublishId() == "" {
		t.Fatal("the start-over was not stored")
	}
	w.m.PublishLeasedAssignmentFunc = publish
	if err := r.step(t.Context(), trigPoll); err != nil {
		t.Fatal(err)
	}
	if r.quarantineFrom.Before(commit) || r.quarantineCause != metrics.QuarantineStartOver {
		t.Errorf("start-over committed (ack lost) but the quarantine runs from %v (%s), want from its commit %v (start_over)",
			r.quarantineFrom, r.quarantineCause, commit)
	}
}

// TestStartOverNotCommittedIsRetried: a start-over that failed without
// committing leaves the regression in place, so the next step publishes the
// start-over again (and that commit restarts the quarantine).
func TestStartOverNotCommittedIsRetried(t *testing.T) {
	w, fencings := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	r.quarantineFrom = r.s.now().Add(-time.Hour)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g1 := decodeLast(t, w)
	w.tasks = []store.Task{leasedTask("a", g1.Generation+20, 0), leasedTask("b", g1.Generation, 0)}
	w.pubErr = errTest
	if err := r.step(t.Context(), trigPoll); err != nil {
		t.Fatal(err)
	}
	w.pubErr = nil
	before := r.s.now()
	if err := r.step(t.Context(), trigPoll); err != nil {
		t.Fatal(err)
	}
	if f := (*fencings)[len(*fencings)-1]; !f.FenceAll {
		t.Errorf("retry fencing = %+v, want the start-over (FenceAll)", f)
	}
	if r.quarantineCause != metrics.QuarantineStartOver || r.quarantineFrom.Before(before) {
		t.Errorf("quarantine %s from %v, want start_over from the retry's commit", r.quarantineCause, r.quarantineFrom)
	}
}

// TestResumedQuarantineLogsResumed: the entry log of a resumed quarantine
// says resumed=true, and its gauges count from the predecessor's start.
func TestResumedQuarantineLogsResumed(t *testing.T) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	logs := &logRecorder{}
	r.s.deps.Logger = slog.New(logs)
	from := r.s.now().Add(-time.Second)
	r.resumeQuarantine(resumeState{epoch: r.lease.Epoch, quarantineFrom: from, quarantineCause: metrics.QuarantineTakeover},
		store.Lease{Holder: r.s.holder, Epoch: r.lease.Epoch})
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	in := logs.find(slog.LevelInfo, "leader quarantined")
	if len(in) != 1 || in[0]["resumed"] != true || in[0]["extended"] != false {
		t.Errorf("entry logs = %v, want one with resumed=true extended=false", in)
	}
	if got := r.status.quarantineSince; !got.Equal(from) {
		t.Errorf("quarantined since %v, want the predecessor's start %v", got, from)
	}
}

// TestResumeRefusedWhenTheStoreIsBehind: a database restored during the
// lease gap can give the re-take the same epoch. The new runner must then
// not trust the resumed clock: when the store's latest is below what the
// previous runner held, or has its number with other content, it starts a
// fresh (regression) quarantine and keeps the generation floor. A store
// that is not behind keeps the resume.
func TestResumeRefusedWhenTheStoreIsBehind(t *testing.T) {
	tests := []struct {
		name   string
		store  func(w *world)
		resume bool
	}{
		{"store as the predecessor left it", func(*world) {}, true},
		{"store restored to an older generation", func(w *world) { w.latest = w.published[0] }, false},
		{"store restored to nothing", func(w *world) { w.latest = nil }, false},
		{"same number, other content", func(w *world) {
			other := proto.Clone(w.latest).(*sharedv1.Assignment)
			other.PublishId = "restored"
			w.latest = other
		}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w, _ := leasedWorld()
			w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0), leasedTask("c", 0, 0)}
			old := newTestRunner(t, w, leasedSpec())
			old.quarantineFrom = old.s.now().Add(-time.Hour)
			if err := old.step(t.Context(), trigMembership); err != nil { // bootstrap
				t.Fatal(err)
			}
			w.tasks = w.tasks[1:] // a is gone: its ranges move, a second generation
			if err := old.step(t.Context(), trigMembership); err != nil {
				t.Fatal(err)
			}
			if len(w.published) < 2 {
				t.Fatalf("published %d generations, want 2", len(w.published))
			}
			held := old.prev.Generation
			prior := resumeStateOf(old)

			tc.store(w)
			r := newRunner(old.s, old.currentJob(), store.Lease{Holder: old.s.holder, Epoch: prior.epoch}, time.Now(), func() {})
			r.leadSince = r.leadSince.Add(-time.Hour)
			r.resumeQuarantine(prior, store.Lease{Holder: old.s.holder, Epoch: prior.epoch})
			start := r.s.now()
			if err := r.step(t.Context(), trigMembership); err != nil {
				t.Fatal(err)
			}
			resumed := r.quarantineFrom.Equal(prior.quarantineFrom)
			if resumed != tc.resume {
				t.Errorf("quarantine resumed = %v (from %v, cause %s), want %v", resumed, r.quarantineFrom, r.quarantineCause, tc.resume)
			}
			if !tc.resume && (r.quarantineFrom.Before(start) || r.quarantineCause == metrics.QuarantineTakeover) {
				t.Errorf("refused resume: quarantine %s from %v, want a fresh one from %v", r.quarantineCause, r.quarantineFrom, start)
			}
			if r.highWater < held {
				t.Errorf("generation floor %d, want at least the predecessor's %d", r.highWater, held)
			}
			if !tc.resume {
				if last := decodeLast(t, w); last.Generation <= held {
					t.Errorf("republished at %d, want above the predecessor's %d", last.Generation, held)
				}
			}
		})
	}
}

// TestFlappingWarnRateLimited: the flapping WARN fires when a job starts
// flapping, then at most once per window while it goes on; the recent-loss
// count it is based on is the gauge alerts read.
func TestFlappingWarnRateLimited(t *testing.T) {
	svc, err := New(Deps{Store: &MockStore{}, Config: shortLeaseConfig(time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	s := svc.(*service)
	logs := &logRecorder{}
	s.deps.Logger = slog.New(logs)
	clock := time.Unix(1_800_000_000, 0)
	s.now = func() time.Time { return clock }
	window := flapWindowTTLs * s.knobs.leaseTTL
	warns := func() int { return len(logs.find(slog.LevelWarn, "flapping")) }

	for i := range 6 { // a loss every second: flapping from the second on
		s.noteLeaseLoss(t.Context(), "job-r", "default/rate", metrics.LeaseLossTaken)
		if i < 5 {
			clock = clock.Add(time.Second)
		}
	}
	if n := warns(); n != 1 {
		t.Errorf("flapping warnings after 6 losses within the window = %d, want 1", n)
	}
	clock = clock.Add(window - 4*time.Second) // still flapping, a window after the warning
	s.noteLeaseLoss(t.Context(), "job-r", "default/rate", metrics.LeaseLossTaken)
	if n := warns(); n != 2 {
		t.Errorf("flapping warnings a window later = %d, want 2", n)
	}
}

// uncertainStartOver drives r to a start-over (a task reports a generation
// far above the history) whose publish commits but loses its
// acknowledgement, on a clock that moves a minute during the publish. It
// returns the commit time and the clock's setter.
func uncertainStartOver(t *testing.T, w *world, r *runner) (commit time.Time, clock *time.Time) {
	t.Helper()
	r.quarantineFrom = r.s.now().Add(-time.Hour)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	g1 := decodeLast(t, w)
	w.tasks = []store.Task{leasedTask("a", g1.Generation+20, 0), leasedTask("b", g1.Generation, 0)}
	now := r.s.now()
	clock = &now
	r.s.now = func() time.Time { return *clock }
	publish := w.m.PublishLeasedAssignmentFunc
	w.m.PublishLeasedAssignmentFunc = func(ctx context.Context, l store.Lease, a *sharedv1.Assignment, h int, f store.Fencing) (store.AssignmentMeta, error) {
		*clock = clock.Add(time.Minute)
		if _, err := publish(ctx, l, a, h, f); err != nil {
			return store.AssignmentMeta{}, err
		}
		return store.AssignmentMeta{}, errTest // committed, acknowledgement lost
	}
	commit = clock.Add(time.Minute)
	if err := r.step(t.Context(), trigPoll); err != nil {
		t.Fatal(err)
	}
	w.m.PublishLeasedAssignmentFunc = publish
	return commit, clock
}

// TestResumeAfterUncertainStartOver (the re-review's probe): the runner
// loses its lease before the reload that would have restarted the
// quarantine, and this replica takes the lease back under the same epoch.
// The resumed quarantine must still run from (at least) the commit.
func TestResumeAfterUncertainStartOver(t *testing.T) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	commit, clock := uncertainStartOver(t, w, r)
	// The runner loses its lease before its next step (no reload).
	prior := resumeStateOf(r)
	l := store.Lease{Holder: r.s.holder, Epoch: prior.epoch}
	r2 := newRunner(r.s, r.currentJob(), l, *clock, func() {})
	r2.leadSince = r2.leadSince.Add(-time.Hour)
	r2.resumeQuarantine(prior, l)
	*clock = clock.Add(time.Second)
	if err := r2.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if r2.quarantineFrom.Before(commit) || r2.quarantineCause != metrics.QuarantineStartOver {
		t.Errorf("resumed quarantine runs from %v (%s), before the unacknowledged start-over's commit %v",
			r2.quarantineFrom, r2.quarantineCause, commit)
	}
}

// TestTakeoverAfterUncertainStartOver: another replica leads between the
// uncertain start-over and the reload (an epoch change), so the reload finds
// that leader's latest, not the start-over. Whether it committed cannot be
// told from the latest, so the quarantine restarts anyway.
func TestTakeoverAfterUncertainStartOver(t *testing.T) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	commit, clock := uncertainStartOver(t, w, r)
	// Another leader publishes above the start-over; this replica's lease
	// comes back under a new epoch (keepLease hands the loop a takeover).
	other := proto.Clone(w.latest).(*sharedv1.Assignment)
	other.Generation++
	other.PublishId = "another-leader"
	w.latest = other
	w.tasks = []store.Task{leasedTask("a", other.Generation, 0), leasedTask("b", other.Generation, 0)}
	*clock = clock.Add(time.Second)
	r.forgetForTakeover()
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if r.quarantineFrom.Before(commit) || r.quarantineCause != metrics.QuarantineStartOver {
		t.Errorf("after a takeover, the uncertain start-over's quarantine runs from %v (%s), before its possible commit %v",
			r.quarantineFrom, r.quarantineCause, commit)
	}
}
