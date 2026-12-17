package assigner

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// logRecorder is a slog handler keeping every record, for tests that assert
// what was logged.
type logRecorder struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (l *logRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (l *logRecorder) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	l.recs = append(l.recs, r.Clone())
	l.mu.Unlock()
	return nil
}
func (l *logRecorder) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *logRecorder) WithGroup(string) slog.Handler      { return l }

// find returns the attributes of every record at level whose message
// contains msg.
func (l *logRecorder) find(level slog.Level, msg string) []map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for _, r := range l.recs {
		if r.Level != level || !strings.Contains(r.Message, msg) {
			continue
		}
		attrs := map[string]any{}
		r.Attrs(func(a slog.Attr) bool {
			attrs[a.Key] = a.Value.Any()
			return true
		})
		out = append(out, attrs)
	}
	return out
}

var errTest = errors.New("test failure")

var (
	assignerMetricsOnce sync.Once
	assignerReader      *sdkmetric.ManualReader
)

// counter returns a func reading the sum of the named counter's series for
// job and reason. The reader is installed once per process on the global
// meter provider, which the metrics package's instruments delegate to.
func counter(t *testing.T, name string) func(job, reason string) int64 {
	t.Helper()
	assignerMetricsOnce.Do(func() {
		assignerReader = sdkmetric.NewManualReader()
		otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(assignerReader)))
	})
	return func(job, reason string) int64 {
		var rm metricdata.ResourceMetrics
		if err := assignerReader.Collect(context.Background(), &rm); err != nil {
			t.Fatal(err)
		}
		var sum int64
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				d, ok := m.Data.(metricdata.Sum[int64])
				if !ok || m.Name != name {
					continue
				}
				for _, dp := range d.DataPoints {
					j, _ := dp.Attributes.Value("job")
					r, _ := dp.Attributes.Value("reason")
					if j.AsString() == job && r.AsString() == reason {
						sum += dp.Value
					}
				}
			}
		}
		return sum
	}
}

// TestQuarantineVisibleOnEntryAndExit: a LEASED leader's takeover quarantine
// is counted and logged when its first step sees it, shown in the report its
// lease renewals carry, and logged with its duration when it ends; a
// regression restarts it under its own reason.
func TestQuarantineVisibleOnEntryAndExit(t *testing.T) {
	entries := counter(t, "ranger_assigner_quarantine_entries")
	skipped := counter(t, "ranger_assigner_steps_skipped")
	takeovers, regressions := entries("default/kv", metrics.QuarantineTakeover), entries("default/kv", metrics.QuarantineRegression)
	quarantinedSteps := skipped("default/kv", metrics.StepQuarantined)

	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	logs := &logRecorder{}
	r.s.deps.Logger = slog.New(logs)
	clock := r.s.now()
	r.s.now = func() time.Time { return clock }
	r.restartQuarantine(metrics.QuarantineTakeover) // as newRunner does: it just took the job
	st := mustSettings(t, r)

	// The bootstrap publishes every replica PENDING; the quarantine starts.
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if got := entries("default/kv", metrics.QuarantineTakeover) - takeovers; got != 1 {
		t.Errorf("takeover entries = %d, want 1", got)
	}
	in := logs.find(slog.LevelInfo, "leader quarantined")
	if len(in) != 1 || in[0]["reason"] != metrics.QuarantineTakeover || in[0]["epoch"] != uint64(1) {
		t.Fatalf("entry logs = %v", in)
	}
	if rep := r.report(); rep.QuarantineReason != metrics.QuarantineTakeover || rep.QuarantineLeft <= 0 || rep.StepOutcome != metrics.StepPublished {
		t.Errorf("report = %+v", rep)
	}

	// While quarantined the handoff check promotes nothing: a skipped step.
	clock = clock.Add(st.LeaseDuration / 2)
	if err := r.step(t.Context(), trigHandoff); err != nil {
		t.Fatal(err)
	}
	if got := skipped("default/kv", metrics.StepQuarantined) - quarantinedSteps; got != 1 {
		t.Errorf("quarantined steps = %d, want 1", got)
	}
	if rep := r.report(); rep.StepOutcome != metrics.StepQuarantined || rep.ProgressAge != st.LeaseDuration/2 {
		t.Errorf("report while held = %+v, want outcome quarantined and progress age %v", rep, st.LeaseDuration/2)
	}
	if n := len(logs.find(slog.LevelInfo, "leader quarantined")); n != 1 {
		t.Errorf("a step within the same quarantine logged another entry (%d)", n)
	}

	// The quarantine ends: logged with its duration, and the promotion is
	// published.
	clock = clock.Add(st.LeaseGap * 2)
	if err := r.step(t.Context(), trigHandoff); err != nil {
		t.Fatal(err)
	}
	out := logs.find(slog.LevelInfo, "leader quarantine ended")
	if len(out) != 1 || out[0]["reason"] != metrics.QuarantineTakeover {
		t.Fatalf("exit logs = %v", out)
	}
	if d, _ := out[0]["duration"].(time.Duration); d < st.LeaseDuration {
		t.Errorf("logged duration %v, want at least the lease (%v)", d, st.LeaseDuration)
	}
	if rep := r.report(); rep.QuarantineLeft != 0 || rep.QuarantineReason != "" || rep.StepOutcome != metrics.StepPublished || rep.ProgressAge != 0 {
		t.Errorf("report after = %+v", rep)
	}
	for id, sts := range states(decodeLast(t, w)) {
		if !allIn(sts, keyspace.StateActive) {
			t.Errorf("after the quarantine %s is %v, want ACTIVE", id, sts)
		}
	}

	// A task reporting a generation above the history: a regression
	// quarantine, under its own reason.
	w.tasks = []store.Task{leasedTask("a", 99, 0), leasedTask("b", 0, 0)}
	if err := r.step(t.Context(), trigPoll); err != nil {
		t.Fatal(err)
	}
	if got := entries("default/kv", metrics.QuarantineRegression) - regressions; got != 1 {
		t.Errorf("regression entries = %d, want 1", got)
	}
	if in := logs.find(slog.LevelInfo, "leader quarantined"); len(in) < 2 || in[1]["reason"] != metrics.QuarantineRegression {
		t.Errorf("entry logs = %v, want a regression entry", in)
	}
}

// TestStepOutcomes: a step that decides moves the progress origin; one that
// cannot (here: the load source fails a load-driven rebalance) is a skipped
// step and leaves it.
func TestStepOutcomes(t *testing.T) {
	skipped := counter(t, "ranger_assigner_steps_skipped")
	before := skipped("default/kv", metrics.StepLoadSource)
	w, r := bootstrapped(t)
	clock := r.s.now()
	r.s.now = func() time.Time { return clock }
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if rep := r.report(); rep.StepOutcome != metrics.StepUnchanged || rep.ProgressAge != 0 {
		t.Fatalf("unchanged step: report = %+v", rep)
	}
	w.loadErr = errTest
	clock = clock.Add(time.Minute)
	if err := r.step(t.Context(), trigRebalance); err != nil {
		t.Fatal(err)
	}
	if rep := r.report(); rep.StepOutcome != metrics.StepLoadSource || rep.ProgressAge != time.Minute || rep.StepAge != 0 {
		t.Errorf("load source failure: report = %+v", rep)
	}
	if got := skipped("default/kv", metrics.StepLoadSource) - before; got != 1 {
		t.Errorf("load_source_error skips = %d, want 1", got)
	}
}

// TestStepCutByLeaseDeadline: a step whose lease-bounded context expired is
// recorded as lease_deadline, whatever it ran into, so a starved leader
// shows as such rather than as a store error.
func TestStepCutByLeaseDeadline(t *testing.T) {
	_, r := bootstrapped(t)
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	r.lastFP = "" // make it list tasks again
	r.s.deps.Store.(*MockStore).ListTasksFunc = func(ctx context.Context, _ string) ([]store.Task, error) {
		return nil, ctx.Err()
	}
	_ = r.step(ctx, trigMembership)
	if rep := r.report(); rep.StepOutcome != metrics.StepDeadline {
		t.Errorf("outcome = %q, want %q", rep.StepOutcome, metrics.StepDeadline)
	}
}

// TestStallWarnedOnceAndCleared: the lease goroutine's check warns once
// when the loop has gone stallAfter without a decision, and says so when it
// decides again.
func TestStallWarnedOnceAndCleared(t *testing.T) {
	_, r := bootstrapped(t)
	logs := &logRecorder{}
	log := slog.New(logs)
	clock := r.s.now()
	r.s.now = func() time.Time { return clock }
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	r.checkStall(t.Context(), log)
	clock = clock.Add(stallFloor + time.Second)
	r.checkStall(t.Context(), log)
	r.checkStall(t.Context(), log)
	if n := len(logs.find(slog.LevelWarn, "job stalled")); n != 1 {
		t.Errorf("stall warnings = %d, want 1", n)
	}
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	r.checkStall(t.Context(), log)
	if n := len(logs.find(slog.LevelInfo, "job progressing again")); n != 1 {
		t.Errorf("recovery logs = %d, want 1", n)
	}
}

// TestLeaseLossFlapping: a job whose lease is lost twice within the flap
// window is warned about as flapping; losses further apart are not.
func TestLeaseLossFlapping(t *testing.T) {
	losses := counter(t, "ranger_assigner_lease_losses")
	before := losses("default/flap", metrics.LeaseLossTaken)
	svc, err := New(Deps{Store: &MockStore{}, Config: config.DefaultsRangerConfig()})
	if err != nil {
		t.Fatal(err)
	}
	s := svc.(*service)
	logs := &logRecorder{}
	s.deps.Logger = slog.New(logs)
	clock := time.Unix(1_800_000_000, 0)
	s.now = func() time.Time { return clock }
	window := flapWindowTTLs * s.knobs.leaseTTL

	s.noteLeaseLoss(t.Context(), "job-f", "default/flap", metrics.LeaseLossTaken)
	clock = clock.Add(window + time.Second)
	s.noteLeaseLoss(t.Context(), "job-f", "default/flap", metrics.LeaseLossTaken)
	if n := len(logs.find(slog.LevelWarn, "flapping")); n != 0 {
		t.Fatalf("losses %v apart warned as flapping", window+time.Second)
	}
	clock = clock.Add(window / 2)
	s.noteLeaseLoss(t.Context(), "job-f", "default/flap", metrics.LeaseLossTaken)
	warn := logs.find(slog.LevelWarn, "flapping")
	if len(warn) != 1 || warn[0]["losses"] != int64(2) || warn[0]["job"] != "default/flap" {
		t.Fatalf("flapping warnings = %v", warn)
	}
	if got := losses("default/flap", metrics.LeaseLossTaken) - before; got != 3 {
		t.Errorf("lease losses = %d, want 3", got)
	}
	// The history is bounded, and pruned for a job that is gone.
	for range 3 * maxLossHistory {
		s.noteLeaseLoss(t.Context(), "job-f", "default/flap", metrics.LeaseLossTaken)
	}
	if n := len(s.losses["job-f"]); n != maxLossHistory {
		t.Errorf("loss history holds %d, want %d", n, maxLossHistory)
	}
	s.forgetLosses(map[string]bool{})
	if len(s.losses) != 0 {
		t.Errorf("losses of a deleted job kept: %v", s.losses)
	}
}

// TestRepeatedLeaseLossFlapsAndQuarantines drives the whole assigner through
// the issue #31 scenario: renewals keep finding the lease taken and the
// sweep takes it back. The losses, the takeover quarantine and the flapping
// warning must all show.
func TestRepeatedLeaseLossFlapsAndQuarantines(t *testing.T) {
	losses := counter(t, "ranger_assigner_lease_losses")
	entries := counter(t, "ranger_assigner_quarantine_entries")
	lostBefore := losses("default/kv", metrics.LeaseLossTaken)
	takeoversBefore := entries("default/kv", metrics.QuarantineTakeover)

	lw := newLeaderWorld()
	lw.setJobs(testJob(leasedSpec()))
	lw.m.PublishLeasedAssignmentFunc = func(_ context.Context, _ store.Lease, a *sharedv1.Assignment, _ int, _ store.Fencing) (store.AssignmentMeta, error) {
		lw.mu.Lock()
		defer lw.mu.Unlock()
		lw.latest = a
		return store.AssignmentMeta{Generation: a.Generation}, nil
	}
	// The sweep always takes the lease back; every 15th renewal (each
	// runner gets past its first step) finds it taken.
	var renewals atomic.Int64
	lw.m.RenewLeaseFunc = func(_ context.Context, jobID, holder string, _ time.Duration, _ store.LeaderReport) (store.Lease, bool, error) {
		if renewals.Add(1)%15 == 0 {
			return store.Lease{JobID: jobID, Holder: "someone-else", Epoch: 8}, false, nil
		}
		return store.Lease{JobID: jobID, Holder: holder, Epoch: 7}, true, nil
	}
	logs := &logRecorder{}
	_, _ = runAssignerWith(t, lw, shortLeaseConfig(60*time.Millisecond), func(s *service) { s.deps.Logger = slog.New(logs) })
	eventually(t, "a flapping warning", func() bool { return len(logs.find(slog.LevelWarn, "flapping")) > 0 })
	// Each re-take is under the same epoch (no one else led), so the new
	// runner resumes its predecessor's quarantine: one takeover entry, not
	// one per re-take.
	eventually(t, "a takeover quarantine", func() bool {
		return entries("default/kv", metrics.QuarantineTakeover)-takeoversBefore >= 1
	})
	if got := losses("default/kv", metrics.LeaseLossTaken) - lostBefore; got < 2 {
		t.Errorf("lease losses (taken) = %d, want at least 2", got)
	}
}

// TestTombstoneReadFailureQuarantinesOnlyUntilRead: a failed tombstone read
// keeps the runner quarantined and is retried; the successful retry (no
// tombstone) ends that quarantine. It used to last the longest gap any job
// can have, which froze the job's handoffs (issue #31).
func TestTombstoneReadFailureQuarantinesOnlyUntilRead(t *testing.T) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	fail := true
	w.m.LeaseTombstoneFunc = func(context.Context, string, string) (time.Duration, error) {
		if fail {
			return 0, errTest
		}
		return 0, nil
	}
	r := newTestRunner(t, w, leasedSpec())
	r.quarantineFrom = r.s.now().Add(-time.Hour) // its own quarantine is over
	st := mustSettings(t, r)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if q, left := r.quarantined(st); !q || left > tombstoneRetry {
		t.Errorf("after a failed read quarantined = %v for %v, want true until the retry (%v)", q, left, tombstoneRetry)
	}
	if r.handoffIn <= 0 || r.handoffIn > tombstoneRetry+ttlGrace {
		t.Errorf("retry armed in %v, want within %v", r.handoffIn, tombstoneRetry+ttlGrace)
	}
	for id, sts := range states(decodeLast(t, w)) {
		if !allIn(sts, keyspace.StatePending) {
			t.Errorf("with the tombstone unknown %s is %v, want PENDING", id, sts)
		}
	}
	fail = false
	if err := r.step(t.Context(), trigHandoff); err != nil {
		t.Fatal(err)
	}
	if q, _ := r.quarantined(st); q {
		t.Error("still quarantined after the tombstone was read")
	}
	for id, sts := range states(decodeLast(t, w)) {
		if !allIn(sts, keyspace.StateActive) {
			t.Errorf("after the read %s is %v, want ACTIVE", id, sts)
		}
	}
}

// TestRetakeUnderTheSameEpochResumesQuarantine: a runner that takes its
// job's lease back under the epoch its predecessor on this replica lost
// keeps the predecessor's quarantine clock; under another epoch (someone
// else led) it starts a new quarantine.
func TestRetakeUnderTheSameEpochResumesQuarantine(t *testing.T) {
	svc, err := New(Deps{Store: &MockStore{}, Config: config.DefaultsRangerConfig()})
	if err != nil {
		t.Fatal(err)
	}
	s := svc.(*service)
	long := time.Now().Add(-time.Hour)
	prior := resumeState{epoch: 3, quarantineFrom: long, quarantineCause: metrics.QuarantineStartOver}
	tests := []struct {
		name   string
		lease  store.Lease
		resume bool
	}{
		{"same holder and epoch", store.Lease{Holder: s.holder, Epoch: 3}, true},
		{"another leader in between", store.Lease{Holder: s.holder, Epoch: 4}, false},
		{"another holder", store.Lease{Holder: "someone-else", Epoch: 3}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := newRunner(s, testJob(leasedSpec()), tc.lease, time.Now(), func() {})
			r.resumeQuarantine(prior, tc.lease)
			if got := r.quarantineFrom.Equal(long); got != tc.resume {
				t.Errorf("quarantine resumed = %v, want %v", got, tc.resume)
			}
			if tc.resume && r.quarantineCause != metrics.QuarantineStartOver {
				t.Errorf("cause = %q, want the predecessor's", r.quarantineCause)
			}
			if r.quarantineResumed != tc.resume {
				t.Errorf("marked resumed = %v, want %v (the entry log says so)", r.quarantineResumed, tc.resume)
			}
		})
	}
}

// TestResumeNeedsAQuarantineClock: a predecessor with no quarantine clock
// (zero) resumes nothing; the runner keeps its own takeover quarantine.
func TestResumeNeedsAQuarantineClock(t *testing.T) {
	svc, err := New(Deps{Store: &MockStore{}, Config: config.DefaultsRangerConfig()})
	if err != nil {
		t.Fatal(err)
	}
	s := svc.(*service)
	l := store.Lease{Holder: s.holder, Epoch: 3}
	r := newRunner(s, testJob(leasedSpec()), l, time.Now(), func() {})
	own := r.quarantineFrom
	r.resumeQuarantine(resumeState{epoch: 3, quarantineCause: metrics.QuarantineStartOver}, l)
	if r.quarantineResumed || !r.quarantineFrom.Equal(own) || r.quarantineCause != metrics.QuarantineTakeover || r.resumeCheck != nil {
		t.Errorf("resumed a zero clock: from %v cause %s resumed %v", r.quarantineFrom, r.quarantineCause, r.quarantineResumed)
	}
}

// TestQuarantineEndLogsItsRealDuration: a quarantine whose end is observed
// late (or by a step after the reason changed) logs how long it lasted up to
// its known end, never a negative or inflated duration.
func TestQuarantineEndLogsItsRealDuration(t *testing.T) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0)}
	left := time.Hour
	w.m.LeaseTombstoneFunc = func(context.Context, string, string) (time.Duration, error) { return left, nil }
	r := newTestRunner(t, w, leasedSpec())
	logs := &logRecorder{}
	r.s.deps.Logger = slog.New(logs)
	clock := r.s.now()
	r.s.now = func() time.Time { return clock }
	r.quarantineFrom = clock.Add(-time.Hour) // its own quarantine ended long ago
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	if in := logs.find(slog.LevelInfo, "leader quarantined"); len(in) != 1 || in[0]["reason"] != metrics.QuarantineTombstone {
		t.Fatalf("entry logs = %v", in)
	}
	clock = clock.Add(3 * time.Hour) // observed long after the tombstone's end
	if err := r.step(t.Context(), trigHandoff); err != nil {
		t.Fatal(err)
	}
	out := logs.find(slog.LevelInfo, "leader quarantine ended")
	if len(out) != 1 {
		t.Fatalf("exit logs = %v", out)
	}
	if d, _ := out[0]["duration"].(time.Duration); d < time.Hour || d > time.Hour+time.Minute {
		t.Errorf("logged duration %v, want about the tombstone's hour", d)
	}
}

// TestRunnerLeaseCountsFromTheAcquireStart: a slow AcquireLease must not
// extend how long the runner believes it holds the lease: its first step's
// deadline counts from when the acquire started.
func TestRunnerLeaseCountsFromTheAcquireStart(t *testing.T) {
	svc, err := New(Deps{Store: &MockStore{}, Config: config.DefaultsRangerConfig()})
	if err != nil {
		t.Fatal(err)
	}
	s := svc.(*service)
	started := time.Now().Add(-time.Second) // the acquire took a second
	r := newRunner(s, testJob(nil), store.Lease{Holder: s.holder, Epoch: 1}, started, func() {})
	ctx, cancel := r.stepContext(t.Context())
	defer cancel()
	d, _ := ctx.Deadline()
	ttl := s.knobs.leaseTTL
	if want := started.Add(ttl - ttl/10); !d.Equal(want) {
		t.Errorf("first step deadline %v, want %v (from the acquire's start)", d, want)
	}
}

// TestPublishErrorReloadsLatest: a publish whose outcome is unknown (it may
// have committed with the acknowledgement lost) makes the next step reload
// the latest generation, so tasks applying it are not taken for a history
// regression.
func TestPublishErrorReloadsLatest(t *testing.T) {
	w, _ := leasedWorld()
	w.tasks = []store.Task{leasedTask("a", 0, 0), leasedTask("b", 0, 0)}
	r := newTestRunner(t, w, leasedSpec())
	r.quarantineFrom = r.s.now().Add(-time.Hour)
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	// The next publish commits, but its acknowledgement is lost.
	publish := w.m.PublishLeasedAssignmentFunc
	w.m.PublishLeasedAssignmentFunc = func(ctx context.Context, l store.Lease, a *sharedv1.Assignment, h int, f store.Fencing) (store.AssignmentMeta, error) {
		if _, err := publish(ctx, l, a, h, f); err != nil {
			return store.AssignmentMeta{}, err
		}
		return store.AssignmentMeta{}, errTest
	}
	w.tasks = append(w.tasks, leasedTask("c", 0, 0))
	if err := r.step(t.Context(), trigMembership); err != nil {
		t.Fatal(err)
	}
	committed := decodeLast(t, w)
	w.m.PublishLeasedAssignmentFunc = publish
	// Tasks apply the committed generation; the leader must know it.
	w.tasks = []store.Task{leasedTask("a", committed.Generation, 0), leasedTask("b", committed.Generation, 0), leasedTask("c", committed.Generation, 0)}
	if err := r.step(t.Context(), trigPoll); err != nil {
		t.Fatal(err)
	}
	if r.regressed || r.quarantineCause != metrics.QuarantineTakeover {
		t.Errorf("a committed publish whose acknowledgement was lost was taken for a history regression (quarantine %q)", r.quarantineCause)
	}
	if r.prev == nil || r.prev.Generation < committed.Generation {
		t.Errorf("leader holds generation %v, want at least the committed %d", r.prev, committed.Generation)
	}
}
