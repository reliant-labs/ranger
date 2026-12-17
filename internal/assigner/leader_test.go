package assigner

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/testkit"

	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
)

// leaderWorld scripts the store for whole-assigner tests: one job, leases
// granted per the acquire hook, and channels reporting what happened.
type leaderWorld struct {
	*world
	jobsMu sync.Mutex
	jobs   []store.Job
	// ledElsewhere names jobs a live lease elsewhere holds: not candidates.
	ledElsewhere map[string]bool
	acquireMu    sync.Mutex
	acquire      func(calls int64) bool
	acquires     atomic.Int64
	released     chan store.Lease
	listed       chan struct{}
	events       chan func(string, store.JobEvent)
}

func newLeaderWorld() *leaderWorld {
	lw := &leaderWorld{
		world:    newWorld(),
		jobs:     []store.Job{testJob(nil)},
		acquire:  func(int64) bool { return true },
		released: make(chan store.Lease, 4),
		listed:   make(chan struct{}, 64),
		events:   make(chan func(string, store.JobEvent), 1),
	}
	lw.tasks = []store.Task{task("a", 0)}
	m := lw.m
	m.ListJobsFunc = func(context.Context) ([]store.Job, error) {
		lw.jobsMu.Lock()
		defer lw.jobsMu.Unlock()
		return append([]store.Job(nil), lw.jobs...), nil
	}
	m.LeaseCandidatesFunc = func(context.Context, string) ([]string, error) {
		lw.jobsMu.Lock()
		defer lw.jobsMu.Unlock()
		var ids []string
		for _, j := range lw.jobs {
			if !lw.ledElsewhere[j.ID] {
				ids = append(ids, j.ID)
			}
		}
		return ids, nil
	}
	m.AcquireLeaseFunc = func(_ context.Context, jobID, holder string, _ time.Duration) (store.Lease, bool, error) {
		n := lw.acquires.Add(1)
		lw.acquireMu.Lock()
		grant := lw.acquire(n)
		lw.acquireMu.Unlock()
		if grant {
			return store.Lease{JobID: jobID, Holder: holder, Epoch: 7}, true, nil
		}
		return store.Lease{JobID: jobID, Holder: "someone-else", Epoch: 8}, false, nil
	}
	// A renewal answers as the acquire hook does (read at call time, so a
	// test that replaces AcquireLeaseFunc scripts renewals too).
	m.RenewLeaseFunc = func(ctx context.Context, jobID, holder string, ttl time.Duration, _ store.LeaderReport) (store.Lease, bool, error) {
		return m.AcquireLeaseFunc(ctx, jobID, holder, ttl)
	}
	m.ReleaseLeaseFunc = func(_ context.Context, l store.Lease) (bool, error) {
		lw.released <- l
		return true, nil
	}
	m.ListTasksFunc = func(context.Context, string) ([]store.Task, error) {
		select {
		case lw.listed <- struct{}{}:
		default:
		}
		return lw.currentTasks(), nil
	}
	m.DeleteStaleTasksFunc = func(context.Context, store.Lease, time.Duration) (int, error) { return 0, nil }
	m.LeaseTombstoneFunc = func(context.Context, string, string) (time.Duration, error) { return 0, nil }
	m.ListenJobEventsFunc = func(ctx context.Context, fn func(string, store.JobEvent)) error {
		lw.events <- fn
		<-ctx.Done()
		return ctx.Err()
	}
	return lw
}

func (lw *leaderWorld) setJobs(jobs ...store.Job) {
	lw.jobsMu.Lock()
	lw.jobs = jobs
	lw.jobsMu.Unlock()
}

// runAssigner starts the assigner over lw; stop cancels it and waits for Run.
func runAssigner(t *testing.T, lw *leaderWorld, cfg *config.RangerConfig) (s *service, stop func()) {
	t.Helper()
	return runAssignerWith(t, lw, cfg, nil)
}

// runAssignerWith is runAssigner with a hook that may adjust the service
// (its test seams) before Run starts.
func runAssignerWith(t *testing.T, lw *leaderWorld, cfg *config.RangerConfig, tweak func(*service)) (s *service, stop func()) {
	t.Helper()
	if cfg == nil {
		cfg = config.DefaultsRangerConfig()
	}
	cfg.SweepInterval = durationpb.New(10 * time.Millisecond)
	cfg.ReplicaId = "test"
	svc, err := New(Deps{Store: lw.m, Config: cfg, Logger: testkit.DiscardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	s = svc.(*service)
	if tweak != nil {
		tweak(s)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := testkit.Receive(t, "Run to return", done, testkit.Within(5*time.Second)); err != nil {
				t.Errorf("Run = %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return s, stop
}

// eventually waits for cond, re-checking on a short tick.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(5 * time.Second)
	for !cond() {
		select {
		case <-tick.C:
		case <-deadline:
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func TestLeadPublishAndReleaseOnShutdown(t *testing.T) {
	lw := newLeaderWorld()
	s, stop := runAssigner(t, lw, nil)
	testkit.Receive(t, "first membership check", lw.listed, testkit.Within(5*time.Second))
	eventually(t, "bootstrap publish", func() bool { return lw.m.CallCount("PublishAssignment") == 1 })
	if got := s.LedJobs(); len(got) != 1 || got[0] != "job-1" {
		t.Errorf("LedJobs = %v", got)
	}
	if h := s.Holder(); len(h) <= len("test-") || h[:5] != "test-" {
		t.Errorf("holder %q lacks the replica name and a suffix", h)
	}

	stop()
	l := testkit.Receive(t, "lease release", lw.released, testkit.Within(5*time.Second))
	if l.JobID != "job-1" || l.Epoch != 7 || l.Holder != s.Holder() {
		t.Errorf("released %+v", l)
	}
}

func TestLostLeaseStopsWithoutRelease(t *testing.T) {
	lw := newLeaderWorld()
	lw.setAcquire(func(n int64) bool { return n == 1 }) // granted once, then lost
	cfg := config.DefaultsRangerConfig()
	cfg.LeaseTtl = durationpb.New(30 * time.Millisecond)
	s, _ := runAssigner(t, lw, cfg)
	eventually(t, "renewals refused", func() bool { return lw.acquires.Load() >= 3 })
	eventually(t, "runner to stop", func() bool { return len(s.LedJobs()) == 0 })
	select {
	case l := <-lw.released:
		t.Errorf("released a lease it had lost: %+v", l)
	default:
	}
}

func TestRequestedRebalanceEventReachesRunner(t *testing.T) {
	lw := newLeaderWorld()
	_, _ = runAssigner(t, lw, nil)
	fn := testkit.Receive(t, "listener", lw.events, testkit.Within(5*time.Second))
	testkit.Receive(t, "first check", lw.listed, testkit.Within(5*time.Second))

	fn("job-1", store.JobEventRebalance)
	testkit.Receive(t, "check after the rebalance request", lw.listed, testkit.Within(5*time.Second))
	fn("job-1", store.JobEventMembership)
	testkit.Receive(t, "check after the membership event", lw.listed, testkit.Within(5*time.Second))
	fn("", "") // listener reconnected: every led job re-checks
	testkit.Receive(t, "check after resync", lw.listed, testkit.Within(5*time.Second))
}

func TestDeletedJobStopsRunner(t *testing.T) {
	lw := newLeaderWorld()
	s, _ := runAssigner(t, lw, nil)
	eventually(t, "leading", func() bool { return len(s.LedJobs()) == 1 })
	lw.setJobs()
	testkit.Receive(t, "release after delete", lw.released, testkit.Within(5*time.Second))
	eventually(t, "runner to stop", func() bool { return len(s.LedJobs()) == 0 })
}

func TestNewRejectsBadServerConfig(t *testing.T) {
	cfg := config.DefaultsRangerConfig()
	cfg.HeartbeatInterval = durationpb.New(time.Minute)
	if _, err := New(Deps{Store: &MockStore{}, Config: cfg}); err == nil {
		t.Error("New accepted heartbeat_interval > task_ttl/2")
	}
	if _, err := New(Deps{}); err == nil {
		t.Error("New accepted a nil store")
	}
}

// setAcquire replaces the lease-grant hook; safe while runners renew.
func (lw *leaderWorld) setAcquire(f func(calls int64) bool) {
	lw.acquireMu.Lock()
	lw.acquire = f
	lw.acquireMu.Unlock()
}
