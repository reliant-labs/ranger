package assigner

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/lease"
)

// stopReason is why a runner stopped leading its job.
type stopReason string

const (
	// stopCanceled: shutdown or the job was deleted. The lease is released.
	stopCanceled stopReason = "canceled"
	// stopLeaseLost: the lease could not be renewed, or a publish was fenced.
	// Someone else may lead now; the lease is not touched.
	stopLeaseLost stopReason = "lease lost"
)

// errFenced is returned by step when the store refused a publish because the
// lease moved on; the runner must stop leading.
var errFenced = errors.New("assigner: lease fenced")

// runner drives one led job. Everything but signal, setJob and the lease
// goroutine (keepLease) runs on the runner's own goroutine.
type runner struct {
	s      *service
	jobID  string
	label  string // "namespace/name", the metrics and log label
	cancel context.CancelFunc

	jobMu sync.Mutex
	job   store.Job

	sigMu             sync.Mutex
	pendingMembership bool
	pendingRebalance  bool
	pendingHandoff    bool
	wake              chan struct{}
	// takeover: the lease goroutine saw the lease come back under another
	// epoch, so someone else led in between. reconf: the job's
	// rebalance_interval changed. Both are 1-buffered and never block.
	takeover chan struct{}
	reconf   chan struct{}

	// leaseMu guards lease and lastRenew: keepLease writes them while the
	// loop (publish, step bounds) reads them.
	leaseMu sync.Mutex
	lease   store.Lease
	// lastRenew is when the last successful renewal STARTED: the database
	// extended the lease at some moment after that, so lastRenew+ttl is a
	// time the lease certainly still holds.
	lastRenew time.Time
	// lost is set by keepLease when the lease can no longer be assumed held.
	lost atomic.Bool

	// leadSince is when this runner took the job's lease; see
	// withTakeoverGrace.
	leadSince time.Time

	prev       *keyspace.Assignment // latest published, nil before the first
	prevLoaded bool
	// highWater is the highest generation this runner knows exists: the
	// latest stored one, any a task reports having applied, and its own
	// publishes. A new generation is always above it, so a restored database
	// can never make the job reuse numbers clients already hold.
	highWater uint64
	// regressed: the store's history is behind what this runner knew (a
	// restore under a live leader), so the next step republishes above
	// highWater whatever the balancer says.
	regressed bool
	// lastPublish is when this runner last published (zero: not yet); see
	// deferPublish.
	lastPublish time.Time
	// recheckIn asks the loop for a membership check after that long: a
	// publish was deferred and must be retried, or a first assignment held
	// for min_tasks falls due.
	recheckIn time.Duration
	// awaitSince is when the wait for min_tasks began (zero: it has not);
	// awaitTimedOut that it ran out and was counted.
	awaitSince    time.Time
	awaitTimedOut bool
	// lastFP is the membership fingerprint the last balance ran on; a
	// membership check with an unchanged fingerprint does nothing.
	lastFP string
	// nextExpiry is how long after the last check the first live task
	// crosses task_ttl (0: no live task).
	nextExpiry time.Duration
	// followUp asks for another full balance soon: the last one gave joining
	// tasks ranges but left some eligible task with none (the churn budget
	// ran out), so the job keeps converging instead of leaving that task
	// idle until the next rebalance_interval.
	followUp bool
	lastGC   time.Time

	// LEASED jobs. quarantineFrom starts the leader quarantine (when the
	// runner took the job, or detected a history regression). handoffIn asks
	// the loop for a handoff check after that long (a lease fact may turn
	// true by time, or the quarantine ends); 0 for none. handoffStart is
	// when the in-flight two-phase move began, for its duration metric.
	quarantineFrom time.Time
	handoffIn      time.Duration
	handoffStart   time.Time
	// quarantineCause is why quarantineFrom was last set
	// (metrics.Quarantine*); quarantineRestarted says it was set since the
	// last observeQuarantine.
	quarantineCause     string
	quarantineRestarted bool
	// quarantineResumed: the quarantine was resumed from this replica's
	// previous runner of the job (resumeQuarantine), until it is logged.
	quarantineResumed bool
	// uncertainStartOver is the publish_id of a start-over publish whose
	// outcome is unknown (it failed, but may have committed); the next
	// reload restarts the quarantine if it did (loadPrevious).
	uncertainStartOver string
	// resumeCheck is what the previous runner of the job on this replica
	// knew, when this one resumed its quarantine; the first reload checks
	// the store is not behind it (loadPrevious).
	resumeCheck *resumeState
	// tombstoneUntil is when, on this runner's clock, every lease a deleted
	// LEASED job of the same name granted has certainly ended (zero: no
	// tombstone); tombstoneRead says it was read since the last reload, and
	// tombstoneUnknown that the last read failed (quarantined until one
	// succeeds).
	tombstoneUntil   time.Time
	tombstoneRead    bool
	tombstoneUnknown bool
	// flaps tracks restarts of the job's tasks (flapping tasks are not
	// eligible); flapBase anchors its clock.
	flaps    lease.Flaps
	flapBase time.Time

	// Kubernetes jobs (kubernetes.go). kube is the subscription to the
	// job's Service (nil: none); kubeProblem is the membership problem
	// last logged ("" when healthy); refreshIn asks the loop to sync the
	// members again after that long, so the rows stay live while nothing
	// changes (0: not a kubernetes job).
	kube        *kubeState
	kubeProblem string
	refreshIn   time.Duration

	// Visibility (visibility.go). stepOutcome is the running step's outcome
	// and stepSettings its job's settings (loop goroutine only); status is
	// what the loop reports, guarded by statusMu for keepLease; lossNoted
	// says this runner's lease loss was counted.
	stepOutcome  string
	stepSettings jobspec.Settings
	stepBudget   time.Duration // lease left when the step started
	// deadlineWarned is when steps running out of lease were last logged;
	// deadlineSkips counts those since.
	deadlineWarned time.Time
	deadlineSkips  int
	statusMu       sync.Mutex
	status         loopStatus
	lossNoted      atomic.Bool
}

// newRunner makes the runner of a job whose lease was acquired by a call
// that started at acquiredAt: the database extended the lease at some moment
// after that, so the lease certainly holds until acquiredAt + ttl (and not
// necessarily until the call returned + ttl, which a slow acquire would
// overstate).
func newRunner(s *service, job store.Job, lease store.Lease, acquiredAt time.Time, cancel context.CancelFunc) *runner {
	return &runner{
		s:         s,
		jobID:     job.ID,
		label:     job.Namespace + "/" + job.Name,
		cancel:    cancel,
		job:       job,
		wake:      make(chan struct{}, 1),
		takeover:  make(chan struct{}, 1),
		reconf:    make(chan struct{}, 1),
		lease:     lease,
		lastRenew: acquiredAt,
		leadSince: s.now(),
		lastGC:    s.now(),

		quarantineFrom: s.now(),
		flapBase:       s.now(),

		quarantineCause:     metrics.QuarantineTakeover,
		quarantineRestarted: true,
		status:              loopStatus{progressAt: s.now()},
	}
}

// setJob installs the job as last listed (its spec may have changed). A
// changed rebalance_interval wakes the loop so the new interval applies at
// once rather than after the old timer fires.
func (r *runner) setJob(job store.Job) {
	r.jobMu.Lock()
	old := r.job
	r.job = job
	r.jobMu.Unlock()
	if !proto.Equal(old.Spec.GetRebalanceInterval(), job.Spec.GetRebalanceInterval()) {
		select {
		case r.reconf <- struct{}{}:
		default:
		}
	}
}

func (r *runner) currentJob() store.Job {
	r.jobMu.Lock()
	defer r.jobMu.Unlock()
	return r.job
}

// currentLease is the lease as last renewed.
func (r *runner) currentLease() store.Lease {
	r.leaseMu.Lock()
	defer r.leaseMu.Unlock()
	return r.lease
}

// signal records an event for the runner and wakes it. It never blocks.
func (r *runner) signal(ev store.JobEvent) {
	r.sigMu.Lock()
	switch ev {
	case store.JobEventRebalance:
		r.pendingRebalance = true
	case store.JobEventHandoff:
		r.pendingHandoff = true
	default:
		r.pendingMembership = true
	}
	r.sigMu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *runner) takeSignals() (membership, rebalance, handoff bool) {
	r.sigMu.Lock()
	defer r.sigMu.Unlock()
	membership, rebalance, handoff = r.pendingMembership, r.pendingRebalance, r.pendingHandoff
	r.pendingMembership, r.pendingRebalance, r.pendingHandoff = false, false, false
	return membership, rebalance, handoff
}

// run leads the job until ctx is done, the lease is lost or a publish is
// fenced, and returns why it stopped. The lease is renewed on its own
// goroutine so a slow step can never starve it; losing the lease cancels the
// loop's context, which in turn bounds whatever step is running.
func (r *runner) run(ctx context.Context) stopReason {
	lctx, stop := context.WithCancel(ctx)
	defer stop()
	var renewing sync.WaitGroup
	renewing.Add(1)
	go func() {
		defer renewing.Done()
		r.keepLease(lctx, stop)
	}()
	reason := r.loop(lctx)
	r.closeKube()
	stop()
	renewing.Wait()
	if r.lost.Load() && ctx.Err() == nil {
		return stopLeaseLost
	}
	return reason
}

// keepLease renews the lease every renewEvery, each call bounded by a third
// of the TTL, storing the loop's report with it (and warning when the loop
// stalls). It ends leadership (by calling stop) when the lease is refused
// or when renewals have failed for longer than the TTL; an epoch change
// means another replica led in between and is handed to the loop as a
// takeover. Every loss is counted (leaseLost).
func (r *runner) keepLease(ctx context.Context, stop context.CancelFunc) {
	k := r.s.knobs
	tick := time.NewTicker(k.renewEvery)
	defer tick.Stop()
	log := r.s.deps.Logger.With("job_id", r.jobID, "job", r.label)
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		r.checkStall(ctx, log)
		start, began := r.s.now(), time.Now()
		cctx, cancel := context.WithTimeout(ctx, k.leaseTTL/3)
		lease, acquired, err := r.s.deps.Store.RenewLease(cctx, r.jobID, r.s.holder, k.leaseTTL, r.report())
		cancel()
		if ctx.Err() != nil {
			return
		}
		metrics.RecordLeaseRenewal(ctx, time.Since(began).Seconds(), err)
		r.leaseMu.Lock()
		sinceRenew := r.s.now().Sub(r.lastRenew)
		r.leaseMu.Unlock()
		switch {
		case err != nil:
			log.WarnContext(ctx, "assigner: lease renewal failed", "error", err)
			// Keep leading while the lease may still be ours; fencing makes
			// a publish after it lapsed harmless.
			if sinceRenew >= k.leaseTTL {
				log.ErrorContext(ctx, "assigner: lease could not be renewed within its ttl; stepping down", "lease_ttl", k.leaseTTL)
				r.leaseLost(ctx, metrics.LeaseLossRenewalTimeout)
				r.lost.Store(true)
				stop()
				return
			}
			continue
		case !acquired:
			log.WarnContext(ctx, "assigner: lease taken by another replica", "holder", lease.Holder, "epoch", lease.Epoch)
			r.leaseLost(ctx, metrics.LeaseLossTaken)
			r.lost.Store(true)
			stop()
			return
		}
		r.leaseMu.Lock()
		changed := lease.Epoch != r.lease.Epoch
		r.lease, r.lastRenew = lease, start
		r.leaseMu.Unlock()
		if changed {
			log.InfoContext(ctx, "assigner: lease re-acquired under a new epoch; treating it as a takeover", "epoch", lease.Epoch)
			r.leaseLost(ctx, metrics.LeaseLossEpochChanged)
			select {
			case r.takeover <- struct{}{}:
			default:
			}
		}
	}
}

// stepContext bounds one step by what is left of the lease (by the local
// clock, less a margin), so a step that outlives its lease is cut off instead
// of publishing into a fence.
func (r *runner) stepContext(ctx context.Context) (context.Context, context.CancelFunc) {
	ttl := r.s.knobs.leaseTTL
	r.leaseMu.Lock()
	deadline := r.lastRenew.Add(ttl - ttl/10)
	r.leaseMu.Unlock()
	return context.WithDeadline(ctx, deadline)
}

// loop is the runner's event loop. It returns why it stopped.
func (r *runner) loop(ctx context.Context) stopReason {
	k := r.s.knobs
	poll := time.NewTicker(k.membershipPoll)
	defer poll.Stop()
	rebalanceEvery := r.rebalanceInterval()
	lastRebalance := r.s.now()
	rebalance := time.NewTimer(rebalanceEvery)
	defer rebalance.Stop()
	debounce := time.NewTimer(time.Hour)
	debounce.Stop()
	debouncing := false
	defer debounce.Stop()
	expiry := time.NewTimer(time.Hour)
	expiry.Stop()
	defer expiry.Stop()
	follow := time.NewTimer(time.Hour)
	follow.Stop()
	defer follow.Stop()
	deferred := time.NewTimer(time.Hour)
	deferred.Stop()
	defer deferred.Stop()
	handoff := time.NewTimer(time.Hour)
	handoff.Stop()
	defer handoff.Stop()
	refresh := time.NewTimer(time.Hour)
	refresh.Stop()
	defer refresh.Stop()

	// check runs one step and re-arms the timers from what it saw.
	check := func(trig trigger) bool {
		sctx, cancel := r.stepContext(ctx)
		err := r.step(sctx, trig)
		cancel()
		expiry.Stop()
		if r.nextExpiry > 0 {
			expiry.Reset(r.nextExpiry + ttlGrace)
		}
		if r.followUp {
			r.followUp = false
			follow.Reset(joinFollowUp)
		}
		if r.recheckIn > 0 {
			deferred.Stop()
			deferred.Reset(r.recheckIn)
			r.recheckIn = 0
		}
		if r.handoffIn > 0 {
			handoff.Stop()
			handoff.Reset(r.handoffIn)
			r.handoffIn = 0
		}
		if r.refreshIn > 0 {
			refresh.Stop()
			refresh.Reset(r.refreshIn)
			r.refreshIn = 0
		}
		if errors.Is(err, errFenced) {
			r.leaseLost(ctx, metrics.LeaseLossFenced)
			return false
		}
		return true
	}

	// Taking over a job: reconcile whatever happened before, after the
	// debounce, so a fleet starting together (whose first heartbeat is
	// usually what made this replica take the job) bootstraps as one.
	debounce.Reset(membershipDebounce)
	debouncing = true
	for {
		select {
		case <-ctx.Done():
			return stopCanceled
		case <-r.takeover:
			// The lease came back under a new epoch: another replica may
			// have led, and published, meanwhile. Nothing remembered about
			// the job can be trusted; reload and look at once.
			r.forgetForTakeover()
			if !check(trigMembership) {
				return stopLeaseLost
			}
		case <-r.reconf:
			// rebalance_interval changed: measure the new interval from the
			// last rebalance, not from now.
			rebalanceEvery = r.rebalanceInterval()
			if !rebalance.Stop() {
				select {
				case <-rebalance.C:
				default:
				}
			}
			rebalance.Reset(max(rebalanceEvery-r.s.now().Sub(lastRebalance), 0))
		case <-r.wake:
			membership, rb, ho := r.takeSignals()
			if rb && !check(trigRequested) {
				return stopLeaseLost
			}
			// An acknowledged fence completes a handoff now: no debounce.
			if ho && !check(trigHandoff) {
				return stopLeaseLost
			}
			if membership && !debouncing {
				// Coalesce a burst (a rolling restart, a fleet starting).
				debounce.Reset(membershipDebounce)
				debouncing = true
			}
		case <-debounce.C:
			debouncing = false
			if !check(trigMembership) {
				return stopLeaseLost
			}
		case <-expiry.C:
			if !check(trigMembership) {
				return stopLeaseLost
			}
		case <-deferred.C:
			if !check(trigMembership) {
				return stopLeaseLost
			}
		case <-handoff.C:
			if !check(trigHandoff) {
				return stopLeaseLost
			}
		case <-refresh.C:
			if !check(trigMembership) {
				return stopLeaseLost
			}
		case <-poll.C:
			if !check(trigPoll) {
				return stopLeaseLost
			}
		case <-follow.C:
			r.lastFP = "" // re-balance even though membership is unchanged
			if !check(trigMembership) {
				return stopLeaseLost
			}
		case <-rebalance.C:
			r.collectGarbage(ctx)
			if !check(trigRebalance) {
				return stopLeaseLost
			}
			rebalanceEvery = r.rebalanceInterval()
			lastRebalance = r.s.now()
			rebalance.Reset(rebalanceEvery)
		}
	}
}

// forgetForTakeover drops what this runner remembers about the job before
// another replica led it: the previous assignment and fingerprint, a wait for
// min_tasks (this is a new leadership, with its own clock), and a kubernetes
// job's guard baseline (reseeded from the rows the other leader left, at the
// next sync).
func (r *runner) forgetForTakeover() {
	r.prevLoaded, r.lastFP = false, ""
	r.awaitSince, r.awaitTimedOut = time.Time{}, false
	if r.kube != nil {
		r.kube.seeded, r.kube.written = false, ""
	}
}

// joinFollowUp spaces the extra rounds that spread ranges onto joiners.
const joinFollowUp = 500 * time.Millisecond

// ttlGrace is added to the computed expiry so the re-check lands just after
// the task crossed task_ttl by the database's clock.
const ttlGrace = 100 * time.Millisecond

// rebalanceInterval is the job's effective rebalance interval.
func (r *runner) rebalanceInterval() time.Duration {
	st, err := jobspec.Resolve(r.currentJob().Spec, r.s.deps.Config)
	if err != nil || st.RebalanceInterval <= 0 {
		return time.Minute
	}
	return st.RebalanceInterval
}

// collectGarbage deletes tasks silent for much longer than task_ttl, at most
// once per task_gc_after.
func (r *runner) collectGarbage(ctx context.Context) {
	now := r.s.now()
	if now.Sub(r.lastGC) < r.s.knobs.taskGCAfter {
		return
	}
	r.lastGC = now
	st, err := jobspec.Resolve(r.currentJob().Spec, r.s.deps.Config)
	if err != nil {
		return
	}
	age := max(r.s.knobs.taskGCAfter, taskGCMinTTLMultiplier*st.TaskTTL)
	// The age is judged by the database's clock, under this runner's lease:
	// a deleted row reads as dead to a LEASED job's reconcile.
	n, err := r.s.deps.Store.DeleteStaleTasks(ctx, r.currentLease(), age)
	switch {
	case err != nil:
		r.s.deps.Logger.WarnContext(ctx, "assigner: task garbage collection failed", "job_id", r.jobID, "error", err)
	case n > 0:
		r.s.deps.Logger.InfoContext(ctx, "assigner: deleted long-dead tasks", "job_id", r.jobID, "count", n, "silent_for", age)
	}
}
