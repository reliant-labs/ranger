package assigner

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/loadsource"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// trigger is why a step runs.
type trigger int

const (
	// trigMembership: something about the task set may have changed. The
	// step does nothing unless the eligible tasks' fingerprint moved.
	trigMembership trigger = iota
	// trigRebalance: the periodic load-driven rebalance.
	trigRebalance
	// trigRequested: RequestRebalance.
	trigRequested
	// trigPoll: the periodic membership backstop. Like trigMembership, plus
	// a check that the store's history has not regressed under this leader.
	trigPoll
	// trigHandoff: LEASED jobs only. A task acknowledged its lease fence, or
	// a lease fact the in-flight handoff waits on may have turned true by
	// time (the handoff timer). Reconcile runs whatever the fingerprint says.
	trigHandoff
)

// membershipTrigger reports whether trig is one of the membership-driven
// triggers (as opposed to a load-driven rebalance).
func membershipTrigger(trig trigger) bool { return trig == trigMembership || trig == trigPoll }

// Publish reasons (AssignmentStats.reason).
const (
	reasonBootstrap  = "bootstrap"
	reasonMembership = "membership"
	reasonRebalance  = "rebalance"
	reasonRequested  = "requested"
	// reasonResync republishes an unchanged assignment under a higher
	// generation because the store's history fell behind what this leader or
	// its tasks already saw (a database restore, a recreated job).
	reasonResync = "resync"
)

// plan is how a step balances.
type plan struct {
	membershipOnly bool
	reason         string
	// needLoad: without load the step would only churn, so a load source
	// failure skips it (true for load-driven rebalances).
	needLoad bool
}

// decide picks the balancing mode. A brand-new job bootstraps. A membership
// change in which a task joined runs a full balance — MembershipOnly never
// gives a joiner ranges, and waiting out rebalance_interval to put a new
// task to work is too slow — still bounded by the balancer's churn budget.
// Departures and drains alone move only the orphaned ranges.
func decide(prev *keyspace.Assignment, eligible []store.Task, trig trigger) plan {
	switch {
	case prev == nil || len(prev.Ranges) == 0:
		return plan{reason: reasonBootstrap}
	case trig == trigRequested:
		return plan{reason: reasonRequested, needLoad: true}
	case trig == trigRebalance:
		return plan{reason: reasonRebalance, needLoad: true}
	}
	for _, t := range eligible {
		if _, held := prev.Tasks[keyspace.TaskID(t.TaskID)]; !held {
			return plan{reason: reasonMembership}
		}
	}
	return plan{reason: reasonMembership, membershipOnly: true}
}

// classify splits a job's task rows: live tasks heartbeated within ttl
// (draining ones still serve, so their load counts); eligible ones are live
// and active. nextExpiry is how long until the first live task crosses ttl
// (0 when none is live).
func classify(tasks []store.Task, ttl time.Duration) (eligible, live []store.Task, nextExpiry time.Duration) {
	for _, t := range tasks {
		if t.HeartbeatAge >= ttl {
			continue
		}
		live = append(live, t)
		if left := ttl - t.HeartbeatAge; nextExpiry == 0 || left < nextExpiry {
			nextExpiry = left
		}
		if t.State == store.TaskStateActive || t.State == "" {
			eligible = append(eligible, t)
		}
	}
	return eligible, live, nextExpiry
}

// withTakeoverGrace caps the heartbeat age of every task serving the previous
// assignment at how long this runner has led the job, so each gets one full
// task_ttl after a takeover to heartbeat before its ranges move.
//
// A heartbeat is recorded by whichever replica receives it, so the rows only
// say a task is silent if some replica was there to hear it. When the whole
// control plane was down (a restart, a deploy, a database outage) longer
// than task_ttl, every row is stale while every task kept serving its last
// assignment, and without the grace the first task to reconnect would be
// handed every range, only for the rest to be moved back as they reconnect.
// The cost is that a task which died just before a takeover is noticed up to
// one task_ttl later. Tasks absent from the previous assignment get no grace:
// a long-dead task must not be given ranges because a new leader appeared.
func (r *runner) withTakeoverGrace(tasks []store.Task) []store.Task {
	if r.prev == nil {
		return tasks
	}
	led := max(r.s.now().Sub(r.leadSince), 0)
	var out []store.Task
	for i, t := range tasks {
		if _, held := r.prev.Tasks[keyspace.TaskID(t.TaskID)]; !held || t.HeartbeatAge <= led {
			continue
		}
		if out == nil {
			out = append([]store.Task(nil), tasks...)
		}
		out[i].HeartbeatAge = led
	}
	if out == nil {
		return tasks
	}
	return out
}

// fingerprint identifies the eligible task set as the balancer sees it: ids,
// incarnations, addresses, zones and capacities.
func fingerprint(eligible []store.Task) string {
	parts := make([]string, 0, len(eligible))
	for _, t := range eligible {
		parts = append(parts, strings.Join([]string{
			t.TaskID, t.Incarnation, t.Address, t.Zone, strconv.FormatFloat(t.Capacity, 'g', -1, 64),
		}, "\x00"))
	}
	sort.Strings(parts)
	return strings.Join(parts, "\x01")
}

// keyspaceTasks converts store tasks to the balancer's. The incarnation an
// assignment carries is its digest (keyspace.IncarnationDigest): real
// incarnations stay with the task and admins.
func keyspaceTasks(jobID string, tasks []store.Task) []keyspace.Task {
	out := make([]keyspace.Task, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, keyspace.Task{
			ID:          keyspace.TaskID(t.TaskID),
			Incarnation: keyspace.IncarnationDigest(jobID, keyspace.TaskID(t.TaskID), t.Incarnation),
			Address:     t.Address, Zone: t.Zone, Capacity: t.Capacity,
		})
	}
	return out
}

// measureTimeoutCap bounds how long a step that can do without load waits
// for the load source.
const measureTimeoutCap = time.Second

// step gathers membership and load, runs the job's balancer and publishes
// the result when it changed. Only errFenced is returned: every other failure
// is logged and counted, and the last assignment stands (fail static) until
// the next trigger. How the step ended is recorded (finishStep).
func (r *runner) step(ctx context.Context, trig trigger) error {
	r.stepOutcome, r.stepSettings, r.stepBudget = "", jobspec.Settings{}, 0
	if d, ok := ctx.Deadline(); ok {
		r.stepBudget = time.Until(d)
	}
	err := r.runStep(ctx, trig)
	r.finishStep(ctx, r.stepSettings, err)
	return err
}

// runStep is step. Every path that returns sets the step's outcome.
func (r *runner) runStep(ctx context.Context, trig trigger) error {
	log := r.s.deps.Logger.With("job_id", r.jobID, "job", r.label)
	job := r.currentJob()
	st, err := jobspec.Resolve(job.Spec, r.s.deps.Config)
	if err != nil {
		r.outcome(metrics.StepInvalidSpec)
		log.WarnContext(ctx, "assigner: job spec is invalid; not balancing", "error", err)
		return nil
	}
	r.stepSettings = st
	wasRegressed := r.regressed
	if !r.prevLoaded {
		if err := r.loadPrevious(ctx); err != nil {
			r.outcome(metrics.StepStoreError)
			log.WarnContext(ctx, "assigner: load latest assignment failed", "error", err)
			return nil
		}
	}
	if trig == trigPoll {
		r.checkRegress(ctx, log)
	}
	if st.MembershipSource == jobspec.MembershipKubernetes {
		// The job's rows are what its Service says, mirrored now; a
		// source that cannot be read leaves rows and assignment as they
		// are (fail static).
		if ok, err := r.syncKubernetes(ctx, log, st); !ok {
			r.outcome(metrics.StepMembership)
			return err
		}
	} else {
		r.closeKube() // the spec switched back to heartbeats
	}

	tasks, err := r.s.deps.Store.ListTasks(ctx, r.jobID)
	if err != nil {
		r.outcome(metrics.StepStoreError)
		if ctx.Err() == nil {
			log.WarnContext(ctx, "assigner: list tasks failed", "error", err)
		}
		return nil
	}
	r.observeApplied(maxApplied(tasks), log)
	if r.regressed && !wasRegressed {
		// Rows may describe heartbeats older than grants tasks hold (a
		// restored database): trust no lease fact for one lease.
		r.restartQuarantine(metrics.QuarantineRegression)
	}
	// A LEASED task silent for longer than a lease (plus slack) serves
	// nothing any more, so its ranges move then rather than at task_ttl.
	liveFor := st.TaskTTL
	if st.Leased {
		liveFor = min(liveFor, st.LeaseGap)
	}
	eligible, live, nextExpiry := classify(r.withTakeoverGrace(tasks), liveFor)
	r.nextExpiry = nextExpiry
	metrics.RecordLiveTasks(ctx, r.label, len(eligible))

	m := memberView{tasks: tasks, eligible: eligible, live: live, fp: fingerprint(eligible)}
	if st.Leased {
		return r.stepLeased(ctx, log, job, st, trig, m)
	}
	return r.stepEventual(ctx, log, job, st, trig, m)
}

// stepEventual is step for an EVENTUAL job, from the point where membership
// has been read.
func (r *runner) stepEventual(ctx context.Context, log *slog.Logger, job store.Job, st jobspec.Settings, trig trigger, m memberView) error {
	tasks, eligible, live, fp := m.tasks, m.eligible, m.live, m.fp
	if trig == trigHandoff {
		r.outcome(metrics.StepUnchanged)
		return nil // only LEASED jobs have handoffs
	}
	if membershipTrigger(trig) && fp == r.lastFP && !r.regressed {
		r.outcome(metrics.StepUnchanged)
		return nil
	}
	if len(eligible) == 0 {
		r.outcome(metrics.StepNoEligible)
		if fp != r.lastFP {
			log.WarnContext(ctx, "assigner: no eligible tasks; the last assignment stands", "registered_tasks", len(tasks))
		}
		r.lastFP = fp
		return nil
	}

	if r.awaitMinTasks(ctx, log, st, eligible) {
		return nil // lastFP stays behind, so the check at the deadline balances
	}

	p := decide(r.prev, eligible, trig)
	load, err := r.measure(ctx, job, st, live, p)
	if err != nil {
		metrics.RecordLoadSourceError(ctx, st.LoadSource)
		if p.needLoad {
			r.outcome(metrics.StepLoadSource)
			log.WarnContext(ctx, "assigner: load source failed; skipping rebalance", "load_source", st.LoadSource, "error", err)
			return nil
		}
		log.WarnContext(ctx, "assigner: load source failed; balancing without load", "load_source", st.LoadSource, "error", err)
		load = nil
	}

	measured := r.measuredImbalance(ctx, eligible, load, p)
	next, detail, err := r.balance(ctx, st, eligible, load, p)
	if err != nil {
		r.outcome(metrics.StepBalancer)
		log.ErrorContext(ctx, "assigner: balancer failed; nothing published", "balancer", st.Balancer, "reason", p.reason, "error", err)
		return nil
	}
	if next != nil {
		next.Stats.MeasuredImbalance = measured
	}
	if next == nil && r.regressed && r.prev != nil {
		// The balancer is happy with the assignment, but the store's history
		// no longer reaches it (or tasks hold generations above it): publish
		// it again, above everything seen, so every watcher converges.
		next = r.finish(r.prev, st.MinReplicas, r.prev.Stats.Balancer, reasonResync)
		detail = "history regressed; republishing the current assignment"
	}
	if next == nil {
		r.outcome(metrics.StepUnchanged)
		r.lastFP = fp
		log.DebugContext(ctx, "assigner: assignment unchanged", "reason", p.reason, "detail", detail)
		return nil
	}
	if r.deferPublish(ctx, log, next) {
		r.outcome(metrics.StepDeferred)
		return nil // lastFP stays behind, so the re-check balances again
	}
	r.lastFP = fp
	if err := r.publish(ctx, next, st.HistoryLimit, detail); err != nil {
		return err
	}
	r.followUp = r.prev == next && !p.membershipOnly && p.reason != reasonBootstrap && hasIdle(next, eligible)
	return nil
}

// maxApplied is the highest generation any task reports having applied.
func maxApplied(tasks []store.Task) uint64 {
	var m uint64
	for _, t := range tasks {
		m = max(m, t.AppliedGeneration)
	}
	return m
}

// hasIdle reports whether some eligible task serves no range of a.
func hasIdle(a *keyspace.Assignment, eligible []store.Task) bool {
	for _, t := range eligible {
		if _, ok := a.Tasks[keyspace.TaskID(t.TaskID)]; !ok {
			return true
		}
	}
	return false
}

// measure asks the job's load source for load. A plan that can do without
// load waits only briefly for it: load is advisory, and a black-holed source
// must never delay a departure. The call runs on its own goroutine, so a
// source that ignores its context still cannot hold the step, and a panic in
// it is an error, not a crash.
func (r *runner) measure(ctx context.Context, job store.Job, st jobspec.Settings, live []store.Task, p plan) ([]keyspace.RangeLoad, error) {
	if !p.needLoad {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, min(measureTimeoutCap, r.s.knobs.leaseTTL/10))
		defer cancel()
	}
	type result struct {
		load []keyspace.RangeLoad
		err  error
	}
	done := make(chan result, 1)
	prev := r.prev
	go func() {
		var res result
		res.err = r.guarded(ctx, "load_source", func() error {
			env := r.s.env
			env.LoadWindow = st.RebalanceInterval // measure over what the next rebalance acts on
			src, err := loadsource.New(st.LoadSource, st.LoadSourceParams, env)
			if err != nil {
				return err
			}
			res.load, err = src.Load(ctx, job, live, prev)
			return err
		})
		done <- res
	}()
	select {
	case res := <-done:
		return res.load, res.err
	case <-ctx.Done():
		return nil, fmt.Errorf("load source %q: %w", st.LoadSource, ctx.Err())
	}
}

// measuredImbalance is balancer.MeasuredImbalance of the load just read,
// over the eligible tasks the previous assignment gave ranges to (the ones
// that could have served any), recorded as the job's gauge on load-driven
// rounds. 0 when the load is not attributable to tasks, or the round did not
// read load for a rebalance.
func (r *runner) measuredImbalance(ctx context.Context, eligible []store.Task, load []keyspace.RangeLoad, p plan) float64 {
	if !p.needLoad || r.prev == nil {
		return 0
	}
	var serving []keyspace.Task
	for _, t := range keyspaceTasks(r.jobID, eligible) {
		if _, ok := r.prev.Tasks[t.ID]; ok {
			serving = append(serving, t)
		}
	}
	v, ok := balancer.MeasuredImbalance(serving, load)
	metrics.RecordMeasuredImbalance(ctx, r.label, v, ok)
	return v
}

// balance runs the balancer and finishes its result into the next generation;
// next is nil when the previous assignment stands. detail is the balancer's
// own account of what it did. A balancer that errors, panics or returns an
// invalid result is an error here, never a crash.
func (r *runner) balance(ctx context.Context, st jobspec.Settings, eligible []store.Task, load []keyspace.RangeLoad, p plan) (next *keyspace.Assignment, detail string, err error) {
	var b balancer.Balancer
	if err := r.guarded(ctx, "balancer", func() (err error) {
		b, err = balancer.New(st.Balancer, st.BalancerParams)
		return err
	}); err != nil {
		metrics.RecordBalance(ctx, st.Balancer, 0, err)
		return nil, "", err
	}
	in := balancer.Input{
		Previous:       r.prev,
		Tasks:          keyspaceTasks(r.jobID, eligible),
		Load:           load,
		MinReplicas:    st.MinReplicas,
		MaxReplicas:    st.MaxReplicas,
		MembershipOnly: p.membershipOnly,
	}
	if p.reason == reasonBootstrap {
		in.Previous = nil
	}
	start := time.Now()
	var res balancer.Result
	err = r.guarded(ctx, "balancer", func() (err error) {
		res, err = b.Balance(in)
		return err
	})
	if err == nil {
		err = r.guarded(ctx, "check_result", func() error { return balancer.CheckResult(in, res) })
	}
	if err == nil && res.Changed {
		next = r.finish(res.Assignment, st.MinReplicas, b.Name(), p.reason)
		if verr := next.Validate(); verr != nil {
			err = fmt.Errorf("balancer produced an invalid assignment: %w", verr)
		}
	}
	metrics.RecordBalance(ctx, st.Balancer, time.Since(start).Seconds(), err)
	if err != nil {
		return nil, "", err
	}
	if res.Assignment != nil {
		detail = res.Assignment.Stats.Reason
	}
	if !res.Changed || (r.prev != nil && balancer.SameAssignment(r.prev, next)) {
		return nil, detail, nil
	}
	return next, detail, nil
}

// finish turns a balancer's proposal into the next generation: identity,
// generation number, continuity stamps, the job's min_replicas (which routers
// use to tell load replicas from the floor) and the stats the caller owns.
func (r *runner) finish(a *keyspace.Assignment, minReplicas int, balancerName, reason string) *keyspace.Assignment {
	job := r.currentJob()
	next := a.Clone()
	next.JobID, next.Namespace, next.JobName = job.ID, job.Namespace, job.Name
	next.MinReplicas = minReplicas
	next.Generation = r.nextGeneration()
	keyspace.StampSince(r.prev, next)
	next.Stats.KeyChurn = keyspace.KeyChurn(r.prev, next)
	next.Stats.RangeCount = len(next.Ranges)
	next.Stats.TaskCount = len(next.Tasks)
	next.Stats.Reason = reason
	if next.Stats.Balancer == "" {
		next.Stats.Balancer = balancerName
	}
	return next
}
