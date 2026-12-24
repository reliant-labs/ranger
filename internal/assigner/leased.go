package assigner

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/lease"
)

// LEASED jobs (docs/design/leased-consistency.md). The balancer still
// decides a target; lease.Plan (keyspace.Reconcile underneath) turns the
// published assignment plus the target into the next generation, in which a
// replica leaves through REVOKING until released and arrives through PENDING
// until no replica of its range is revoking. Every fact Plan relies on comes
// from task rows with ages computed by the database's clock, and the publish
// transaction fences revoked tasks and re-checks dead ones.

// reasonHandoff marks a generation that only advanced two-phase moves (a
// promotion, a release), with no new balancer decision.
const reasonHandoff = "handoff"

// staleRetry is how soon a LEASED step runs again after its publish was
// refused as stale (a task it dropped as dead came back).
const staleRetry = 50 * time.Millisecond

// quarantined reports whether this runner still trusts no lease fact: for
// lease.Quarantine after it took the job, after it detected a history
// regression or published the start-over that followed one, and until a
// deleted LEASED job of the same name has lost every lease it granted (see
// "Leader quarantine" and fix 13 in the design), and while that tombstone
// could not be read. left is how long until that ends, or until the
// tombstone is read again (0 when it has ended).
func (r *runner) quarantined(st jobspec.Settings) (bool, time.Duration) {
	now := r.s.now()
	left := max(lease.Quarantine(st.LeaseDuration)-now.Sub(r.quarantineFrom), r.tombstoneUntil.Sub(now))
	if r.tombstoneUnknown {
		left = max(left, tombstoneRetry)
	}
	return left > 0, max(left, 0)
}

// tombstoneRetry is how soon a runner whose tombstone read failed reads it
// again; it stays quarantined meanwhile.
const tombstoneRetry = time.Second

// readTombstone loads the tombstone a deleted LEASED job with this job's name
// left, once per (re)load. The remaining time is a database-clock
// difference, stretched by lease.Drift for this runner's clock. On failure
// the runner stays quarantined (tombstoneUnknown) and reads it again at its
// next step, armed tombstoneRetry ahead, rather than risk promoting under an
// old job's lease. It used to stay quarantined for the longest gap any job
// can have instead, which a successful read never shortened: one failed read
// on a slow database froze the job's handoffs until the runner lost its
// lease (issue #31).
func (r *runner) readTombstone(ctx context.Context, job store.Job, log *slog.Logger) {
	if r.tombstoneRead {
		return
	}
	left, err := r.s.deps.Store.LeaseTombstone(ctx, job.Namespace, job.Name)
	if err != nil {
		if !r.tombstoneUnknown {
			log.WarnContext(ctx, "assigner: reading the job's lease tombstone failed; staying quarantined until it is read", "error", err)
		}
		r.tombstoneUnknown = true
		return
	}
	r.tombstoneRead, r.tombstoneUnknown = true, false
	if left > 0 {
		left += time.Duration(float64(left)*lease.Drift) + 1
		r.tombstoneUntil = latest(r.tombstoneUntil, r.s.now().Add(left))
	}
}

func latest(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// notFlapping returns the eligible tasks that are not flapping (lease.Flaps),
// after recording every row's incarnation.
func (r *runner) notFlapping(tasks, eligible []store.Task, gap time.Duration) []store.Task {
	now := r.s.now().Sub(r.flapBase)
	present := make(map[keyspace.TaskID]bool, len(tasks))
	for _, t := range tasks {
		id := keyspace.TaskID(t.TaskID)
		present[id] = true
		r.flaps.Observe(now, id, t.Incarnation, gap)
	}
	r.flaps.Prune(now, present, gap)
	out := eligible[:0:0]
	for _, t := range eligible {
		if !r.flaps.Flapping(now, keyspace.TaskID(t.TaskID), gap) {
			out = append(out, t)
		}
	}
	return out
}

// leaseRecords converts task rows (ungraced: lease facts use the database's
// real ages, never the takeover grace) to lease.Records.
func leaseRecords(tasks []store.Task) map[keyspace.TaskID]lease.Record {
	out := make(map[keyspace.TaskID]lease.Record, len(tasks))
	for _, t := range tasks {
		out[keyspace.TaskID(t.TaskID)] = lease.Record{
			Incarnation:      t.Incarnation,
			Applied:          t.AppliedGeneration,
			Fence:            t.LeaseFence,
			SinceHeartbeat:   t.HeartbeatAge,
			SinceFence:       t.FenceHeartbeatAge,
			SincePredecessor: t.PredecessorHeartbeatAge,
		}
	}
	return out
}

// memberView is what a step read about a job's tasks.
type memberView struct {
	// tasks are the raw rows; eligible and live are classified with the
	// takeover grace; fp is the eligible fingerprint.
	tasks, eligible, live []store.Task
	fp                    string
}

// stepLeased is step for a LEASED job, from the point where membership has
// been read.
func (r *runner) stepLeased(ctx context.Context, log *slog.Logger, job store.Job, st jobspec.Settings, trig trigger, m memberView) error {
	// A task in a crash loop is kept out of the target (design fix 17c).
	m.eligible = r.notFlapping(m.tasks, m.eligible, st.LeaseGap)
	m.fp = fingerprint(m.eligible)
	tasks, eligible, fp := m.tasks, m.eligible, m.fp
	inFlight := keyspace.InFlight(r.prev)
	r.readTombstone(ctx, job, log)
	r.observeQuarantine(ctx, log, st)
	quarantined, qLeft := r.quarantined(st)
	if quarantined {
		r.handoffIn = qLeft + ttlGrace
	}
	metrics.RecordHandoffsInFlight(ctx, r.label, inFlightReplicas(r.prev))

	// Nothing can have changed for a handoff trigger with no handoff in
	// flight, and an unchanged task set needs no balancer while settled.
	settled := !inFlight && !r.regressed && r.prev != nil
	switch {
	case settled && trig == trigHandoff:
		r.outcome(metrics.StepUnchanged)
		return nil
	case settled && membershipTrigger(trig) && fp == r.lastFP:
		r.outcome(metrics.StepUnchanged)
		return nil
	}
	if len(eligible) == 0 && r.prev == nil {
		r.outcome(metrics.StepNoEligible)
		if fp != r.lastFP {
			log.WarnContext(ctx, "assigner: no eligible tasks; nothing to bootstrap", "registered_tasks", len(tasks))
		}
		r.lastFP = fp
		return nil
	}

	if r.awaitMinTasks(ctx, log, st, eligible) {
		return nil // lastFP stays behind, so the check at the deadline plans
	}

	target, reason, ok := r.leasedTarget(ctx, log, job, st, trig, m, inFlight)
	if !ok || target == nil {
		if ok {
			r.outcome(metrics.StepUnchanged)
		}
		return nil
	}
	target = target.Clone()
	target.JobID, target.Namespace, target.JobName = job.ID, job.Namespace, job.Name
	target.MinReplicas = st.MinReplicas

	out := lease.Plan(lease.PlanInput{
		Prev:        r.prev,
		Target:      target,
		Generation:  r.nextGeneration(),
		Records:     leaseRecords(tasks),
		Gap:         st.LeaseGap,
		Quarantined: quarantined,
		Regressed:   r.regressed,
	})
	if out.RecheckIn > 0 && (r.handoffIn == 0 || out.RecheckIn < r.handoffIn) {
		r.handoffIn = out.RecheckIn
	}
	if !out.Publish {
		r.outcome(heldOutcome(out.InFlight, quarantined))
		r.lastFP = fp
		return nil
	}
	next := out.Next
	if r.regressed && reason == reasonHandoff {
		reason = reasonResync
	}
	if r.prev == nil {
		reason = reasonBootstrap
	}
	next.Stats.KeyChurn = keyspace.KeyChurn(r.prev, next)
	next.Stats.RangeCount, next.Stats.TaskCount, next.Stats.Reason = len(next.Ranges), len(next.Tasks), reason
	pid, err := newPublishID()
	if err != nil {
		r.outcome(metrics.StepRejected)
		log.ErrorContext(ctx, "assigner: minting a publish id failed; nothing published", "error", err)
		return nil
	}
	next.PublishID = pid
	if err := next.Validate(); err != nil {
		r.outcome(metrics.StepRejected)
		log.ErrorContext(ctx, "assigner: reconcile produced an invalid assignment; nothing published", "error", err)
		return nil
	}
	prev, prevInFlight, startOver := r.prev, keyspace.InFlight(r.prev), r.regressed
	f := store.Fencing{
		ExpectLatest:    out.Fencing.ExpectLatest,
		ExpectPublishID: out.Fencing.ExpectPublishID,
		Revoke:          taskIDs(out.Fencing.Revoke),
		DroppedDead:     taskIDs(out.Fencing.DroppedDead),
		FenceAll:        out.Fencing.FenceAll,
		Active:          activeIncarnations(next, tasks),
		Gap:             st.LeaseGap,
	}
	published, err := r.publishLeased(ctx, next, st.HistoryLimit, reason, f)
	if err != nil || !published {
		if startOver && r.stepOutcome == metrics.StepPublishError {
			// It may have committed with its acknowledgement lost; the
			// reload that follows tells (loadPrevious).
			r.uncertainStartOver = next.PublishID
		}
		return err
	}
	if startOver {
		// Grants issued before this commit can still cover generations of the
		// lost history: trust no fact for one more lease from now (fix 14).
		r.restartQuarantine(metrics.QuarantineStartOver)
		r.observeQuarantine(ctx, log, st)
	}
	r.lastFP = fp
	metrics.RecordHandoffsInFlight(ctx, r.label, inFlightReplicas(next))
	switch {
	case !prevInFlight && out.InFlight:
		r.handoffStart = r.s.now()
	case prevInFlight && !out.InFlight && out.ReleasedBy != "" && !r.handoffStart.IsZero():
		metrics.RecordHandoff(ctx, r.s.now().Sub(r.handoffStart).Seconds(), out.ReleasedBy)
		r.handoffStart = time.Time{}
	}
	// A completed handoff may have left joiners idle (its ranges were pinned
	// meanwhile): balance again soon.
	r.followUp = prev != nil && !out.InFlight && hasIdle(next, eligible)
	return nil
}

// heldOutcome is the outcome of a LEASED step that had nothing to publish:
// unchanged when no handoff is in flight, else what holds the handoff back
// (the leader's quarantine, or a lease fact still to turn true).
func heldOutcome(inFlight, quarantined bool) string {
	switch {
	case !inFlight:
		return metrics.StepUnchanged
	case quarantined:
		return metrics.StepQuarantined
	default:
		return metrics.StepHandoff
	}
}

// leasedTarget is the target a LEASED step reconciles towards: the balancer's
// result over keyspace.Target(r.prev), or that view itself when no task is
// eligible. A handoff trigger runs membership repairs only; otherwise the
// balancer runs as usual, and keyspace.PinInFlight keeps every range with a
// move in flight (and every range of a task still revoking) on its current
// owners, so moves never pile up on a range while the rest of the job keeps
// rebalancing (design fix 17a). reason is the publish reason the target implies
// (reasonHandoff when the balancer changed nothing); ok is false when the
// step must stop (the balancer or a needed load source failed).
func (r *runner) leasedTarget(ctx context.Context, log *slog.Logger, job store.Job, st jobspec.Settings, trig trigger, m memberView, inFlight bool) (*keyspace.Assignment, string, bool) {
	prevTarget := keyspace.Target(r.prev)
	if len(m.eligible) == 0 {
		return prevTarget, reasonHandoff, true
	}
	p := decide(prevTarget, m.eligible, trig)
	if trig == trigHandoff {
		p = plan{reason: reasonMembership, membershipOnly: prevTarget != nil}
	}
	load, err := r.measure(ctx, job, st, m.live, p)
	if err != nil {
		metrics.RecordLoadSourceError(ctx, st.LoadSource)
		if p.needLoad {
			r.outcome(metrics.StepLoadSource)
			log.WarnContext(ctx, "assigner: load source failed; skipping rebalance", "load_source", st.LoadSource, "error", err)
			return nil, "", false
		}
		load = nil
	}
	measured := r.measuredImbalance(ctx, m.eligible, load, p)
	res, name, err := r.runBalancer(ctx, st, m.eligible, load, p, prevTarget)
	if err != nil {
		r.outcome(metrics.StepBalancer)
		log.ErrorContext(ctx, "assigner: balancer failed; nothing published", "balancer", st.Balancer, "reason", p.reason, "error", err)
		return nil, "", false
	}
	if res.Assignment == nil {
		return prevTarget, reasonHandoff, true
	}
	target, reason := res.Assignment, reasonHandoff
	if target.Stats.Balancer == "" {
		target.Stats.Balancer = name
	}
	target.Stats.MeasuredImbalance = measured
	if res.Changed {
		reason = p.reason
	}
	if inFlight {
		current := make(map[keyspace.TaskID]keyspace.Task, len(m.eligible))
		for _, t := range keyspaceTasks(r.jobID, m.eligible) {
			current[t.ID] = t
		}
		target = keyspace.PinInFlight(r.prev, target, current)
	}
	return target, reason, true
}

// newPublishID mints the random id a LEASED publish carries (design fix 25):
// it tells apart two assignments with one generation number after a
// database restore.
func newPublishID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b[:]), nil
}

// activeIncarnations maps each task with an ACTIVE replica in a to the real
// incarnation a lists for it (a carries digests; rows have the real ones):
// the publish records it and checks the task has not restarted since, see
// store.Fencing.Active. A listed incarnation that is not the row's current
// one is passed as the digest, which no row matches, so the publish is
// refused as stale.
func activeIncarnations(a *keyspace.Assignment, rows []store.Task) map[string]store.ActiveIncarnation {
	real := make(map[keyspace.TaskID]store.Task, len(rows))
	for _, t := range rows {
		real[keyspace.TaskID(t.TaskID)] = t
	}
	out := map[string]store.ActiveIncarnation{}
	for _, r := range a.Ranges {
		for _, rep := range r.Replicas {
			if rep.State != keyspace.StateActive {
				continue
			}
			listed := a.Tasks[rep.Task].Incarnation
			out[string(rep.Task)] = store.ActiveIncarnation{Incarnation: listed, Seq: -1}
			// The row's incarnation_seq as read with the rows this step
			// reconciled with: the publish refuses if it changed since, even
			// back to the same incarnation (design fix 28).
			if t, ok := real[rep.Task]; ok && keyspace.IncarnationDigest(a.JobID, rep.Task, t.Incarnation) == listed {
				out[string(rep.Task)] = store.ActiveIncarnation{Incarnation: t.Incarnation, Seq: t.IncarnationSeq}
			}
		}
	}
	return out
}

// publishLeased is publish for a LEASED job: the same size budget and error
// handling, through PublishLeasedAssignment with the step's fencing. ok is
// false when nothing was published; the error is errFenced only.
func (r *runner) publishLeased(ctx context.Context, next *keyspace.Assignment, historyLimit int, detail string, f store.Fencing) (bool, error) {
	log := r.s.deps.Logger.With("job_id", r.jobID, "job", r.label)
	pa, err := next.ToProto()
	if err != nil {
		r.outcome(metrics.StepRejected)
		log.ErrorContext(ctx, "assigner: assignment cannot be encoded; nothing published", "generation", next.Generation, "error", err)
		r.lastFP = ""
		return false, nil
	}
	size := proto.Size(pa)
	budget := positive64(int64(r.s.deps.Config.GetMaxAssignmentBytes()), defaultMaxAssignmentBytes)
	if int64(size) > budget {
		r.outcome(metrics.StepRejected)
		metrics.RecordOversize(ctx)
		log.ErrorContext(ctx, "assigner: assignment exceeds the size budget; NOT published, the previous generation stands",
			"generation", next.Generation, "bytes", size, "budget", budget)
		r.lastFP = ""
		return false, nil
	}
	l := r.currentLease()
	_, err = r.s.deps.Store.PublishLeasedAssignment(ctx, l, pa, historyLimit, f)
	switch {
	case errors.Is(err, store.ErrFenced):
		metrics.RecordFenced(ctx)
		log.WarnContext(ctx, "assigner: publish fenced: the job's lease lapsed or another replica leads it now; stepping down", "generation", next.Generation, "epoch", l.Epoch)
		return false, errFenced
	case errors.Is(err, store.ErrStale):
		r.outcome(metrics.StepStale)
		metrics.RecordLeasePublishStale(ctx)
		log.InfoContext(ctx, "assigner: a task dropped as dead came back; recomputing", "generation", next.Generation)
		r.lastFP, r.handoffIn = "", staleRetry
		return false, nil
	case errors.Is(err, store.ErrConflict):
		r.outcome(metrics.StepConflict)
		log.WarnContext(ctx, "assigner: generation conflict; reloading the latest assignment", "generation", next.Generation, "error", err)
		r.prevLoaded, r.lastFP, r.handoffIn = false, "", staleRetry
		return false, nil
	case err != nil:
		r.outcome(metrics.StepPublishError)
		if ctx.Err() == nil {
			log.ErrorContext(ctx, "assigner: publish failed", "generation", next.Generation, "error", err)
		}
		// The publish may have committed with its acknowledgement lost:
		// reload the latest generation before deciding again, or tasks
		// applying it would look like a history regression.
		r.prevLoaded, r.lastFP, r.handoffIn = false, "", time.Second
		return false, nil
	}
	r.outcome(metrics.StepPublished)
	r.prev = next
	r.highWater = max(r.highWater, next.Generation)
	r.regressed = false
	r.lastPublish = r.s.now()
	metrics.RecordPublished(ctx, r.label, metrics.AssignmentStats{
		Generation: next.Generation, Imbalance: next.Stats.Imbalance, KeyChurn: next.Stats.KeyChurn,
		Ranges: len(next.Ranges), Reason: next.Stats.Reason, Bytes: size,
	})
	log.InfoContext(ctx, "assigner: published leased assignment",
		"generation", next.Generation, "reason", next.Stats.Reason, "tasks", len(next.Tasks), "ranges", len(next.Ranges),
		"in_flight", inFlightReplicas(next), "revoked", len(f.Revoke), "dropped_dead", len(f.DroppedDead), "detail", detail)
	return true, nil
}

// runBalancer builds the job's balancer and runs it over prev (nil for a
// bootstrap), checking the result. It returns the balancer's name.
func (r *runner) runBalancer(ctx context.Context, st jobspec.Settings, eligible []store.Task, load []keyspace.RangeLoad, p plan, prev *keyspace.Assignment) (balancer.Result, string, error) {
	var b balancer.Balancer
	if err := r.guarded(ctx, "balancer", func() (err error) {
		b, err = balancer.New(st.Balancer, st.BalancerParams)
		return err
	}); err != nil {
		metrics.RecordBalance(ctx, st.Balancer, 0, err)
		return balancer.Result{}, "", err
	}
	in := balancer.Input{
		Previous: prev, Tasks: keyspaceTasks(r.jobID, eligible), Load: load,
		MinReplicas: st.MinReplicas, MaxReplicas: st.MaxReplicas, MembershipOnly: p.membershipOnly,
	}
	if p.reason == reasonBootstrap {
		in.Previous = nil
	}
	start := time.Now()
	var res balancer.Result
	err := r.guarded(ctx, "balancer", func() (err error) {
		res, err = b.Balance(in)
		return err
	})
	if err == nil {
		err = r.guarded(ctx, "check_result", func() error { return balancer.CheckResult(in, res) })
	}
	metrics.RecordBalance(ctx, st.Balancer, time.Since(start).Seconds(), err)
	return res, b.Name(), err
}

// inFlightReplicas counts a's replicas that are not active.
func inFlightReplicas(a *keyspace.Assignment) int {
	if a == nil {
		return 0
	}
	n := 0
	for _, s := range a.Ranges {
		for _, rep := range s.Replicas {
			if rep.State != keyspace.StateActive {
				n++
			}
		}
	}
	return n
}

func taskIDs(ids []keyspace.TaskID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = string(id)
	}
	return out
}
