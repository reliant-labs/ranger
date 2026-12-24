package assigner

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/lease"
)

// What a leader's loop is doing, made visible (issue #31,
// docs/design/leader-visibility.md). A job whose leader publishes nothing
// looks exactly like a job with nothing to do, unless the leader says why:
// each step ends with an outcome (progress, or why it decided nothing), a
// LEASED leader's quarantine is logged and gauged as it starts and ends, and
// lost leases are counted, with a warning when one job's leadership flaps.
// The same facts go to metrics, to logs, and with every lease renewal to the
// lease row, where GetJobStatus reads them on any replica.

// loopStatus is what a runner reports about its loop. The loop writes it;
// keepLease reads it for the lease row.
type loopStatus struct {
	// quarantineSince is when the current unbroken quarantine began (zero:
	// not quarantined, as of the last LEASED step); quarantineUntil when it
	// ends; quarantineReason why it began or was last restarted.
	quarantineSince, quarantineUntil time.Time
	quarantineReason                 string
	// stepOutcome is the last step's outcome (metrics.Step*), stepAt when it
	// ended; progressAt is when the loop last decided (from leadSince).
	stepOutcome        string
	stepAt, progressAt time.Time
	// stallAfter is how long without a decision is a stall for this job
	// (see stallAfter); stalled says the stall was logged.
	stallAfter time.Duration
	stalled    bool
	// awaitingHave and awaitingUntil describe a first assignment held for
	// min_tasks: the eligible tasks seen, and when it is published anyway
	// (zero: none is held).
	awaitingHave  int
	awaitingUntil time.Time
}

// flapWindowTTLs: a job whose lease this replica loses twice within this
// many ranger.lease_ttl is flapping leadership, and is logged as such.
const flapWindowTTLs = 10

// maxLossHistory bounds the lease losses remembered per job.
const maxLossHistory = 8

// stallFloor is the least time without a decision that counts as a stall.
const stallFloor = time.Minute

// stallAfter is how long a led job may go without a decision before its
// leader warns: a healthy loop decides at least every membership poll, and a
// LEASED handoff may wait out a lease gap (more than one, across a
// quarantine).
func (r *runner) stallAfter(st jobspec.Settings) time.Duration {
	d := max(stallFloor, 3*r.s.knobs.membershipPoll)
	if st.Leased {
		d = max(d, 3*st.LeaseGap)
	}
	return d
}

// restartQuarantine (re)starts the leader quarantine now, for reason; the
// next LEASED step logs and counts it (observeQuarantine).
func (r *runner) restartQuarantine(reason string) {
	r.quarantineFrom = r.s.now()
	r.quarantineCause, r.quarantineRestarted = reason, true
}

// observeQuarantine compares the runner's quarantine (lease.Quarantine from
// quarantineFrom, or a predecessor's tombstone) with what it last reported,
// and logs and records an entry, a restart, a moved end or the end. LEASED
// steps call it; the end is observed by the step the quarantine's end arms.
func (r *runner) observeQuarantine(ctx context.Context, log *slog.Logger, st jobspec.Settings) {
	now := r.s.now()
	own := r.quarantineFrom.Add(lease.Quarantine(st.LeaseDuration))
	until, reason := own, r.quarantineCause
	if r.tombstoneUntil.After(own) {
		until, reason = r.tombstoneUntil, metrics.QuarantineTombstone
	}
	if retry := now.Add(tombstoneRetry); r.tombstoneUnknown && retry.After(until) {
		until, reason = retry, metrics.QuarantineTombstone
	}
	restarted := r.quarantineRestarted
	r.quarantineRestarted = false

	r.statusMu.Lock()
	cur := r.status
	active := !cur.quarantineSince.IsZero()
	switch {
	case until.After(now) && (!active || restarted || reason != cur.quarantineReason):
		since := now
		switch {
		case active:
			since = cur.quarantineSince
		case r.quarantineResumed && !restarted && r.quarantineFrom.Before(now):
			since = r.quarantineFrom // quarantined since the predecessor's start
		}
		r.status.quarantineSince, r.status.quarantineUntil, r.status.quarantineReason = since, until, reason
		r.statusMu.Unlock()
		resumed := r.quarantineResumed && !restarted
		r.quarantineResumed = false
		metrics.RecordQuarantine(ctx, r.label, reason, since, until)
		log.InfoContext(ctx, "assigner: leader quarantined: promoting and dropping no replica until one lease has passed under its watch",
			"reason", reason, "epoch", r.currentLease().Epoch, "for", until.Sub(now).Round(time.Millisecond),
			// extended: it was quarantined already (for another reason, or
			// restarted); resumed: the rest of the quarantine of this
			// replica's previous runner, which lost the lease under the
			// same epoch (resumeQuarantine).
			"extended", active, "resumed", resumed)
	case until.After(now):
		r.status.quarantineUntil = until
		r.statusMu.Unlock()
		if !until.Equal(cur.quarantineUntil) {
			metrics.RecordQuarantineUntil(ctx, r.label, until)
		}
	case active:
		r.status.quarantineSince, r.status.quarantineUntil, r.status.quarantineReason = time.Time{}, time.Time{}, ""
		r.statusMu.Unlock()
		metrics.RecordQuarantineUntil(ctx, r.label, time.Time{})
		// It ended when it was last known to end (the step its end armed
		// may run late), never after now.
		end := cur.quarantineUntil
		if end.IsZero() || end.After(now) {
			end = now
		}
		log.InfoContext(ctx, "assigner: leader quarantine ended",
			"reason", cur.quarantineReason, "epoch", r.currentLease().Epoch, "duration", max(end.Sub(cur.quarantineSince), 0).Round(time.Millisecond))
	default:
		r.statusMu.Unlock()
		// Never quarantined while leading (an expired tombstone, a
		// quarantine over before the first LEASED step): the gauge reads 0.
		metrics.RecordQuarantineUntil(ctx, r.label, time.Time{})
	}
}

// outcome sets the running step's outcome (a metrics.Step* constant).
func (r *runner) outcome(o string) { r.stepOutcome = o }

// finishStep records how the step that returned err ended: the outcome it
// set, or fenced, or lease_deadline when the step ran out of lease (its
// context expired while the loop's own was live). A step cut short because
// the runner is stopping records nothing.
func (r *runner) finishStep(ctx context.Context, st jobspec.Settings, err error) {
	o := r.stepOutcome
	if o == "" {
		o = metrics.StepUnchanged // a path that returned without deciding anything new
	}
	switch {
	case errors.Is(err, errFenced):
		o = metrics.StepFenced
	case errors.Is(ctx.Err(), context.Canceled):
		return
	case ctx.Err() != nil && !metrics.StepProgress(o):
		// Whatever it ran into, the step ran out of lease: its errors were
		// not logged (a cancelled step is not news), so say it here, at
		// most once per lease_ttl (a starved loop runs into it every step).
		o = metrics.StepDeadline
		r.deadlineSkips++
		if now := r.s.now(); now.Sub(r.deadlineWarned) >= r.s.knobs.leaseTTL {
			r.s.deps.Logger.WarnContext(context.WithoutCancel(ctx), "assigner: steps ran out of lease before deciding; the lease is renewed too slowly (a slow database or a starved process)",
				"job_id", r.jobID, "job", r.label, "budget", r.stepBudget.Round(time.Millisecond), "lease_ttl", r.s.knobs.leaseTTL,
				"interrupted", r.stepOutcome, "steps", r.deadlineSkips)
			r.deadlineWarned, r.deadlineSkips = now, 0
		}
	}
	now := r.s.now()
	r.statusMu.Lock()
	r.status.stepOutcome, r.status.stepAt = o, now
	if metrics.StepProgress(o) {
		r.status.progressAt = now
	}
	r.status.stallAfter = r.stallAfter(st)
	r.statusMu.Unlock()
	metrics.RecordStep(context.WithoutCancel(ctx), r.label, o, now)
}

// report is what keepLease stores with a renewal, as ages from now.
func (r *runner) report() store.LeaderReport {
	now := r.s.now()
	r.statusMu.Lock()
	defer r.statusMu.Unlock()
	st := r.status
	rep := store.LeaderReport{StepOutcome: st.stepOutcome, ProgressAge: now.Sub(st.progressAt)}
	if !st.stepAt.IsZero() {
		rep.StepAge = now.Sub(st.stepAt)
	}
	if st.quarantineUntil.After(now) {
		rep.QuarantineLeft, rep.QuarantineReason = st.quarantineUntil.Sub(now), st.quarantineReason
	}
	if st.awaitingUntil.After(now) {
		rep.AwaitingLeft, rep.AwaitingHave = st.awaitingUntil.Sub(now), st.awaitingHave
	}
	return rep
}

// checkStall warns once when the loop has gone stallAfter without a decision
// and says when it decides again. keepLease calls it, so a step that never
// returns is caught too.
func (r *runner) checkStall(ctx context.Context, log *slog.Logger) {
	now := r.s.now()
	r.statusMu.Lock()
	st := r.status
	after := st.stallAfter
	if after <= 0 {
		after = stallFloor
	}
	age := now.Sub(st.progressAt)
	stalled := age >= after
	changed := stalled != st.stalled
	r.status.stalled = stalled
	r.statusMu.Unlock()
	metrics.RecordStalled(ctx, r.label, stalled)
	switch {
	case !changed:
	case stalled:
		log.WarnContext(ctx, "assigner: job stalled: its leader has published nothing and decided nothing for a while",
			"since_progress", age.Round(time.Second), "last_step_outcome", st.stepOutcome, "quarantined", st.quarantineUntil.After(now))
	default:
		log.InfoContext(ctx, "assigner: job progressing again", "last_step_outcome", st.stepOutcome)
	}
}

// leaseLost records that r lost its lease, by reason (metrics.LeaseLoss*).
// A lease a runner lost ends it, so only its first loss counts; an epoch
// change (the lease came back) counts each time.
func (r *runner) leaseLost(ctx context.Context, reason string) {
	if reason != metrics.LeaseLossEpochChanged && !r.lossNoted.CompareAndSwap(false, true) {
		return
	}
	r.s.noteLeaseLoss(ctx, r.jobID, r.label, reason)
}

// noteLeaseLoss counts one lost lease of a job and warns when that job lost
// its lease more than once within flapWindowTTLs lease TTLs: leadership is
// flapping, and every takeover of a LEASED job restarts its quarantine.
func (s *service) noteLeaseLoss(ctx context.Context, jobID, label, reason string) {
	metrics.RecordLeaseLoss(ctx, label, reason)
	now := s.now()
	window := flapWindowTTLs * s.knobs.leaseTTL
	s.lossMu.Lock()
	recent := make([]time.Time, 0, maxLossHistory)
	for _, t := range s.losses[jobID] {
		if now.Sub(t) < window {
			recent = append(recent, t)
		}
	}
	wasFlapping := len(recent) >= 2
	recent = append(recent, now)
	if len(recent) > maxLossHistory {
		recent = recent[len(recent)-maxLossHistory:]
	}
	s.losses[jobID] = recent
	n := len(recent)
	// Warn when the job starts flapping, then at most once per window
	// while it goes on.
	warn := n >= 2 && (!wasFlapping || now.Sub(s.flapWarned[jobID]) >= window)
	if warn {
		s.flapWarned[jobID] = now
	}
	s.lossMu.Unlock()
	metrics.RecordRecentLeaseLosses(ctx, label, recent, window)
	if !warn {
		return
	}
	s.deps.Logger.WarnContext(ctx, "assigner: job leadership is flapping: its lease was lost repeatedly (each step it ran out of lease decided nothing, and a LEASED job taken over by another replica is quarantined again); give the control plane CPU, check database latency, or raise ranger.lease_ttl",
		"job_id", jobID, "job", label, "losses", n, "within", window, "reason", reason, "lease_ttl", s.knobs.leaseTTL)
}

// forgetLosses drops the loss history of jobs not in keep, and of jobs whose
// last loss is older than the flap window.
func (s *service) forgetLosses(keep map[string]bool) {
	now := s.now()
	window := flapWindowTTLs * s.knobs.leaseTTL
	s.lossMu.Lock()
	defer s.lossMu.Unlock()
	for id, ts := range s.losses {
		if !keep[id] || len(ts) == 0 || now.Sub(ts[len(ts)-1]) >= window {
			delete(s.losses, id)
			delete(s.flapWarned, id)
		}
	}
}

// resumeQuarantine lets a runner that took its job's lease back under the
// epoch its predecessor on this replica lost keep that predecessor's
// quarantine clock instead of starting a new one (issue #31), and its
// min_tasks clock with it. The epoch
// changes whenever another holder takes the lease, and the holder names this
// process, so the same epoch means no other replica led the job in between:
// nothing happened that this process did not watch on its own monotonic
// clock. The quarantine's other reasons are unaffected (a recreated job has
// another id, a regression is detected again from the store). Without this,
// a control plane that keeps losing its lease for a moment, as a starved one
// does, restarted a full lease of quarantine at every re-take, and a LEASED
// job never promoted a replica again.
func (r *runner) resumeQuarantine(prior resumeState, l store.Lease) {
	if l.Holder != r.s.holder || l.Epoch != prior.epoch || prior.quarantineFrom.IsZero() {
		return
	}
	r.quarantineFrom, r.quarantineCause = prior.quarantineFrom, prior.quarantineCause
	r.awaitSince = prior.awaitSince
	// Not a restart: the quarantine goes on, from when it began.
	r.quarantineResumed, r.quarantineRestarted = true, false
	r.resumeCheck = &prior
}

// resumeStateOf is what a runner that lost its lease leaves for the next
// runner of its job on this replica. Called after r stopped.
func resumeStateOf(r *runner) resumeState {
	rs := resumeState{
		epoch: r.currentLease().Epoch, quarantineFrom: r.quarantineFrom, quarantineCause: r.quarantineCause,
		highWater: r.highWater, awaitSince: r.awaitSince,
	}
	if r.prev != nil {
		rs.highWater = max(rs.highWater, r.prev.Generation)
		rs.prevGeneration, rs.prevPublishID = r.prev.Generation, r.prev.PublishID
	}
	if r.uncertainStartOver != "" {
		// A start-over whose outcome is unknown may have committed, at the
		// latest before r stopped: its quarantine runs from now, as the
		// reload r never made would have restarted it (loadPrevious).
		rs.quarantineFrom, rs.quarantineCause = r.s.now(), metrics.QuarantineStartOver
	}
	return rs
}
