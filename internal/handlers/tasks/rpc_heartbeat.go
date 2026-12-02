package tasks

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/loadreport"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
)

// Limits on what a task reports about itself.
const (
	maxTaskIDLen      = 253
	maxIncarnationLen = 128
	maxAddressLen     = 255
	maxZoneLen        = 63
	maxLabels         = 64
	maxLabelKeyLen    = 63
	maxLabelValueLen  = 256

	// maxStartedAtSkew is how far ahead of the server's clock a task's
	// started_at may be. started_at orders incarnations, so a task with a
	// far-future clock would otherwise supersede every honest one.
	maxStartedAtSkew = 5 * time.Minute
)

// Heartbeat registers a task on its first call and keeps it in the job. A
// heartbeat that changes the job's task set (a join, a restart, a changed
// address, capacity, zone or state, or a task back from past its TTL) wakes
// the job's leader so the assignment is recomputed at once.
//
// A heartbeat from an incarnation that a newer one has replaced is refused
// with superseded=true and changes nothing: the caller is a zombie and must
// stop serving.
//
// For a LEASED job the response carries the task's lease (valid for the
// job's lease_duration from when the task sent the request, covering
// generations at or above the row's lease fence), and a heartbeat that is
// not lease_aware is refused with FailedPrecondition: an SDK that ignores
// leases must never serve a LEASED job. A heartbeat whose applied generation
// reaches the task's fence (an acknowledged revocation) wakes the leader to
// complete the handoff.
func (s *Service) Heartbeat(
	ctx context.Context,
	req *pb.HeartbeatRequest,
) (*pb.HeartbeatResponse, error) {
	job, _, err := access.TaskJob(ctx, s.deps.Store, req.GetJob())
	if err != nil {
		return nil, err
	}
	now := time.Now()
	state, startedAt, err := validateHeartbeat(req, now)
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	settings, err := jobspec.Resolve(job.Spec, s.deps.Config.GetRanger())
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	if settings.Leased && !req.GetLeaseAware() {
		return nil, svcerr.FailedPrecondition("job " + job.Namespace + "/" + job.Name +
			" uses consistency LEASED; this task's SDK does not honor leases (upgrade it to a version that sends lease_aware)")
	}
	meta, err := s.deps.Store.LatestAssignmentMeta(ctx, job.ID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, svcerr.Wrap(err)
	}
	if err := loadreport.Validate(req.GetLoad(), meta.RangeCount, now); err != nil {
		return nil, svcerr.Wrap(err)
	}
	if settings.MembershipSource == jobspec.MembershipKubernetes {
		return s.memberHeartbeat(ctx, job, req, startedAt, settings, meta)
	}

	res, err := s.deps.Store.Heartbeat(ctx, job.ID, store.HeartbeatInput{
		TaskID:            req.GetTaskId(),
		Incarnation:       req.GetIncarnation(),
		Address:           req.GetAddress(),
		Capacity:          req.GetCapacity(),
		Zone:              req.GetZone(),
		Labels:            req.GetLabels(),
		State:             state,
		AppliedGeneration: req.GetAppliedGeneration(),
		StartedAt:         startedAt,
		StaleAfter:        settings.TaskTTL,
		LeaseGap:          settings.LeaseGap,
	}, req.GetLoad())
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	if req.GetLoad() != nil && !res.Superseded {
		metrics.RecordLoadReport(ctx, "rangelet")
	}
	resp := &pb.HeartbeatResponse{
		HeartbeatInterval: durationpb.New(settings.HeartbeatInterval),
		TaskTtl:           durationpb.New(settings.TaskTTL),
		LatestGeneration:  meta.Generation,
	}
	if res.Superseded {
		metrics.RecordSuperseded(ctx)
		s.deps.Logger.WarnContext(ctx, "heartbeat superseded by a newer incarnation of the task",
			"job_id", job.ID, "task_id", req.GetTaskId(), "incarnation", req.GetIncarnation())
		resp.Superseded = true
		return resp, nil
	}

	// A task that has applied a generation above the latest stored one means
	// the history regressed (a restored database) or the job was recreated:
	// wake the leader so it republishes above what the tasks hold.
	regressed := req.GetAppliedGeneration() > meta.Generation
	if res.Changed || regressed || (!res.Joined && res.PreviousHeartbeatAge >= settings.TaskTTL) {
		s.notifyMembership(ctx, job.ID)
	} else if res.FenceReached {
		s.notifyJob(ctx, job.ID, store.JobEventHandoff)
	}
	// A task gets a lease only for an assignment that is in the stored
	// history: one above it (a restored database, fix 14), or one whose
	// publish_id the store does not have at that generation (a generation
	// number reused after a restore, fix 25), gets none, and the Rangelet
	// drops the lease it holds at a lease-less reply. Restored rows have
	// forgotten fences raised after the snapshot, so a grant could otherwise
	// cover a range another task was promoted on since.
	if settings.Leased && !regressed && s.holdsStoredAssignment(ctx, job.ID, req, meta) {
		resp.Lease = &pb.Lease{
			ValidFor:      durationpb.New(settings.LeaseDuration),
			MinGeneration: res.Task.LeaseFence,
			JobId:         job.ID,
		}
	}
	return resp, nil
}

// memberHeartbeat serves a heartbeat of a kubernetes job: the job's leader
// owns its membership (docs/design/kubernetes-membership.md, Decision 3), so
// only the applied generation and the load report are recorded, and only
// for a task the leader has made a member (the Rangelet's task id must be
// its pod name), and only from the newest process reporting under that
// name (see store.RecordMemberReport). Nothing here can add, move, drain or
// restart a task, and a
// heartbeat from a task that is not a member is answered normally and
// records nothing: Kubernetes does not consider it a backend, so its load
// could not be balanced anyway, and refusing it would only make its
// Rangelet back off as if Ranger were down.
func (s *Service) memberHeartbeat(ctx context.Context, job store.Job, req *pb.HeartbeatRequest, startedAt time.Time, settings jobspec.Settings, meta store.AssignmentMeta) (*pb.HeartbeatResponse, error) {
	found, err := s.deps.Store.RecordMemberReport(ctx, job.ID, req.GetTaskId(), startedAt, req.GetAppliedGeneration(), req.GetLoad())
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	if found && req.GetLoad() != nil {
		metrics.RecordLoadReport(ctx, "rangelet")
	}
	// As for heartbeat jobs: a task above the stored history means it
	// regressed, and the leader must republish above what tasks hold.
	if found && req.GetAppliedGeneration() > meta.Generation {
		s.notifyMembership(ctx, job.ID)
	}
	return &pb.HeartbeatResponse{
		HeartbeatInterval: durationpb.New(settings.HeartbeatInterval),
		TaskTtl:           durationpb.New(settings.TaskTTL),
		LatestGeneration:  meta.Generation,
	}, nil
}

// holdsStoredAssignment reports whether the assignment a heartbeat says it
// holds is the stored one of that generation: same publish_id. A task that
// holds none yet (applied generation 0) passes: it serves nothing until it
// installs one, and its lease is fenced at the latest generation. latest is
// the job's newest stored generation, read already; an older generation
// costs one indexed read. A read error refuses the lease (fail closed: the
// task retries at its next heartbeat).
func (s *Service) holdsStoredAssignment(ctx context.Context, jobID string, req *pb.HeartbeatRequest, latest store.AssignmentMeta) bool {
	gen := req.GetAppliedGeneration()
	switch {
	case gen == 0:
		return true
	case gen == latest.Generation:
		return req.GetAppliedPublishId() == latest.PublishID
	}
	m, err := s.deps.Store.AssignmentMetaAt(ctx, jobID, gen)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) {
			s.deps.Logger.WarnContext(ctx, "reading the held generation failed; no lease this heartbeat", "job_id", jobID, "generation", gen, "error", err)
		}
		return false
	}
	return req.GetAppliedPublishId() == m.PublishID
}

// notifyMembership wakes the job's leader. A failure is logged, not returned:
// the heartbeat itself succeeded and the leader's membership poll is the
// backstop.
func (s *Service) notifyMembership(ctx context.Context, jobID string) {
	s.notifyJob(ctx, jobID, store.JobEventMembership)
}

// notifyJob sends ev to the job's leader, logging a failure: the leader's
// poll and handoff timer are the backstop.
func (s *Service) notifyJob(ctx context.Context, jobID string, ev store.JobEvent) {
	if err := s.deps.Store.NotifyJob(ctx, jobID, ev); err != nil {
		s.deps.Logger.WarnContext(ctx, "notify job leader failed", "job_id", jobID, "event", string(ev), "error", err)
	}
}

// validateHeartbeat checks what a task reports, maps its requested state and
// returns when its incarnation started (zero when it did not say). now is
// the server's clock, which started_at is checked against.
func validateHeartbeat(req *pb.HeartbeatRequest, now time.Time) (store.TaskState, time.Time, error) {
	if err := validateIdentity(req.GetTaskId(), req.GetIncarnation()); err != nil {
		return "", time.Time{}, err
	}
	if req.GetAddress() == "" {
		return "", time.Time{}, svcerr.InvalidArgument("address is required")
	}
	if len(req.GetAddress()) > maxAddressLen {
		return "", time.Time{}, svcerr.InvalidArgument("address is too long")
	}
	if len(req.GetZone()) > maxZoneLen {
		return "", time.Time{}, svcerr.InvalidArgument("zone is too long")
	}
	if c := req.GetCapacity(); math.IsNaN(c) || math.IsInf(c, 0) || c < 0 {
		return "", time.Time{}, svcerr.InvalidArgument("capacity must be a finite number >= 0")
	}
	if err := validateLabels(req.GetLabels()); err != nil {
		return "", time.Time{}, err
	}
	startedAt, err := validateStartedAt(req.GetStartedAt(), now)
	if err != nil {
		return "", time.Time{}, err
	}
	switch req.GetState() {
	case pb.TaskState_TASK_STATE_UNSPECIFIED, pb.TaskState_TASK_STATE_ACTIVE:
		return store.TaskStateActive, startedAt, nil
	case pb.TaskState_TASK_STATE_DRAINING:
		return store.TaskStateDraining, startedAt, nil
	default:
		return "", time.Time{}, svcerr.InvalidArgument("unknown task state")
	}
}

// validateStartedAt converts a task's started_at and refuses one more than
// maxStartedAtSkew ahead of now. A missing one is the zero time.
func validateStartedAt(ts *timestamppb.Timestamp, now time.Time) (time.Time, error) {
	if ts == nil {
		return time.Time{}, nil
	}
	if err := ts.CheckValid(); err != nil {
		return time.Time{}, svcerr.InvalidArgument(fmt.Sprintf("started_at is invalid: %v", err))
	}
	t := ts.AsTime()
	if t.After(now.Add(maxStartedAtSkew)) {
		return time.Time{}, svcerr.InvalidArgument(fmt.Sprintf("started_at is more than %v in the future; check the task's clock", maxStartedAtSkew))
	}
	return t, nil
}

// validateLabels bounds the labels a task reports: they are rewritten to
// JSONB on every heartbeat.
func validateLabels(labels map[string]string) error {
	if len(labels) > maxLabels {
		return svcerr.InvalidArgument(fmt.Sprintf("at most %d labels are allowed", maxLabels))
	}
	for k, v := range labels {
		if k == "" {
			return svcerr.InvalidArgument("label keys must not be empty")
		}
		if len(k) > maxLabelKeyLen {
			return svcerr.InvalidArgument(fmt.Sprintf("label key is longer than %d bytes", maxLabelKeyLen))
		}
		if len(v) > maxLabelValueLen {
			return svcerr.InvalidArgument(fmt.Sprintf("value of label %q is longer than %d bytes", k, maxLabelValueLen))
		}
	}
	return nil
}

// validateIdentity checks the (task_id, incarnation) pair that names one task
// process.
func validateIdentity(taskID, incarnation string) error {
	if taskID == "" {
		return svcerr.InvalidArgument("task_id is required")
	}
	if len(taskID) > maxTaskIDLen {
		return svcerr.InvalidArgument("task_id is too long")
	}
	if incarnation == "" {
		return svcerr.InvalidArgument("incarnation is required")
	}
	if len(incarnation) > maxIncarnationLen {
		return svcerr.InvalidArgument("incarnation is too long")
	}
	return nil
}
