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
	meta, err := s.deps.Store.LatestAssignmentMeta(ctx, job.ID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, svcerr.Wrap(err)
	}
	if err := loadreport.Validate(req.GetLoad(), meta.RangeCount, now); err != nil {
		return nil, svcerr.Wrap(err)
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
	}
	return resp, nil
}

// notifyMembership wakes the job's leader. A failure is logged, not returned:
// the heartbeat itself succeeded and the leader's membership poll is the
// backstop.
func (s *Service) notifyMembership(ctx context.Context, jobID string) {
	if err := s.deps.Store.NotifyJob(ctx, jobID, store.JobEventMembership); err != nil {
		s.deps.Logger.WarnContext(ctx, "notify job of membership change failed", "job_id", jobID, "error", err)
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
