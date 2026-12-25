package jobs

import (
	"context"
	"errors"
	"sort"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/loadsource"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// GetJobStatus reports a job's leader, current generation and balance, and
// each task's liveness, range count and load. Callable by an admin or by a
// data-plane or routing key valid for the job. Task incarnations are filled in
// only for an admin: an incarnation is what Deregister takes.
func (s *Service) GetJobStatus(
	ctx context.Context,
	req *pb.GetJobStatusRequest,
) (*pb.GetJobStatusResponse, error) {
	job, p, err := access.Job(ctx, s.deps.Store, req.GetJob())
	if err != nil {
		return nil, err
	}
	settings, err := jobspec.Resolve(job.Spec, s.deps.Config.GetRanger())
	if err != nil {
		return nil, svcerr.Wrap(err)
	}

	resp := &pb.GetJobStatusResponse{Job: jobToWire(job)}
	if p.Role != store.RoleAdmin {
		// Labels are automation metadata (the operator's ownership markers
		// among them); a data-plane key reads the job, not who manages it.
		resp.Job.Labels = nil
	}

	lease, err := s.deps.Store.GetLease(ctx, job.ID)
	switch {
	case err == nil:
		if !lease.Expired {
			resp.Leader = lease.Holder
			resp.LeaderStatus = leaderStatus(lease, settings.MinTasks)
		}
	case !errors.Is(err, store.ErrNotFound):
		return nil, svcerr.Wrap(err)
	}

	var rangeCounts map[string]uint32
	pa, meta, err := s.deps.Store.LatestAssignment(ctx, job.ID)
	switch {
	case err == nil:
		resp.Generation = pa.GetGeneration()
		resp.GenerationCreatedAt = timestamppb.New(meta.CreatedAt)
		resp.Stats = pa.GetStats()
		if rangeCounts, err = countRangesPerTask(pa); err != nil {
			return nil, svcerr.Wrap(err)
		}
	case !errors.Is(err, store.ErrNotFound):
		return nil, svcerr.Wrap(err)
	}

	tasks, err := s.deps.Store.ListTasks(ctx, job.ID)
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	// Each task's load is its rate over the window the rangelet load source
	// balances on, so the status shows what the balancer sees.
	maxAge := s.deps.Config.GetRanger().GetLoadReportMaxAge().AsDuration()
	if maxAge <= 0 {
		maxAge = store.DefaultLoadReportRetention
	}
	window, err := loadsource.LoadWindow(settings.LoadSourceParams, settings.RebalanceInterval, maxAge)
	if err != nil || settings.LoadSource != loadsource.Default {
		window = min(settings.RebalanceInterval, maxAge)
	}
	reports, err := s.deps.Store.ListLoadReports(ctx, job.ID, window)
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	loads := loadRates(reports)

	sort.Slice(tasks, func(i, j int) bool { return tasks[i].TaskID < tasks[j].TaskID })
	for _, t := range tasks {
		ts := &pb.TaskStatus{
			TaskId:          t.TaskID,
			Address:         t.Address,
			Zone:            t.Zone,
			Capacity:        t.Capacity,
			Live:            t.HeartbeatAge < settings.TaskTTL,
			Draining:        t.State == store.TaskStateDraining,
			LastHeartbeatAt: timestamppb.New(t.LastHeartbeatAt),
			Load:            loads[t.TaskID],
		}
		if p.SeesIncarnations() {
			ts.Incarnation = t.Incarnation
		}
		ts.RangeCount = rangeCounts[t.TaskID]
		resp.Tasks = append(resp.Tasks, ts)
	}
	return resp, nil
}

// leaderStatus is what a live lease's holder last reported about its loop.
// A quarantine or a wait for minTasks (spec.min_tasks) that has ended by the
// database's clock (the report is up to a third of the lease TTL old) is not
// shown.
func leaderStatus(l store.Lease, minTasks int) *pb.LeaderStatus {
	rep := l.Report
	out := &pb.LeaderStatus{
		LeadingSince:    timestamppb.New(l.AcquiredAt),
		Epoch:           l.Epoch,
		LastStepOutcome: rep.LastStepOutcome,
		ReportedAt:      optionalTime(rep.ReportedAt),
		LastStepAt:      optionalTime(rep.LastStepAt),
		LastProgressAt:  optionalTime(rep.LastProgressAt),
	}
	if !rep.QuarantinedUntil.IsZero() && rep.QuarantinedUntil.After(l.ReadAt) {
		out.QuarantinedUntil, out.QuarantineReason = timestamppb.New(rep.QuarantinedUntil), rep.QuarantineReason
	}
	if minTasks > 0 && rep.LastStepOutcome == metrics.StepAwaitingMin && rep.AwaitingPublishBy.After(l.ReadAt) {
		out.AwaitingTasks = &pb.AwaitingTasks{
			MinTasks:      uint32(minTasks),
			EligibleTasks: uint32(rep.AwaitingHave),
			PublishBy:     timestamppb.New(rep.AwaitingPublishBy),
		}
	}
	return out
}

// optionalTime is t on the wire, nil when zero.
func optionalTime(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

// countRangesPerTask counts, in one pass over the assignment's ranges, how
// many ranges each task holds a replica of. A range counts once per task even
// if (in a malformed assignment) it lists the task twice.
func countRangesPerTask(pa *sharedv1.Assignment) (map[string]uint32, error) {
	a, err := keyspace.FromProto(pa)
	if err != nil {
		return nil, err
	}
	counts := make(map[string]uint32, len(a.Tasks))
	for i := range a.Ranges {
		reps := a.Ranges[i].Replicas
		for j, r := range reps {
			if dupInPrefix(reps, j) {
				continue
			}
			counts[string(r.Task)]++
		}
	}
	return counts, nil
}

// dupInPrefix reports whether reps[j]'s task already appears before j.
func dupInPrefix(reps []keyspace.Replica, j int) bool {
	for k := 0; k < j; k++ {
		if reps[k].Task == reps[j].Task {
			return true
		}
	}
	return false
}

// loadRates is each task's reported load as a per-second rate over the
// windows of its reports: total load over total reported time. Reports with
// an empty window are skipped.
func loadRates(reports []store.LoadReport) map[string]float64 {
	load, secs := map[string]float64{}, map[string]float64{}
	for _, r := range reports {
		window := r.WindowEnd.Sub(r.WindowStart).Seconds()
		if window <= 0 {
			continue
		}
		for _, rl := range keyspace.LoadFromProto(r.Report) {
			load[r.TaskID] += rl.Load
		}
		secs[r.TaskID] += window
	}
	out := make(map[string]float64, len(secs))
	for task, sec := range secs {
		out[task] = load[task] / sec
	}
	return out
}

// jobToWire projects a store job onto the wire message.
func jobToWire(j store.Job) *pb.Job {
	m := &pb.Job{
		Id:          j.ID,
		Namespace:   j.Namespace,
		Name:        j.Name,
		Description: j.Description,
		Spec:        j.Spec,
		Labels:      j.Labels,
	}
	if !j.CreatedAt.IsZero() {
		m.CreatedAt = timestamppb.New(j.CreatedAt)
	}
	if !j.UpdatedAt.IsZero() {
		m.UpdatedAt = timestamppb.New(j.UpdatedAt)
	}
	return m
}
