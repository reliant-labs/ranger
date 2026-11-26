package jobs

import (
	"context"
	"errors"
	"sort"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/reliant-labs/forge/pkg/svcerr"

	pb "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// GetJobStatus reports a job's leader, current generation and balance, and
// each task's liveness, slice count and load. Callable by an admin or by a
// data-plane or clerk key valid for the job. Task incarnations are filled in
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

	lease, err := s.deps.Store.GetLease(ctx, job.ID)
	switch {
	case err == nil:
		if !lease.Expired {
			resp.Leader = lease.Holder
		}
	case !errors.Is(err, store.ErrNotFound):
		return nil, svcerr.Wrap(err)
	}

	var sliceCounts map[string]uint32
	pa, meta, err := s.deps.Store.LatestAssignment(ctx, job.ID)
	switch {
	case err == nil:
		resp.Generation = pa.GetGeneration()
		resp.GenerationCreatedAt = timestamppb.New(meta.CreatedAt)
		resp.Stats = pa.GetStats()
		if sliceCounts, err = countSlicesPerTask(pa); err != nil {
			return nil, svcerr.Wrap(err)
		}
	case !errors.Is(err, store.ErrNotFound):
		return nil, svcerr.Wrap(err)
	}

	tasks, err := s.deps.Store.ListTasks(ctx, job.ID)
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	reports, err := s.deps.Store.ListLoadReports(ctx, job.ID)
	if err != nil {
		return nil, svcerr.Wrap(err)
	}
	loads := make(map[string]float64, len(reports))
	for _, r := range reports {
		loads[r.TaskID] = loadRate(r)
	}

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
		ts.SliceCount = sliceCounts[t.TaskID]
		resp.Tasks = append(resp.Tasks, ts)
	}
	return resp, nil
}

// countSlicesPerTask counts, in one pass over the assignment's slices, how
// many slices each task holds a replica of. A slice counts once per task even
// if (in a malformed assignment) it lists the task twice.
func countSlicesPerTask(pa *sharedv1.Assignment) (map[string]uint32, error) {
	a, err := keyspace.FromProto(pa)
	if err != nil {
		return nil, err
	}
	counts := make(map[string]uint32, len(a.Tasks))
	for i := range a.Slices {
		reps := a.Slices[i].Replicas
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

// loadRate is a task's reported load as a per-second rate over its report's
// window; 0 when the window is empty.
func loadRate(r store.LoadReport) float64 {
	window := r.WindowEnd.Sub(r.WindowStart).Seconds()
	if window <= 0 {
		return 0
	}
	var sum float64
	for _, rl := range keyspace.LoadFromProto(r.Report) {
		sum += rl.Load
	}
	return sum / window
}

// jobToWire projects a store job onto the wire message.
func jobToWire(j store.Job) *pb.Job {
	m := &pb.Job{
		Id:          j.ID,
		Namespace:   j.Namespace,
		Name:        j.Name,
		Description: j.Description,
		Spec:        j.Spec,
	}
	if !j.CreatedAt.IsZero() {
		m.CreatedAt = timestamppb.New(j.CreatedAt)
	}
	if !j.UpdatedAt.IsZero() {
		m.UpdatedAt = timestamppb.New(j.UpdatedAt)
	}
	return m
}
