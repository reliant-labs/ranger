package assignments

import (
	"context"
	"time"

	"github.com/reliant-labs/forge/pkg/svcerr"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	assignmentsv1connect "github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	"github.com/reliant-labs/ranger/internal/handlers/access"
)

// defaultKeepaliveInterval is the watch keepalive interval when the config
// leaves it unset.
const defaultKeepaliveInterval = 15 * time.Second

// keepaliveInterval is how long a watch may stay quiet before it sends a
// Keepalive.
func (s *Service) keepaliveInterval() time.Duration {
	if d := s.deps.Config.GetRanger().GetWatchKeepaliveInterval().AsDuration(); d > 0 {
		return d
	}
	return defaultKeepaliveInterval
}

// WatchAssignment streams a job's assignment. The first assignment is sent at
// once when the caller does not already hold it: known_job_id names another
// job than the one the name resolves to now (it was deleted and recreated),
// or the generation is above known_generation. After that it sends whenever
// the distributor's latest differs from what was last sent — a higher
// generation, a LOWER one (the history was restored) or another job id. A
// watcher that falls behind skips to the newest assignment. When nothing was
// sent for the keepalive interval it sends a Keepalive so a silently dead
// stream is detectable. The stream ends with NotFound when the job is
// deleted (clients redial and re-resolve the name), and cleanly when the
// client goes away or the server drains; clients redial.
func (s *Service) WatchAssignment(
	ctx context.Context,
	req *pb.WatchAssignmentRequest,
	stream assignmentsv1connect.AssignmentsServiceWatchAssignmentServerStream,
) error {
	job, principal, err := access.Job(ctx, s.deps.Store, req.GetJob())
	if err != nil {
		return err
	}
	sub, err := s.deps.Distributor.Subscribe(ctx, job.ID, principal.Key())
	if err != nil {
		return svcerr.Wrap(err)
	}
	defer sub.Close()

	if err := stream.SendHeaders(); err != nil {
		return err
	}
	interval := s.keepaliveInterval()
	timer := time.NewTimer(interval)
	defer timer.Stop()

	var (
		seen    bool   // a non-nil assignment has been looked at
		lastJob string // what the client holds or was last sent
		lastGen uint64
	)
	for {
		if a := sub.Latest(); a != nil {
			send := false
			if !seen {
				seen = true
				known := req.GetKnownJobId()
				send = (known != "" && known != a.GetJobId()) || a.GetGeneration() > req.GetKnownGeneration()
			} else {
				send = a.GetGeneration() != lastGen || a.GetJobId() != lastJob
			}
			lastJob, lastGen = a.GetJobId(), a.GetGeneration()
			if send {
				if err := stream.Send(&pb.WatchAssignmentResponse{Event: &pb.WatchAssignmentResponse_Assignment{Assignment: a}}); err != nil {
					return err
				}
				resetTimer(timer, interval)
			}
		}
		select {
		case <-sub.C():
		case <-timer.C:
			ka := &pb.Keepalive{LatestGeneration: sub.Latest().GetGeneration(), Interval: durationpb.New(interval)}
			if err := stream.Send(&pb.WatchAssignmentResponse{Event: &pb.WatchAssignmentResponse_Keepalive{Keepalive: ka}}); err != nil {
				return err
			}
			timer.Reset(interval)
		case <-sub.Done():
			return svcerr.Wrap(sub.Err())
		case <-ctx.Done():
			return nil
		}
	}
}

// resetTimer restarts t for d, draining a tick that fired meanwhile.
func resetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}
