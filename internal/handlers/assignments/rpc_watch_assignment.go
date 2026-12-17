package assignments

import (
	"context"
	"time"

	"github.com/reliant-labs/forge/pkg/svcerr"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	assignmentsv1connect "github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	"github.com/reliant-labs/ranger/internal/distributor"
	"github.com/reliant-labs/ranger/internal/handlers/access"
	"github.com/reliant-labs/ranger/internal/metrics"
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
//
// A caller that sets accept_deltas gets each full assignment with its digest
// and, when the distributor has them, deltas against what it holds instead
// (docs/design/delta-watch.md): the stream tracks the job, generation and
// digest the caller holds and asks the distributor's version for a plan.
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

	w := watch{stream: stream, accept: req.GetAcceptDeltas()}
	w.held.JobID = req.GetKnownJobId()
	w.held.Generation = req.GetKnownGeneration()
	if d := req.GetKnownDigest(); w.accept && len(d) == len(w.held.Digest) {
		copy(w.held.Digest[:], d)
		w.held.HasDigest = true
		// The periodic resync counts the caller's deltas across streams,
		// so a caller whose streams are recycled is still resynced.
		w.sinceFull = int(min(req.GetDeltasSinceFull(), distributor.ResyncAfter))
	}
	var (
		seen    bool   // a non-nil assignment has been looked at
		lastJob string // what the client holds or was last sent
		lastGen uint64
	)
	for {
		if v := sub.Version(); v != nil {
			a := v.Wire()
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
				if err := w.send(ctx, v); err != nil {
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

// watch is one stream's view of what its caller holds.
type watch struct {
	stream assignmentsv1connect.AssignmentsServiceWatchAssignmentServerStream
	accept bool
	// held is what the caller holds, as far as the stream knows: what it
	// said when it dialed, then each assignment sent that it applies. A
	// caller ignores a lower or equal generation of the job it holds (after
	// a restore), so such a one leaves held alone. A caller that ignored
	// anything else (a job it left) fails the next delta's base check and
	// redials.
	held distributor.Held
	// sinceFull counts deltas the caller has received since its last full
	// assignment: seeded from the request, then counted on this stream.
	sinceFull int
}

// send brings the caller to v: nothing when it holds v already, deltas when
// it accepts them and v's plan has some (all but the last marked
// more_follows, so the caller installs only the end), a full assignment
// otherwise.
func (w *watch) send(ctx context.Context, v *distributor.Version) error {
	a := v.Wire()
	digest, hasDigest := v.Digest()
	if a.GetJobId() != w.held.JobID || a.GetGeneration() > w.held.Generation {
		defer func() {
			w.held = distributor.Held{JobID: a.GetJobId(), Generation: a.GetGeneration(), Digest: digest, HasDigest: hasDigest}
		}()
	}
	if !w.accept {
		metrics.RecordWatchSent(ctx, metrics.WatchSentFull, v.Size())
		return w.stream.Send(&pb.WatchAssignmentResponse{Event: &pb.WatchAssignmentResponse_Assignment{Assignment: a}})
	}
	plan := v.Plan(w.held, w.sinceFull)
	if plan.Fallback == "" {
		// An empty plan: it holds v already (after a restore it ignored,
		// the history came back to what it holds), and is sent nothing.
		for i, d := range plan.Deltas {
			resp := &pb.WatchAssignmentResponse{Event: &pb.WatchAssignmentResponse_Delta{Delta: d}, MoreFollows: i < len(plan.Deltas)-1}
			if err := w.stream.Send(resp); err != nil {
				return err
			}
		}
		if len(plan.Deltas) > 0 {
			w.sinceFull += len(plan.Deltas)
			metrics.RecordWatchDelta(ctx, plan.Bytes, v.Size())
		}
		return nil
	}
	if plan.Fallback != "" {
		metrics.RecordWatchDeltaFallback(ctx, plan.Fallback)
	}
	metrics.RecordWatchSent(ctx, metrics.WatchSentFull, v.Size())
	resp := &pb.WatchAssignmentResponse{Event: &pb.WatchAssignmentResponse_Assignment{Assignment: a}}
	if hasDigest {
		resp.AssignmentDigest = digest[:]
	}
	w.sinceFull = 0
	return w.stream.Send(resp)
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
