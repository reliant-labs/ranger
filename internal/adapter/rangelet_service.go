package adapter

import (
	"context"
	"errors"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/timestamppb"

	adapterv1 "github.com/reliant-labs/ranger/gen/ranger/adapter/v1"
	"github.com/reliant-labs/ranger/gen/ranger/adapter/v1/adapterv1connect"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
)

// rangeletService is RangeletService: the adapter's rangelet.Rangelet, for
// an application that is a task of the job.
type rangeletService struct {
	a *Adapter
}

var _ adapterv1connect.RangeletServiceHandler = (*rangeletService)(nil)

func (s *rangeletService) Start(context.Context, *adapterv1.StartRequest) (*adapterv1.StartResponse, error) {
	if err := s.a.startRangelet(); err != nil {
		return nil, err
	}
	return &adapterv1.StartResponse{}, nil
}

func (s *rangeletService) GetStatus(ctx context.Context, req *adapterv1.RangeletServiceGetStatusRequest) (*adapterv1.RangeletServiceGetStatusResponse, error) {
	a := s.a
	c := a.core.Load()
	if req.GetWaitReady() {
		var err error
		if c, err = a.waitCore(ctx); err != nil {
			return nil, err
		}
		if !a.started.Load() {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "the task has not started: call Start first")
		}
		if err := c.sl.Ready(ctx); err != nil {
			return nil, waitError(ctx, err)
		}
	}
	out := &adapterv1.RangeletServiceGetStatusResponse{
		Started:            a.started.Load(),
		Registered:         a.registered.Load(),
		Draining:           a.draining.Load(),
		TaskId:             a.cfg.TaskID,
		Address:            a.cfg.Address,
		Job:                a.label,
		AdapterIncarnation: a.incarnation,
	}
	if c == nil {
		return out, nil
	}
	sl := c.sl
	out.Prehashed = c.prehashed
	out.Superseded = errors.Is(sl.Err(), rangelet.ErrSuperseded)
	out.Misrouted = sl.Misrouted()
	if cur := sl.Assignment(); cur != nil {
		out.Ready, out.JobId, out.Generation, out.Leased = true, cur.JobID, cur.Generation, cur.Leased
	}
	if t := sl.LeaseExpiry(); !t.IsZero() {
		out.LeaseExpiry = timestamppb.New(t)
	}
	for _, r := range sl.OwnedRanges() {
		out.OwnedFraction += r.Fraction()
	}
	return out, nil
}

func (s *rangeletService) Owns(_ context.Context, req *adapterv1.OwnsRequest) (*adapterv1.OwnsResponse, error) {
	c := s.a.core.Load()
	keys, err := sliceKeys(req.GetKeys(), c.prehashed)
	if err != nil {
		return nil, err
	}
	// Every answer of one call comes from one generation: the batch is
	// re-read if an assignment arrived while it was being answered, so
	// Generation describes all of them. A lease change does not move the
	// generation; every answer is still as of the moment it was read.
	out := &adapterv1.OwnsResponse{Owned: make([]bool, len(keys))}
	for range ownsAttempts {
		gen := c.sl.Generation()
		for i, k := range keys {
			out.Owned[i] = c.sl.OwnsKey(k)
		}
		if c.sl.Generation() == gen {
			out.Generation = gen
			return out, nil
		}
	}
	return nil, connect.NewError(connect.CodeAborted, "the assignment kept changing while Owns was answered; retry")
}

// ownsAttempts bounds how often one Owns call re-reads a batch that straddled
// an assignment change; assignments arrive seconds apart, so a second attempt
// virtually always settles it.
const ownsAttempts = 4

func (s *rangeletService) AcquireHandle(ctx context.Context, req *adapterv1.AcquireHandleRequest) (*adapterv1.AcquireHandleResponse, error) {
	c := s.a.core.Load()
	k, err := oneKey(req.GetKey(), c.prehashed)
	if err != nil {
		return nil, err
	}
	var h rangelet.Handle
	if req.GetWait() {
		if h, err = c.sl.WaitOwnsKey(ctx, k); err != nil && !errors.Is(err, rangelet.ErrNotOwner) {
			return nil, waitError(ctx, err)
		}
	} else {
		h = c.sl.HandleKey(k)
	}
	out := &adapterv1.AcquireHandleResponse{SliceKey: uint64(k), Generation: h.Generation()}
	if !h.Owned() {
		return out, nil
	}
	id, expires := c.handles.put(h)
	tok := h.Token()
	out.Owned, out.HandleId, out.ExpiresAt = true, id, timestamppb.New(expires)
	out.Token = &adapterv1.FencingToken{JobId: tok.JobID, Generation: tok.Generation}
	return out, nil
}

func (s *rangeletService) CheckHandle(_ context.Context, req *adapterv1.CheckHandleRequest) (*adapterv1.CheckHandleResponse, error) {
	h, ok := s.a.core.Load().handles.get(req.GetHandleId(), req.GetRelease())
	if !ok {
		return &adapterv1.CheckHandleResponse{}, nil
	}
	return &adapterv1.CheckHandleResponse{Known: true, Continuous: h.Continuous()}, nil
}

func (s *rangeletService) ReleaseHandles(_ context.Context, req *adapterv1.ReleaseHandlesRequest) (*adapterv1.ReleaseHandlesResponse, error) {
	if n := len(req.GetHandleIds()); n > MaxBatch {
		return nil, connect.NewError(connect.CodeInvalidArgument, "too many handle ids; at most 10000 per call")
	}
	s.a.core.Load().handles.release(req.GetHandleIds())
	return &adapterv1.ReleaseHandlesResponse{}, nil
}

func (s *rangeletService) OwnedRanges(context.Context, *adapterv1.OwnedRangesRequest) (*adapterv1.OwnedRangesResponse, error) {
	sl := s.a.core.Load().sl
	gen := sl.Generation()
	return &adapterv1.OwnedRangesResponse{Ranges: rangesProto(sl.OwnedRanges()), Generation: gen}, nil
}

// ownershipChange is one OnChange call handed to the stream.
type ownershipChange struct {
	acquired, released []keyspace.Range
	gen                uint64
}

// WatchOwnership forwards Rangelet.OnChange. The subscriber hands each change
// to the stream and blocks until the stream takes it, so while the client is
// slow the Rangelet combines later changes into one net difference — nothing
// queues in the adapter.
func (s *rangeletService) WatchOwnership(ctx context.Context, _ *adapterv1.WatchOwnershipRequest, stream adapterv1connect.RangeletServiceWatchOwnershipServerStream) error {
	a := s.a
	if err := acquireWatcher(&a.ownershipWatchers, a.cfg.MaxWatchers); err != nil {
		return err
	}
	defer a.ownershipWatchers.Add(-1)
	metrics.AddAdapterWatchers(ctx, "ownership", 1)
	defer metrics.AddAdapterWatchers(ctx, "ownership", -1)

	sl := a.core.Load().sl
	changes := make(chan ownershipChange)
	done := make(chan struct{})
	cancel := sl.OnChangeAt(func(gen uint64, acquired, released []keyspace.Range) {
		select {
		case changes <- ownershipChange{acquired: acquired, released: released, gen: gen}:
		case <-done:
		}
	})
	defer func() {
		close(done)
		cancel()
	}()
	// Headers now, so a client that waits for them before reading (connect-go)
	// does not block until the first change.
	if err := stream.SendHeaders(); err != nil {
		return err
	}
	initial := true
	for {
		select {
		case ch := <-changes:
			if err := stream.Send(&adapterv1.WatchOwnershipResponse{
				Acquired: rangesProto(ch.acquired), Released: rangesProto(ch.released), Generation: ch.gen, Initial: initial,
			}); err != nil {
				return err
			}
			initial = false
		case <-ctx.Done():
			return nil
		case <-a.closing:
			return nil
		}
	}
}

func (s *rangeletService) RecordLoad(_ context.Context, req *adapterv1.RangeletServiceRecordLoadRequest) (*adapterv1.RangeletServiceRecordLoadResponse, error) {
	c := s.a.core.Load()
	ss, err := samples(req.GetSamples(), c.prehashed)
	if err != nil {
		return nil, err
	}
	for _, sm := range ss {
		c.sl.RecordLoadKey(sm.key, sm.cost)
	}
	return &adapterv1.RangeletServiceRecordLoadResponse{Accepted: uint32(len(ss))}, nil
}

// Drain joins the shared drain. With wait it returns when the drain is over
// (the ranges moved away and the linger passed, or the drain timed out) or
// the call's deadline passes; released says whether the task then served
// nothing.
func (s *rangeletService) Drain(ctx context.Context, req *adapterv1.DrainRequest) (*adapterv1.DrainResponse, error) {
	a := s.a
	done := a.startDrain()
	if req.GetWait() {
		select {
		case <-done:
		case <-ctx.Done():
			return nil, ctxError(ctx)
		}
	}
	sl := a.core.Load().sl
	released := !a.started.Load() || (sl.Generation() > 0 && len(sl.OwnedRanges()) == 0)
	return &adapterv1.DrainResponse{Released: released}, nil
}
