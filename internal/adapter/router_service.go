package adapter

import (
	"context"

	connect "connectrpc.com/connect/v2"

	adapterv1 "github.com/reliant-labs/ranger/gen/ranger/adapter/v1"
	"github.com/reliant-labs/ranger/gen/ranger/adapter/v1/adapterv1connect"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// routerService is RouterService: the adapter's routing.Router.
type routerService struct {
	a *Adapter
}

var _ adapterv1connect.RouterServiceHandler = (*routerService)(nil)

var errNoAssignment = connect.NewError(connect.CodeUnavailable, "no assignment yet: the adapter has not received the job's first assignment")

func (s *routerService) Route(ctx context.Context, req *adapterv1.RouteRequest) (*adapterv1.RouteResponse, error) {
	c := s.a.core.Load()
	k, err := oneKey(req.GetKey(), c.prehashed)
	if err != nil {
		return nil, err
	}
	r, ok := c.router.RouteKey(k)
	if !ok {
		return nil, errNoAssignment
	}
	if r.LoadReplicated {
		metrics.AdapterHotRoutes(ctx, 1)
	}
	return &adapterv1.RouteResponse{Route: routeProto(r)}, nil
}

func (s *routerService) RouteBatch(ctx context.Context, req *adapterv1.RouteBatchRequest) (*adapterv1.RouteBatchResponse, error) {
	c := s.a.core.Load()
	keys, err := sliceKeys(req.GetKeys(), c.prehashed)
	if err != nil {
		return nil, err
	}
	out := &adapterv1.RouteBatchResponse{Routes: make([]*adapterv1.Route, len(keys))}
	var hot int64
	for i, k := range keys {
		r, ok := c.router.RouteKey(k)
		if !ok {
			return nil, errNoAssignment
		}
		if r.LoadReplicated {
			hot++
		}
		out.Routes[i] = routeProto(r)
	}
	if hot > 0 {
		metrics.AdapterHotRoutes(ctx, hot)
	}
	return out, nil
}

// WatchAssignment sends the newest routing table whenever it changes. A
// subscriber only flags that something changed; the stream reads the newest
// assignment when it is ready to send, so a slow client skips generations
// instead of queueing them.
func (s *routerService) WatchAssignment(ctx context.Context, req *adapterv1.WatchAssignmentRequest, stream adapterv1connect.RouterServiceWatchAssignmentServerStream) error {
	a := s.a
	if err := acquireWatcher(&a.assignmentWatchers, a.cfg.MaxWatchers); err != nil {
		return err
	}
	defer a.assignmentWatchers.Add(-1)
	metrics.AddAdapterWatchers(ctx, "assignment", 1)
	defer metrics.AddAdapterWatchers(ctx, "assignment", -1)

	c := a.core.Load()
	changed := make(chan struct{}, 1)
	cancel := c.router.OnChange(func(_, _ *keyspace.Assignment) {
		select {
		case changed <- struct{}{}:
		default:
		}
	})
	defer cancel()
	// Headers now, so a client that waits for them before reading (connect-go)
	// does not block until the first assignment.
	if err := stream.SendHeaders(); err != nil {
		return err
	}
	jobID, gen := req.GetKnownJobId(), req.GetKnownGeneration()
	for {
		select {
		case <-changed:
		case <-ctx.Done():
			return nil
		case <-a.closing:
			return nil
		}
		cur := c.router.Assignment()
		if cur == nil || (cur.JobID == jobID && cur.Generation == gen) {
			continue
		}
		resp := &adapterv1.WatchAssignmentResponse{JobId: cur.JobID, Generation: cur.Generation, Leased: cur.Leased, Prehashed: c.prehashed}
		if !req.GetSummaryOnly() {
			resp.Table = c.tables.get(cur)
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
		jobID, gen = cur.JobID, cur.Generation
	}
}

func (s *routerService) RecordLoad(_ context.Context, req *adapterv1.RouterServiceRecordLoadRequest) (*adapterv1.RouterServiceRecordLoadResponse, error) {
	a := s.a
	if !a.cfg.ReportLoad {
		msg := "load reporting is off: start the adapter with --report-load (router mode, a proxy-role key)"
		if a.cfg.Mode == ModeRangelet {
			msg = "in rangelet mode record load with RangeletService.RecordLoad; it is reported with the task's heartbeats"
		}
		return nil, connect.NewError(connect.CodeFailedPrecondition, msg)
	}
	c := a.core.Load()
	ss, err := samples(req.GetSamples(), c.prehashed)
	if err != nil {
		return nil, err
	}
	for _, sm := range ss {
		c.router.RecordLoadKey(sm.key, sm.cost)
	}
	return &adapterv1.RouterServiceRecordLoadResponse{Accepted: uint32(len(ss))}, nil
}

func (s *routerService) GetStatus(ctx context.Context, req *adapterv1.RouterServiceGetStatusRequest) (*adapterv1.RouterServiceGetStatusResponse, error) {
	a := s.a
	c := a.core.Load()
	if req.GetWaitReady() {
		var err error
		if c, err = a.waitCore(ctx); err != nil {
			return nil, err
		}
		if err := c.router.Ready(ctx); err != nil {
			return nil, waitError(ctx, err)
		}
	}
	out := &adapterv1.RouterServiceGetStatusResponse{
		Job:                a.label,
		ReportingLoad:      a.cfg.ReportLoad,
		Picker:             a.cfg.Picker,
		HotPicker:          a.cfg.HotPicker,
		AdapterIncarnation: a.incarnation,
	}
	if c == nil {
		return out, nil
	}
	out.Prehashed = c.prehashed
	if cur := c.router.Assignment(); cur != nil {
		out.Ready, out.JobId, out.Generation, out.Leased = true, cur.JobID, cur.Generation, cur.Leased
	}
	return out, nil
}
