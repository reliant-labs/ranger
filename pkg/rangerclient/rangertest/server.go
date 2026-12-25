// Package rangertest is an in-process fake Ranger server for testing code
// that uses pkg/routing, pkg/rangelet or pkg/rangerclient.
//
// A test pushes assignments with Publish, and can then watch what the SDK did:
// which heartbeats and load reports arrived, who deregistered. It can also
// end watch streams (KillStreams) or take the server down and bring it back
// (Stop, Restart) to exercise the SDK's fail-static behaviour.
//
// The fake implements the real wire API over HTTP (Connect), so the code
// under test uses its production transport.
package rangertest

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	assignmentsv1 "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	loadv1 "github.com/reliant-labs/ranger/gen/services/load/v1"
	"github.com/reliant-labs/ranger/gen/services/load/v1/loadv1connect"
	tasksv1 "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	"github.com/reliant-labs/ranger/gen/services/tasks/v1/tasksv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// TB is the part of testing.TB the fake needs; *testing.T and *testing.B
// satisfy it. Passing nil is allowed: Close is then the caller's job.
type TB interface {
	Helper()
	Cleanup(func())
}

// Option configures New.
type Option func(*Server)

// WithAPIKey makes the server reject calls that do not carry key in the
// X-API-Key header.
func WithAPIKey(key string) Option { return func(s *Server) { s.apiKey = key } }

// WithHeartbeatInterval sets the interval returned in every
// HeartbeatResponse and ReportLoadResponse (default 50ms, so tests run fast).
func WithHeartbeatInterval(d time.Duration) Option {
	return func(s *Server) { s.hbInterval = d }
}

// WithKeepaliveInterval makes every watch stream send a keepalive (carrying
// the latest generation and announcing d as the interval) whenever it has
// been idle for d, like the real server. The default is no keepalives, so
// tests of a stalled stream (SetLatest) are not redialed by one.
func WithKeepaliveInterval(d time.Duration) Option {
	return func(s *Server) { s.kaInterval = d }
}

// WithManualKeepalives makes watch streams announce d as the keepalive
// interval but send keepalives only when the test calls SendKeepalive, so a
// test controls exactly when a client hears one. It overrides
// WithKeepaliveInterval's automatic sending.
func WithManualKeepalives(d time.Duration) Option {
	return func(s *Server) { s.kaInterval, s.kaManual = d, true }
}

// WithLeases makes the server behave as a job with CONSISTENCY_MODE_LEASED:
// every heartbeat response carries a lease valid for d (from the task's
// send), with min_generation and job id from SetLeaseFence (0 and the latest
// assignment's job id by default), and a heartbeat that is not lease_aware is
// refused with FailedPrecondition. Publish Leased assignments (set
// keyspace.Assignment.Leased, or use Leased) to exercise the SDK's LEASED
// rules.
func WithLeases(d time.Duration) Option { return func(s *Server) { s.leaseFor = d } }

// WithoutDeltas makes the server behave like one that predates delta-encoded
// watches: it ignores accept_deltas and always sends full assignments, with
// no digest. By default, like the real server, it sends a watcher that
// accepts deltas each full assignment with its digest and later ones as
// deltas against what the watcher holds.
func WithoutDeltas() Option { return func(s *Server) { s.noDeltas = true } }

// Server is a fake Ranger server. All methods are safe for concurrent use.
type Server struct {
	apiKey     string
	hbInterval time.Duration
	kaInterval time.Duration
	kaManual   bool
	leaseFor   time.Duration
	leaseFence uint64
	leaseJob   string
	leaseHold  bool
	noDeltas   bool

	mu      sync.Mutex
	srv     *httptest.Server
	addr    string
	latest  *keyspace.Assignment
	streams map[*stream]struct{}

	hbErr       error
	keepalives  int
	superseded  bool
	muted       bool
	hangHB      bool
	hangDereg   bool
	released    chan struct{} // closed and replaced by ReleaseHangs
	heartbeats  []Heartbeat
	loadReports []LoadReport
	loadErr     error
	hangLoad    bool
	deregs      []*tasksv1.DeregisterRequest
	watches     []*assignmentsv1.WatchAssignmentRequest
	notify      chan struct{} // closed and replaced on every recorded event

	// Delta-encoded watches: assignments recently sent, by digest (so a
	// redial's known_digest names one), what was sent, and deltas still to
	// corrupt.
	sent       map[keyspace.Digest]*keyspace.Assignment
	sentOrder  []keyspace.Digest
	fullsSent  int
	deltasSent int
	corrupt    int
	badDigests int
	baseless   int
}

// Heartbeat is one heartbeat the server received.
type Heartbeat struct {
	Request    *tasksv1.HeartbeatRequest
	ReceivedAt time.Time
}

// LoadReport is one router load report the server received.
type LoadReport struct {
	Request    *loadv1.ReportLoadRequest
	ReceivedAt time.Time
}

// event is one assignment queued for a stream.
type event struct{ a *keyspace.Assignment }

type stream struct {
	ka   chan struct{} // manual keepalive requests
	out  chan event
	kill chan struct{}
	once sync.Once

	// accept is the watcher's accept_deltas (and the server sends deltas);
	// held is what it holds as far as the stream knows, nil for nothing or
	// unknown content.
	accept bool
	held   *keyspace.Assignment
	digest keyspace.Digest
	// sinceFull counts the deltas the watcher has had since its last full
	// assignment, seeded from its request.
	sinceFull int
}

func (st *stream) end() { st.once.Do(func() { close(st.kill) }) }

// New starts a fake server listening on a loopback port. It is closed when
// tb finishes.
func New(tb TB, opts ...Option) *Server {
	s := &Server{
		hbInterval: 50 * time.Millisecond,
		streams:    make(map[*stream]struct{}),
		sent:       make(map[keyspace.Digest]*keyspace.Assignment),
		notify:     make(chan struct{}),
		released:   make(chan struct{}),
	}
	for _, o := range opts {
		o(s)
	}
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		panic(fmt.Sprintf("rangertest: listen: %v", err))
	}
	s.addr = l.Addr().String()
	s.serve(l)
	if tb != nil {
		tb.Helper()
		tb.Cleanup(s.Close)
	}
	return s
}

func (s *Server) serve(l net.Listener) {
	srv := connect.NewServer(s.authInterceptor)
	assignmentsv1connect.RegisterAssignmentsServiceHandler(srv, assignmentsHandler{s})
	tasksv1connect.RegisterTasksServiceHandler(srv, tasksHandler{s})
	loadv1connect.RegisterLoadServiceHandler(srv, loadHandler{s})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	hs := httptest.NewUnstartedServer(mux)
	hs.Listener = l
	hs.Start()
	s.mu.Lock()
	s.srv = hs
	s.mu.Unlock()
}

func (s *Server) authInterceptor(next connect.ServerFunc) connect.ServerFunc {
	return func(ctx context.Context, spec connect.Spec, st connect.ServerStream) error {
		if s.apiKey != "" {
			info, ok := connect.CallInfoForServerContext(ctx)
			if !ok || info.RequestHeader().Get(rangerclient.APIKeyHeader) != s.apiKey {
				return connect.NewError(connect.CodeUnauthenticated, "bad or missing API key")
			}
		}
		return next(ctx, spec, st)
	}
}

// URL is the server's base URL, valid across Stop/Restart.
func (s *Server) URL() string { return "http://" + s.addr }

// Config returns a rangerclient.Config pointed at the server, for job
// "test/job", with a short backoff so redials are quick and logs discarded.
// Adjust the result as needed.
func (s *Server) Config() rangerclient.Config {
	return rangerclient.Config{
		Target:  s.URL(),
		APIKey:  s.apiKey,
		Job:     rangerclient.Job{Namespace: "test", Name: "job"},
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Backoff: rangerclient.Backoff{Initial: 5 * time.Millisecond, Max: 20 * time.Millisecond},
	}
}

// Close stops the server for good: no further calls are served and open
// streams end.
func (s *Server) Close() { s.Stop() }

// Stop makes the server unreachable (connections refused) and aborts open
// streams, like a crashed server. Restart brings it back on the same
// address with its state intact. Stop on a stopped server is a no-op.
func (s *Server) Stop() {
	s.mu.Lock()
	hs := s.srv
	s.srv = nil
	s.mu.Unlock()
	if hs == nil {
		return
	}
	s.KillStreams()
	// http.Server.Close stops accepting and then closes every connection.
	// hs.CloseClientConnections closes only those open so far, and hs.Close
	// then waits for any request a later one carries, such as a watch that a
	// client has just redialed.
	_ = hs.Config.Close()
	hs.Close() // waits for the handlers to return
}

// Restart brings a Stopped server back on its original address. It fails
// if the port was taken meanwhile.
func (s *Server) Restart() error {
	s.mu.Lock()
	running := s.srv != nil
	s.mu.Unlock()
	if running {
		return nil
	}
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", s.addr)
	if err != nil {
		return fmt.Errorf("rangertest: restart on %s: %w", s.addr, err)
	}
	s.serve(l)
	return nil
}

// Publish makes a the server's latest assignment and sends it to every open
// watch stream. New watchers whose known generation is older receive it on
// connect.
func (s *Server) Publish(a *keyspace.Assignment) {
	s.mu.Lock()
	s.latest = a
	s.mu.Unlock()
	s.Push(a)
}

// SetLatest makes a the server's latest assignment, which new watch streams
// and heartbeat responses report, without sending it to open streams. It
// simulates a watch stream that has stalled.
func (s *Server) SetLatest(a *keyspace.Assignment) {
	s.mu.Lock()
	s.latest = a
	s.mu.Unlock()
}

// Push sends a to every open watch stream as-is, without making it the
// latest assignment. Use it to deliver stale or out-of-order generations.
func (s *Server) Push(a *keyspace.Assignment) {
	s.mu.Lock()
	targets := make([]*stream, 0, len(s.streams))
	for st := range s.streams {
		targets = append(targets, st)
	}
	s.mu.Unlock()
	s.mu.Lock()
	muted := s.muted
	s.mu.Unlock()
	if muted {
		return
	}
	for _, st := range targets {
		select {
		case st.out <- event{a: a}:
		case <-st.kill:
		}
	}
}

// MuteStreams makes open and future watch streams send nothing at all (no
// assignments, no keepalives) while muted, though they stay open: a stream
// that has silently died. Unmute resumes it; assignments published while
// muted are not replayed to streams that were open.
func (s *Server) MuteStreams(muted bool) {
	s.mu.Lock()
	s.muted = muted
	s.mu.Unlock()
}

// SupersedeHeartbeats makes every Heartbeat answer superseded=true without
// applying it, as the real server does for an incarnation that a newer one
// replaced (false restores normal service). The heartbeats are still
// recorded.
func (s *Server) SupersedeHeartbeats(superseded bool) {
	s.mu.Lock()
	s.superseded = superseded
	s.mu.Unlock()
}

// HangHeartbeats makes Heartbeat block, after recording the request, until
// the caller gives up or ReleaseHangs is called (false stops hanging new
// calls), like a replica that accepted the call and then stalled.
func (s *Server) HangHeartbeats(hang bool) {
	s.mu.Lock()
	s.hangHB = hang
	s.mu.Unlock()
}

// HangDeregistrations is HangHeartbeats for Deregister.
func (s *Server) HangDeregistrations(hang bool) {
	s.mu.Lock()
	s.hangDereg = hang
	s.mu.Unlock()
}

// ReleaseHangs unblocks every call currently held by HangHeartbeats,
// HangDeregistrations or HangLoadReports.
func (s *Server) ReleaseHangs() {
	s.mu.Lock()
	close(s.released)
	s.released = make(chan struct{})
	s.mu.Unlock()
}

// Latest returns the most recently Published assignment, or nil.
func (s *Server) Latest() *keyspace.Assignment {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.latest
}

// KillStreams ends every open watch stream cleanly, as a draining server
// does. Clients are expected to redial.
func (s *Server) KillStreams() {
	s.mu.Lock()
	for st := range s.streams {
		st.end()
	}
	s.mu.Unlock()
}

// SetLeaseFence sets the min_generation (and, when jobID is not empty, the
// job id) of the leases heartbeats grant from now on (WithLeases).
func (s *Server) SetLeaseFence(minGeneration uint64, jobID string) {
	s.mu.Lock()
	s.leaseFence, s.leaseJob = minGeneration, jobID
	s.mu.Unlock()
}

// WithholdLeases makes heartbeats succeed without granting a lease (true),
// so a task's held lease runs out on schedule: the way to force a lapse
// while everything else keeps working. false grants leases again.
func (s *Server) WithholdLeases(hold bool) {
	s.mu.Lock()
	s.leaseHold = hold
	s.mu.Unlock()
}

// FailHeartbeats makes Heartbeat return err (nil restores normal service).
// Failed heartbeats are still recorded.
func (s *Server) FailHeartbeats(err error) {
	s.mu.Lock()
	s.hbErr = err
	s.mu.Unlock()
}

// SetHeartbeatInterval changes the interval returned from now on.
func (s *Server) SetHeartbeatInterval(d time.Duration) {
	s.mu.Lock()
	s.hbInterval = d
	s.mu.Unlock()
}

// FailLoadReports makes ReportLoad return err (nil restores normal service).
// The reports are still recorded.
func (s *Server) FailLoadReports(err error) {
	s.mu.Lock()
	s.loadErr = err
	s.mu.Unlock()
}

// HangLoadReports makes ReportLoad block, after recording the request, until
// the caller gives up or ReleaseHangs is called (false stops hanging new
// calls).
func (s *Server) HangLoadReports(hang bool) {
	s.mu.Lock()
	s.hangLoad = hang
	s.mu.Unlock()
}

// LoadReports returns every router load report received so far, oldest first.
func (s *Server) LoadReports() []LoadReport {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]LoadReport(nil), s.loadReports...)
}

// WaitLoadReports blocks until at least n router load reports have been
// received.
func (s *Server) WaitLoadReports(ctx context.Context, n int) ([]LoadReport, error) {
	err := s.WaitFor(ctx, func() bool { return len(s.LoadReports()) >= n })
	return s.LoadReports(), err
}

// Heartbeats returns every heartbeat received so far, oldest first.
func (s *Server) Heartbeats() []Heartbeat {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Heartbeat(nil), s.heartbeats...)
}

// Deregistrations returns every Deregister request received so far.
func (s *Server) Deregistrations() []*tasksv1.DeregisterRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*tasksv1.DeregisterRequest(nil), s.deregs...)
}

// WatchRequests returns every WatchAssignment request received so far; the
// KnownGeneration and KnownJobId of each show what the client resumed from.
func (s *Server) WatchRequests() []*assignmentsv1.WatchAssignmentRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*assignmentsv1.WatchAssignmentRequest(nil), s.watches...)
}

// KeepalivesSent is how many keepalives the server has sent across all watch
// streams (see WithKeepaliveInterval).
func (s *Server) KeepalivesSent() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keepalives
}

// OpenStreams is the number of watch streams currently open.
func (s *Server) OpenStreams() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.streams)
}

// WaitFor blocks until cond, evaluated whenever the server records an event
// (heartbeat, deregistration, watch request, stream open or close), reports
// true, or ctx ends. It is how tests wait without sleeping.
func (s *Server) WaitFor(ctx context.Context, cond func() bool) error {
	for {
		s.mu.Lock()
		ch := s.notify
		s.mu.Unlock()
		if cond() {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return fmt.Errorf("rangertest: condition not met: %w", ctx.Err())
		}
	}
}

// WaitHeartbeats blocks until at least n heartbeats have been received.
func (s *Server) WaitHeartbeats(ctx context.Context, n int) ([]Heartbeat, error) {
	err := s.WaitFor(ctx, func() bool { return len(s.Heartbeats()) >= n })
	return s.Heartbeats(), err
}

// WaitStreams blocks until exactly n watch streams are open.
func (s *Server) WaitStreams(ctx context.Context, n int) error {
	return s.WaitFor(ctx, func() bool { return s.OpenStreams() == n })
}

// WaitWatchRequests blocks until at least n watch requests were received.
func (s *Server) WaitWatchRequests(ctx context.Context, n int) error {
	return s.WaitFor(ctx, func() bool { return len(s.WatchRequests()) >= n })
}

// WaitDeregistrations blocks until at least n Deregister calls arrived.
func (s *Server) WaitDeregistrations(ctx context.Context, n int) error {
	return s.WaitFor(ctx, func() bool { return len(s.Deregistrations()) >= n })
}

// signal wakes WaitFor callers; s.mu must be held.
func (s *Server) signal() {
	close(s.notify)
	s.notify = make(chan struct{})
}

type assignmentsHandler struct{ s *Server }

func (h assignmentsHandler) GetAssignment(context.Context, *assignmentsv1.GetAssignmentRequest) (*assignmentsv1.GetAssignmentResponse, error) {
	a := h.s.Latest()
	if a == nil {
		return nil, connect.NewError(connect.CodeNotFound, "no assignment yet")
	}
	p, err := a.ToProto()
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err.Error())
	}
	return &assignmentsv1.GetAssignmentResponse{Assignment: p}, nil
}

func (h assignmentsHandler) WatchAssignment(ctx context.Context, req *assignmentsv1.WatchAssignmentRequest, out assignmentsv1connect.AssignmentsServiceWatchAssignmentServerStream) error {
	s := h.s
	st := &stream{ka: make(chan struct{}, 64), out: make(chan event, 1024), kill: make(chan struct{})}
	s.mu.Lock()
	st.accept = req.GetAcceptDeltas() && !s.noDeltas
	if d := req.GetKnownDigest(); st.accept && len(d) == len(st.digest) {
		copy(st.digest[:], d)
		if a := s.sent[st.digest]; a != nil && a.JobID == req.GetKnownJobId() && a.Generation == req.GetKnownGeneration() {
			st.held = a
			st.sinceFull = int(min(req.GetDeltasSinceFull(), resyncAfter))
		}
	}
	s.streams[st] = struct{}{}
	s.watches = append(s.watches, proto.Clone(req).(*assignmentsv1.WatchAssignmentRequest))
	latest, interval, manual := s.latest, s.kaInterval, s.kaManual
	s.signal()
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.streams, st)
		s.signal()
		s.mu.Unlock()
	}()

	if err := out.SendHeaders(); err != nil {
		return err
	}
	// Same rule as the real server: send the current assignment when the
	// caller holds another job's, or an older generation.
	if latest != nil && ((req.GetKnownJobId() != "" && req.GetKnownJobId() != latest.JobID) || latest.Generation > req.GetKnownGeneration()) {
		if err := s.sendAssignment(out, st, latest); err != nil {
			return err
		}
	}
	// A keepalive is due one interval after the last message of any kind, so
	// the timer is re-armed after every send: a ticker plus an elapsed-time
	// check would skip a tick that lands a hair early and double the gap.
	var tick <-chan time.Time
	var idle *time.Timer
	if interval > 0 && !manual {
		idle = time.NewTimer(interval)
		defer idle.Stop()
		tick = idle.C
	}
	rearm := func() {
		if idle != nil {
			idle.Reset(interval)
		}
	}
	for {
		select {
		case ev := <-st.out:
			if err := s.sendAssignment(out, st, ev.a); err != nil {
				return err
			}
			if idle != nil && !idle.Stop() {
				select {
				case <-idle.C:
				default:
				}
			}
			rearm()
		case <-st.ka:
			s.mu.Lock()
			muted := s.muted
			s.mu.Unlock()
			if muted {
				continue
			}
			if err := s.sendKeepalive(out, interval); err != nil {
				return err
			}
			if idle != nil && !idle.Stop() {
				select {
				case <-idle.C:
				default:
				}
			}
			rearm()
		case <-tick:
			s.mu.Lock()
			muted := s.muted
			s.mu.Unlock()
			if muted {
				rearm()
				continue
			}
			if err := s.sendKeepalive(out, interval); err != nil {
				return err
			}
			rearm()
		case <-st.kill:
			return nil
		case <-ctx.Done():
			return nil
		}
	}
}

// sendKeepalive sends one keepalive carrying the latest generation, and
// counts it once it is on the wire.
func (s *Server) sendKeepalive(out assignmentsv1connect.AssignmentsServiceWatchAssignmentServerStream, interval time.Duration) error {
	s.mu.Lock()
	latest := s.latest
	s.mu.Unlock()
	ka := &assignmentsv1.Keepalive{Interval: durationpb.New(interval)}
	if latest != nil {
		ka.LatestGeneration = latest.Generation
	}
	if err := out.Send(&assignmentsv1.WatchAssignmentResponse{Event: &assignmentsv1.WatchAssignmentResponse_Keepalive{Keepalive: ka}}); err != nil {
		return err
	}
	s.mu.Lock()
	s.keepalives++
	s.signal()
	s.mu.Unlock()
	return nil
}

// SendKeepalive makes every open watch stream send one keepalive now. It
// works on any server; WithManualKeepalives makes it the only source. Wait for
// KeepalivesSent to see it delivered.
func (s *Server) SendKeepalive() {
	s.mu.Lock()
	targets := make([]*stream, 0, len(s.streams))
	for st := range s.streams {
		targets = append(targets, st)
	}
	s.mu.Unlock()
	for _, st := range targets {
		select {
		case st.ka <- struct{}{}:
		default:
		}
	}
}

// resyncAfter is how many deltas in a row the server sends a watcher, across
// its streams, before a full assignment again (the real server's every-64th
// resync).
const resyncAfter = 64

// sendAssignment sends a to one stream: as a delta when the watcher accepts
// them and holds an earlier generation of the same job, whole otherwise (with
// its digest to a delta-accepting watcher, every resyncAfter deltas, and
// whenever the delta cannot be computed), like the real server.
func (s *Server) sendAssignment(out assignmentsv1connect.AssignmentsServiceWatchAssignmentServerStream, st *stream, a *keyspace.Assignment) error {
	s.mu.Lock()
	muted := s.muted
	baseless := s.baseless > 0
	if baseless {
		s.baseless--
	}
	s.mu.Unlock()
	if muted {
		return nil
	}
	if baseless {
		// A delta against an assignment nobody holds, to any stream: a
		// misbehaving server. What the watcher holds does not change.
		digest := a.Digest()
		s.count(true)
		return out.Send(&assignmentsv1.WatchAssignmentResponse{Event: &assignmentsv1.WatchAssignmentResponse_Delta{Delta: &sharedv1.AssignmentDelta{
			JobId: a.JobID, BaseGeneration: a.Generation - 1, BaseDigest: make([]byte, len(digest)),
			Generation: a.Generation, Digest: digest[:],
		}}})
	}
	p, err := a.ToProto()
	if err != nil {
		return connect.NewError(connect.CodeInternal, err.Error())
	}
	if !st.accept {
		s.count(false)
		return out.Send(&assignmentsv1.WatchAssignmentResponse{Event: &assignmentsv1.WatchAssignmentResponse_Assignment{Assignment: p}})
	}
	digest := a.Digest()
	s.remember(digest, a)
	held, heldDigest := st.held, st.digest
	// A watcher ignores a lower or equal generation of the job it holds, so
	// sending one does not change what it holds.
	if held == nil || held.JobID != a.JobID || a.Generation > held.Generation {
		st.held, st.digest = a, digest
	}
	if held != nil && held.JobID == a.JobID && a.Generation > held.Generation && st.sinceFull < resyncAfter {
		// A delta that cannot be computed falls back to the full assignment.
		if d, err := keyspace.NewDelta(held, a, heldDigest, digest); err == nil {
			s.mu.Lock()
			if s.corrupt > 0 {
				s.corrupt--
				d.Digest[0] ^= 0xff
			}
			s.mu.Unlock()
			st.sinceFull++
			s.count(true)
			return out.Send(&assignmentsv1.WatchAssignmentResponse{Event: &assignmentsv1.WatchAssignmentResponse_Delta{Delta: d}})
		}
	}
	st.sinceFull = 0
	sent := digest
	s.mu.Lock()
	if s.badDigests > 0 {
		s.badDigests--
		sent[0] ^= 0xff
	}
	s.mu.Unlock()
	s.count(false)
	return out.Send(&assignmentsv1.WatchAssignmentResponse{
		Event:            &assignmentsv1.WatchAssignmentResponse_Assignment{Assignment: p},
		AssignmentDigest: sent[:],
	})
}

// maxRemembered bounds how many sent assignments the fake keeps by digest.
const maxRemembered = 64

func (s *Server) remember(d keyspace.Digest, a *keyspace.Assignment) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sent[d]; ok {
		return
	}
	s.sent[d] = a
	s.sentOrder = append(s.sentOrder, d)
	if len(s.sentOrder) > maxRemembered {
		delete(s.sent, s.sentOrder[0])
		s.sentOrder = s.sentOrder[1:]
	}
}

func (s *Server) count(delta bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if delta {
		s.deltasSent++
	} else {
		s.fullsSent++
	}
	s.signal()
}

// AssignmentsSent reports how many assignments the server has sent on watch
// streams, whole and as deltas.
func (s *Server) AssignmentsSent() (full, deltas int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fullsSent, s.deltasSent
}

// CorruptDeltas makes the next n deltas sent carry a wrong digest, so the
// client's verification fails: the way to exercise its fallback to a full
// assignment.
func (s *Server) CorruptDeltas(n int) {
	s.mu.Lock()
	s.corrupt += n
	s.mu.Unlock()
}

// CorruptAssignmentDigests makes the next n full assignments sent to
// delta-accepting watchers carry a wrong assignment_digest, as a server that
// digests assignments differently would.
func (s *Server) CorruptAssignmentDigests(n int) {
	s.mu.Lock()
	s.badDigests += n
	s.mu.Unlock()
}

// SendBaselessDeltas makes the next n assignments sent, on any stream, go out
// as deltas against an assignment nobody holds — to watchers that did not ask
// for deltas too — as a misbehaving server would.
func (s *Server) SendBaselessDeltas(n int) {
	s.mu.Lock()
	s.baseless += n
	s.mu.Unlock()
}

func (assignmentsHandler) ListGenerations(context.Context, *assignmentsv1.ListGenerationsRequest) (*assignmentsv1.ListGenerationsResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, "not implemented by rangertest")
}

func (assignmentsHandler) RequestRebalance(context.Context, *assignmentsv1.RequestRebalanceRequest) (*assignmentsv1.RequestRebalanceResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, "not implemented by rangertest")
}

type tasksHandler struct{ s *Server }

func (h tasksHandler) Heartbeat(ctx context.Context, req *tasksv1.HeartbeatRequest) (*tasksv1.HeartbeatResponse, error) {
	s := h.s
	s.mu.Lock()
	s.heartbeats = append(s.heartbeats, Heartbeat{Request: proto.Clone(req).(*tasksv1.HeartbeatRequest), ReceivedAt: time.Now()})
	s.signal()
	hang, released := s.hangHB, s.released
	s.mu.Unlock()
	if hang {
		select {
		case <-released:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hbErr != nil {
		return nil, s.hbErr
	}
	if s.leaseFor > 0 && !req.GetLeaseAware() {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "job uses consistency LEASED; the task does not honor leases")
	}
	resp := &tasksv1.HeartbeatResponse{
		HeartbeatInterval: durationpb.New(s.hbInterval),
		TaskTtl:           durationpb.New(3 * s.hbInterval),
		Superseded:        s.superseded,
	}
	if s.latest != nil {
		resp.LatestGeneration = s.latest.Generation
	}
	if s.leaseFor > 0 && !s.superseded && !s.leaseHold {
		job := s.leaseJob
		if job == "" && s.latest != nil {
			job = s.latest.JobID
		}
		resp.Lease = &tasksv1.Lease{ValidFor: durationpb.New(s.leaseFor), MinGeneration: s.leaseFence, JobId: job}
	}
	return resp, nil
}

type loadHandler struct{ s *Server }

func (h loadHandler) ReportLoad(ctx context.Context, req *loadv1.ReportLoadRequest) (*loadv1.ReportLoadResponse, error) {
	s := h.s
	s.mu.Lock()
	s.loadReports = append(s.loadReports, LoadReport{Request: proto.Clone(req).(*loadv1.ReportLoadRequest), ReceivedAt: time.Now()})
	s.signal()
	hang, released := s.hangLoad, s.released
	s.mu.Unlock()
	if hang {
		select {
		case <-released:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.loadErr != nil {
		return nil, s.loadErr
	}
	resp := &loadv1.ReportLoadResponse{ReportInterval: durationpb.New(s.hbInterval)}
	if s.latest != nil {
		resp.LatestGeneration = s.latest.Generation
	}
	return resp, nil
}

func (h tasksHandler) Deregister(ctx context.Context, req *tasksv1.DeregisterRequest) (*tasksv1.DeregisterResponse, error) {
	s := h.s
	s.mu.Lock()
	s.deregs = append(s.deregs, proto.Clone(req).(*tasksv1.DeregisterRequest))
	s.signal()
	hang, released := s.hangDereg, s.released
	s.mu.Unlock()
	if hang {
		select {
		case <-released:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &tasksv1.DeregisterResponse{}, nil
}
