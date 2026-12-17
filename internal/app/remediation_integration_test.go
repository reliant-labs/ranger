package app_test

// End-to-end regressions cover a 1,500-task assignment delivered over the real
// stack, job recreation while clients watch, a history restore under a live
// leader, and two processes heartbeating under one task ID. They reuse the harness of
// controlplane_integration_test.go: real Postgres, the real composition
// graph, the real SDK.

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/reliant-labs/forge/pkg/pgtest"
	"github.com/reliant-labs/forge/pkg/testkit"

	assignmentsv1 "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/gen/services/jobs/v1/jobsv1connect"
	tasksv1 "github.com/reliant-labs/ranger/gen/services/tasks/v1"
	"github.com/reliant-labs/ranger/gen/services/tasks/v1/tasksv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/routing"
)

// encodingRecorder remembers the content encoding of every response it
// carries, so a test can see whether the server compressed a stream.
type encodingRecorder struct {
	base http.RoundTripper
	mu   sync.Mutex
	seen []string
}

func (e *encodingRecorder) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := e.base.RoundTrip(r)
	if err == nil {
		e.mu.Lock()
		e.seen = append(e.seen, resp.Header.Get("Connect-Content-Encoding"))
		e.mu.Unlock()
	}
	return resp, err
}

func (e *encodingRecorder) encodings() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.seen...)
}

// byteCounter counts the response body bytes (as sent: compressed) a
// transport carries.
type byteCounter struct {
	base http.RoundTripper
	n    atomic.Int64
}

func (c *byteCounter) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := c.base.RoundTrip(r)
	if err == nil {
		resp.Body = &countingBody{ReadCloser: resp.Body, n: &c.n}
	}
	return resp, err
}

type countingBody struct {
	io.ReadCloser
	n *atomic.Int64
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.n.Add(int64(n))
	return n, err
}

// openWatch opens a watch and returns a function reading its next
// assignment or delta (keepalives skipped).
func openWatch(ctx context.Context, t *testing.T, c assignmentsv1connect.AssignmentsServiceClient, req *assignmentsv1.WatchAssignmentRequest) func() *assignmentsv1.WatchAssignmentResponse {
	t.Helper()
	stream, err := c.WatchAssignment(ctx, req)
	if err != nil {
		t.Fatalf("WatchAssignment: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	return func() *assignmentsv1.WatchAssignmentResponse {
		t.Helper()
		for {
			msg, err := stream.Receive()
			if err != nil {
				t.Fatalf("watch receive: %v", err)
			}
			if msg.GetAssignment() != nil || msg.GetDelta() != nil {
				return msg
			}
		}
	}
}

// assignmentsClient is a raw assignments client with the given key and
// transport options.
func assignmentsClient(target, key string, rt http.RoundTripper, opts ...connecthttp.Option) assignmentsv1connect.AssignmentsServiceClient {
	hc := &http.Client{Transport: rt}
	c := connect.NewClient(connecthttp.NewTransport(hc, target, opts...), keyInterceptor(key))
	return assignmentsv1connect.NewAssignmentsServiceClient(c)
}

// firstAssignment opens a watch and returns the first assignment it carries.
func firstAssignment(ctx context.Context, t *testing.T, c assignmentsv1connect.AssignmentsServiceClient, job string) *sharedv1.Assignment {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 2*waitBudget)
	defer cancel()
	stream, err := c.WatchAssignment(ctx, &assignmentsv1.WatchAssignmentRequest{Job: &sharedv1.JobRef{Name: job}})
	if err != nil {
		t.Fatalf("WatchAssignment: %v", err)
	}
	defer func() { _ = stream.Close() }()
	for {
		msg, err := stream.Receive()
		if err != nil {
			t.Fatalf("watch receive: %v", err)
		}
		if a := msg.GetAssignment(); a != nil {
			return a
		}
	}
}

// TestLargeAssignmentOverWatch (review H1, test plan 2): a 1,500-task job at
// 150 ranges per task — 225,000 ranges — reaches watchers over the real
// Connect stack, gzip-compressed for a client that accepts it and
// uncompressed for one that does not, although the server's global response
// cap is set to 1 MiB: the assignments service has its own cap.
func TestLargeAssignmentOverWatch(t *testing.T) {
	testkit.Slow(t, "boots Postgres and a control-plane replica, registers 1,500 tasks and ships a 225,000-range assignment")
	ctx := t.Context()
	dsn, st := migratedDSN(t)
	const (
		nTasks   = 1500
		perTask  = 150
		jobName  = "big"
		globalTx = 1 << 20
	)
	// The leader bounds each step by what is left of its lease (90% of the
	// TTL, less up to a third since the last renewal), so startReplica's 2s
	// lease gives a step between 1.1s and 1.8s. Bootstrapping 225,000 ranges
	// and publishing their 2.5 MB took 1.3-1.6s under -race on four busy
	// cores: often cut off at the deadline and retried a poll later, and on a
	// busier machine cut off every time until the wait below gave up. This
	// test never fails a replica over, so a long lease costs it nothing and
	// gives the step room.
	tune := func(c *config.Config) {
		c.SendMaxBytes = globalTx
		c.GetRanger().LeaseTtl = durationpb.New(30 * time.Second)
	}

	// Create the job on a replica that is then stopped, so every task is
	// registered before any leader looks: the bootstrap covers all of them.
	a := startReplica(t, dsn, "replica-a", tune)
	admin, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "admin", Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	jobs, _ := clients(a.url, admin.Key)
	params, err := structpb.NewStruct(map[string]any{"bootstrap_ranges_per_task": float64(perTask), "split_ranges_per_task": float64(perTask)})
	if err != nil {
		t.Fatal(err)
	}
	created, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: jobName, Spec: &jobsv1.JobSpec{
		BalancerParams:    params,
		TaskTtl:           durationpb.New(30 * time.Minute), // registered once, live for the whole test
		RebalanceInterval: durationpb.New(time.Hour),
	}})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	jobID := created.GetJob().GetId()
	a.stop()

	started := time.Now()
	work := make(chan int)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for i := range work {
				_, err := st.Heartbeat(ctx, jobID, store.HeartbeatInput{
					TaskID:      fmt.Sprintf("big-%s-%04d", "statefulset-pod", i),
					Incarnation: fmt.Sprintf("%016x", i*7919),
					Address:     fmt.Sprintf("10.%d.%d.%d:9000", i/65536, (i/256)%256, i%256),
					Zone:        fmt.Sprintf("us-east-1%c", 'a'+rune(i%3)),
					StartedAt:   started,
				}, nil)
				if err != nil {
					t.Errorf("register task %d: %v", i, err)
					return
				}
			}
		})
	}
	for i := range nTasks {
		work <- i
	}
	close(work)
	wg.Wait()

	b := startReplica(t, dsn, "replica-b", tune)
	eventually(t, "the bootstrap of 1,500 tasks", func() bool {
		m, err := st.LatestAssignmentMeta(ctx, jobID)
		return err == nil && m.TaskCount == nTasks
	})
	meta, _ := st.LatestAssignmentMeta(ctx, jobID)
	if meta.RangeCount != nTasks*perTask {
		t.Fatalf("ranges = %d, want %d", meta.RangeCount, nTasks*perTask)
	}

	routingKey, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "router", Role: store.RoleRouter, JobID: jobID})
	if err != nil {
		t.Fatal(err)
	}
	big := connecthttp.WithReadMaxBytes(64 << 20)

	// A client accepting gzip (connect-go's default) gets it compressed.
	rec := &encodingRecorder{base: http.DefaultTransport}
	got := firstAssignment(ctx, t, assignmentsClient(b.url, routingKey.Key, rec, big), jobName)
	decoded, err := keyspace.FromProto(got)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(decoded.Tasks) != nTasks || len(decoded.Ranges) != nTasks*perTask {
		t.Fatalf("watched %d tasks / %d ranges, want %d / %d", len(decoded.Tasks), len(decoded.Ranges), nTasks, nTasks*perTask)
	}
	size := proto.Size(got)
	t.Logf("assignment of %d tasks x %d ranges: %d bytes encoded", nTasks, perTask, size)
	if size <= globalTx {
		t.Fatalf("assignment is only %d bytes; the test needs one above the global %d-byte cap", size, globalTx)
	}
	if encs := rec.encodings(); len(encs) == 0 || encs[0] != "gzip" {
		t.Errorf("watch stream content encodings = %v, want gzip", encs)
	}

	// A client refusing compression still receives it whole: the
	// assignments service's own send cap, not the 1 MiB global one, applies.
	plain := firstAssignment(ctx, t, assignmentsClient(b.url, routingKey.Key, http.DefaultTransport, big, connecthttp.WithCompressors()), jobName)
	if plain.GetGeneration() != got.GetGeneration() || proto.Size(plain) != size {
		t.Errorf("uncompressed watch got generation %d (%d bytes), want %d (%d bytes)", plain.GetGeneration(), proto.Size(plain), got.GetGeneration(), size)
	}
	resp, err := assignmentsClient(b.url, routingKey.Key, http.DefaultTransport, big).GetAssignment(ctx,
		&assignmentsv1.GetAssignmentRequest{Job: &sharedv1.JobRef{Name: jobName}})
	if err != nil || resp.GetAssignment().GetGeneration() != got.GetGeneration() {
		t.Errorf("GetAssignment = gen %d, %v", resp.GetAssignment().GetGeneration(), err)
	}

	// And the SDK, with its default limits, follows it.
	ck, err := routing.New(routing.Config{Config: rangerclient.Config{
		Target: b.url, APIKey: routingKey.Key, Job: rangerclient.Job{Name: jobName}, Logger: testkit.DiscardLogger(),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := ck.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ck.Close)
	eventually(t, "the SDK routing to receive the large assignment", func() bool {
		return ck.Assignment() != nil && len(ck.Assignment().Ranges) == nTasks*perTask
	})

	// Delta-encoded watches (docs/design/delta-watch.md): one task leaves,
	// and the next generation reaches a watcher that accepts deltas as one,
	// verified against the server's digest, at a fraction of the bytes a
	// watcher that does not accept them is sent.
	wctx, cancel := context.WithTimeout(ctx, 4*waitBudget)
	defer cancel()
	deltaWire, fullWire := &byteCounter{base: http.DefaultTransport}, &byteCounter{base: http.DefaultTransport}
	nextDelta := openWatch(wctx, t, assignmentsClient(b.url, routingKey.Key, deltaWire, big), &assignmentsv1.WatchAssignmentRequest{Job: &sharedv1.JobRef{Name: jobName}, AcceptDeltas: true})
	nextFull := openWatch(wctx, t, assignmentsClient(b.url, routingKey.Key, fullWire, big), &assignmentsv1.WatchAssignmentRequest{Job: &sharedv1.JobRef{Name: jobName}})
	first := nextDelta()
	base, err := keyspace.FromProto(first.GetAssignment())
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	baseDigest := base.Digest()
	if !bytes.Equal(first.GetAssignmentDigest(), baseDigest[:]) {
		t.Fatalf("first assignment's digest %x, want %x", first.GetAssignmentDigest(), baseDigest)
	}
	if m := nextFull(); m.GetAssignment() == nil || m.GetAssignmentDigest() != nil {
		t.Fatal("a watcher that does not accept deltas got something other than a bare full assignment")
	}
	deltaBefore, fullBefore := deltaWire.n.Load(), fullWire.n.Load()

	leaver := fmt.Sprintf("big-%s-%04d", "statefulset-pod", 0)
	if _, err := st.Deregister(ctx, jobID, leaver, fmt.Sprintf("%016x", 0), 0); err != nil {
		t.Fatalf("deregister %s: %v", leaver, err)
	}
	upd := nextDelta()
	if upd.GetDelta() == nil {
		t.Fatalf("the next generation reached the delta-accepting watcher whole")
	}
	next, nextDigest, err := keyspace.ApplyDelta(base, baseDigest, upd.GetDelta())
	if err != nil {
		t.Fatalf("apply delta: %v", err)
	}
	whole := nextFull().GetAssignment()
	want, err := keyspace.FromProto(whole)
	if err != nil {
		t.Fatal(err)
	}
	if next.Generation != want.Generation || nextDigest != want.Digest() {
		t.Fatalf("delta built generation %d, full assignment is %d; digests equal: %v", next.Generation, want.Generation, nextDigest == want.Digest())
	}
	if _, gone := next.Tasks[keyspace.TaskID(leaver)]; gone {
		t.Errorf("task %s is still in the assignment", leaver)
	}
	deltaBytes, fullBytes := deltaWire.n.Load()-deltaBefore, fullWire.n.Load()-fullBefore
	t.Logf("generation %d (one task of %d left; key churn %.4f): full %d bytes (%d on the wire, gzip), delta %d bytes (%d on the wire): %.2f%% of the wire bytes",
		want.Generation, nTasks, want.Stats.KeyChurn, proto.Size(whole), fullBytes, proto.Size(upd.GetDelta()), deltaBytes, 100*float64(deltaBytes)/float64(fullBytes))
	if deltaBytes*20 > fullBytes {
		t.Errorf("delta took %d wire bytes against %d for the full assignment; want under 5%%", deltaBytes, fullBytes)
	}
	// The SDK, accepting deltas by default, reaches the same assignment.
	eventually(t, "the SDK routing to follow the delta", func() bool {
		a := ck.Assignment()
		return a != nil && a.Generation == want.Generation && a.Digest() == want.Digest()
	})
}

// h2World is a job with rangelets and a router watching it by name, through
// a front proxy, on unscoped keys (a scoped key would authorize nothing once
// the job is recreated under a new id).
type h2World struct {
	t      *testing.T
	ctx    context.Context
	st     store.Service
	jobs   jobsv1connect.JobsServiceClient
	dsn    string
	admin  string
	jobID  string
	sls    map[string]*rangelet.Rangelet
	ck     *routing.Router
	keys   []string
	target string
}

func newH2World(t *testing.T, nRangelets int) *h2World {
	t.Helper()
	ctx := t.Context()
	dsn, st := migratedDSN(t)
	rep := startReplica(t, dsn, "replica-a")
	admin, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "admin", Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	jobs, _ := clients(rep.url, admin.Key)
	w := &h2World{t: t, ctx: ctx, st: st, jobs: jobs, dsn: dsn, admin: admin.Key, sls: map[string]*rangelet.Rangelet{}, target: rep.url}
	w.jobID = w.createJob()

	dp, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "tasks", Role: store.RoleDataplane})
	if err != nil {
		t.Fatal(err)
	}
	ckKey, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "router", Role: store.RoleRouter})
	if err != nil {
		t.Fatal(err)
	}
	base := rangerclient.Config{
		Target:  rep.url,
		Job:     rangerclient.Job{Name: "kv"},
		Logger:  testkit.DiscardLogger(),
		Backoff: rangerclient.Backoff{Initial: 20 * time.Millisecond, Max: 200 * time.Millisecond},
	}
	for i := range nRangelets {
		id := fmt.Sprintf("task-%d", i)
		cfg := base
		cfg.APIKey = dp.Key
		sl, err := rangelet.New(rangelet.Config{Config: cfg, TaskID: id, Address: fmt.Sprintf("10.0.0.%d:9000", i)})
		if err != nil {
			t.Fatal(err)
		}
		if err := sl.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sl.Close(context.WithoutCancel(ctx)) })
		w.sls[id] = sl
	}
	cfg := base
	cfg.APIKey = ckKey.Key
	if w.ck, err = routing.New(routing.Config{Config: cfg}); err != nil {
		t.Fatal(err)
	}
	if err := w.ck.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.ck.Close)
	w.keys = make([]string, 500)
	for i := range w.keys {
		w.keys[i] = fmt.Sprintf("user:%d", i)
	}
	return w
}

func (w *h2World) createJob() string {
	w.t.Helper()
	params, err := structpb.NewStruct(map[string]any{"bootstrap_ranges_per_task": 8.0})
	if err != nil {
		w.t.Fatal(err)
	}
	created, err := w.jobs.CreateJob(w.ctx, &jobsv1.CreateJobRequest{Name: "kv", Spec: &jobsv1.JobSpec{
		BalancerParams: params, RebalanceInterval: durationpb.New(time.Hour),
	}})
	if err != nil {
		w.t.Fatalf("CreateJob: %v", err)
	}
	return created.GetJob().GetId()
}

// converged reports whether the routing holds an assignment of jobID over every
// rangelet, every rangelet has applied the routing's generation, and every key
// routes to a rangelet that owns it.
func (w *h2World) converged(jobID string) bool {
	a := w.ck.Assignment()
	if a == nil || a.JobID != jobID || len(taskIDs(a)) != len(w.sls) {
		return false
	}
	for _, sl := range w.sls {
		if sl.Generation() != a.Generation || sl.Assignment() == nil || sl.Assignment().JobID != jobID {
			return false
		}
	}
	for _, k := range w.keys {
		r, ok := w.ck.RouteString(k)
		if !ok {
			return false
		}
		owner := w.sls[string(r.TaskID)]
		if owner == nil || !owner.OwnsString(k) {
			return false
		}
	}
	return true
}

// TestJobRecreatedWhileWatched (review H2 scenario A, test plan 3): a job
// deleted and recreated under the same name restarts its generations under
// a new job id. Watchers of the name end their streams (NotFound), redial,
// and accept the new job's assignment although its generation may be lower
// than the one they held; rangelets register into the new job.
func TestJobRecreatedWhileWatched(t *testing.T) {
	testkit.Slow(t, "boots Postgres and a control-plane replica, deletes and recreates a watched job")
	w := newH2World(t, 3)
	eventually(t, "convergence on the first job", func() bool { return w.converged(w.jobID) })
	oldID, oldGen := w.jobID, w.ck.Generation()

	if _, err := w.jobs.DeleteJob(w.ctx, &jobsv1.DeleteJobRequest{Id: oldID}); err != nil {
		t.Fatalf("DeleteJob: %v", err)
	}
	newID := w.createJob()
	if newID == oldID {
		t.Fatal("recreated job reused the old id")
	}
	eventually(t, "convergence on the recreated job", func() bool { return w.converged(newID) })
	t.Logf("old job %s at generation %d; recreated job %s at generation %d", oldID, oldGen, newID, w.ck.Generation())
}

// TestHistoryRestoredUnderLiveLeader (review H2 scenario B, test plan 3):
// the assignments table goes back to an older generation (a point-in-time
// restore) while a leader runs and everyone watches. The leader resumes above
// what the tasks applied, and every watcher converges on it.
func TestHistoryRestoredUnderLiveLeader(t *testing.T) {
	testkit.Slow(t, "boots Postgres and a control-plane replica, rewinds the assignment history under it")
	w := newH2World(t, 3)
	eventually(t, "convergence on the bootstrap", func() bool { return w.converged(w.jobID) })
	// One more generation, so there is history to lose: a task leaves.
	if err := w.sls["task-2"].Close(w.ctx); err != nil {
		t.Fatal(err)
	}
	delete(w.sls, "task-2")
	eventually(t, "convergence before the restore", func() bool { return w.converged(w.jobID) && w.ck.Generation() >= 2 })
	before := w.ck.Generation()

	// The "restore": only generation 1 survives.
	db, err := sql.Open(pgtest.DriverName, w.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(w.ctx, `DELETE FROM assignments WHERE job_id = $1 AND generation > 1`, w.jobID); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a generation above the pre-restore one, everywhere", func() bool {
		return w.converged(w.jobID) && w.ck.Generation() > before
	})
	latest, err := w.st.LatestGeneration(w.ctx, w.jobID)
	if err != nil || latest <= before {
		t.Errorf("stored latest = %d, %v; want above %d", latest, err, before)
	}
}

// TestDuplicateTaskIDBoundedGenerations (review M1, test plan 6): two
// processes heartbeating under one task id. The one that started later owns
// the id; the other is told it is superseded, and the job's generation count
// stays bounded instead of growing with every heartbeat.
func TestDuplicateTaskIDBoundedGenerations(t *testing.T) {
	testkit.Slow(t, "boots Postgres and a control-plane replica, flaps a task id for three seconds")
	ctx := t.Context()
	dsn, st := migratedDSN(t)
	rep := startReplica(t, dsn, "replica-a")
	admin, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "admin", Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	jobs, _ := clients(rep.url, admin.Key)
	created, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "kv", Spec: &jobsv1.JobSpec{RebalanceInterval: durationpb.New(time.Hour)}})
	if err != nil {
		t.Fatal(err)
	}
	jobID := created.GetJob().GetId()
	dp, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "tasks", Role: store.RoleDataplane, JobID: jobID})
	if err != nil {
		t.Fatal(err)
	}
	tasks := tasksv1connect.NewTasksServiceClient(connect.NewClient(connecthttp.NewTransport(http.DefaultClient, rep.url), keyInterceptor(dp.Key)))
	t0 := time.Now().Add(-time.Minute)
	heartbeat := func(inc, addr string, started time.Time) (*tasksv1.HeartbeatResponse, error) {
		return tasks.Heartbeat(ctx, &tasksv1.HeartbeatRequest{
			Job: &sharedv1.JobRef{Name: "kv"}, TaskId: "pod-0", Incarnation: inc, Address: addr, StartedAt: timestamppb.New(started),
		})
	}
	// A second, well-behaved task, so the job has an assignment throughout.
	if _, err := tasks.Heartbeat(ctx, &tasksv1.HeartbeatRequest{Job: &sharedv1.JobRef{Name: "kv"}, TaskId: "pod-1", Incarnation: "x", Address: "10.0.0.9:80"}); err != nil {
		t.Fatal(err)
	}
	if _, err := heartbeat("zombie", "10.0.0.1:80", t0); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a first assignment", func() bool { g, _ := st.LatestGeneration(ctx, jobID); return g > 0 })
	startGen, _ := st.LatestGeneration(ctx, jobID)

	// 60 rounds of both processes heartbeating, 50ms apart (about three
	// seconds, longer on a loaded machine; the bound below holds either way).
	var superseded atomic.Int64
	for range 60 {
		resp, err := heartbeat("zombie", "10.0.0.1:80", t0)
		if err != nil {
			t.Fatalf("zombie heartbeat: %v", err)
		}
		if resp.GetSuperseded() {
			superseded.Add(1)
		}
		if resp, err := heartbeat("replacement", "10.0.0.2:80", t0.Add(30*time.Second)); err != nil || resp.GetSuperseded() {
			t.Fatalf("replacement heartbeat = %v, %v; it must never be superseded", resp, err)
		}
		_, _ = tasks.Heartbeat(ctx, &tasksv1.HeartbeatRequest{Job: &sharedv1.JobRef{Name: "kv"}, TaskId: "pod-1", Incarnation: "x", Address: "10.0.0.9:80"})
		time.Sleep(50 * time.Millisecond)
	}
	endGen, _ := st.LatestGeneration(ctx, jobID)
	if superseded.Load() == 0 {
		t.Error("the older incarnation was never told it is superseded")
	}
	// Without ordering this would be two generations per round (~60 here).
	if n := endGen - startGen; n > 3 {
		t.Errorf("%d generations published while the task id flapped, want at most 3", n)
	}
	status, err := jobs.GetJobStatus(ctx, &jobsv1.GetJobStatusRequest{Job: &sharedv1.JobRef{Name: "kv"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, ts := range status.GetTasks() {
		if ts.GetTaskId() == "pod-0" && (ts.GetIncarnation() != "replacement" || ts.GetAddress() != "10.0.0.2:80") {
			t.Errorf("pod-0 = %+v, want the replacement", ts)
		}
	}
}
