package app_test

// The control plane end to end, in process: real Postgres, the real
// composition graph (API listener with forge's auth chain and API keys,
// assigner, distributor, handlers), and the real SDK — four rangelets and a
// routing — talking to it over HTTP through a switchable front proxy, so a
// second replica can take over when the first stops.

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/reliant-labs/forge/pkg/lifecyclekit"
	"github.com/reliant-labs/forge/pkg/migratekit"
	"github.com/reliant-labs/forge/pkg/orm"
	"github.com/reliant-labs/forge/pkg/pgtest"
	"github.com/reliant-labs/forge/pkg/serverkit"
	"github.com/reliant-labs/forge/pkg/testkit"

	forgedb "github.com/reliant-labs/ranger/db"
	assignmentsv1 "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/gen/services/jobs/v1/jobsv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/app"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/routing"
)

const waitBudget = 10 * time.Second

// replica is one running control-plane process.
type replica struct {
	url  string
	stop func()
}

// startReplica runs the server root of the composition graph against dsn on a
// loopback port until stop (or the test's end). tune adjusts the test config
// before the replica starts.
func startReplica(t *testing.T, dsn, name string, tune ...func(*config.Config)) *replica {
	t.Helper()
	port, err := pgtest.ReserveLoopbackPort()
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Defaults()
	cfg.Port = int32(port) //nolint:gosec // a loopback port
	cfg.DatabaseUrl = dsn
	cfg.Environment = "development"
	cfg.JwtSigningMethod = "HS256"
	cfg.JwtSecret = "integration-test-secret-that-is-long-enough"
	cfg.PprofAddr = ""
	cfg.PreStopDelay = durationpb.New(-time.Millisecond)
	cfg.ShutdownTimeout = durationpb.New(5 * time.Second)
	cfg.RateLimitRps = 10000
	cfg.RateLimitBurst = 10000
	r := cfg.GetRanger()
	r.ReplicaId = name
	r.HeartbeatInterval = durationpb.New(200 * time.Millisecond)
	r.TaskTtl = durationpb.New(time.Second)
	r.LeaseTtl = durationpb.New(2 * time.Second)
	r.SweepInterval = durationpb.New(100 * time.Millisecond)
	r.MembershipPollInterval = durationpb.New(time.Second)
	r.DistributorPollInterval = durationpb.New(500 * time.Millisecond)
	r.WatchKeepaliveInterval = durationpb.New(time.Second)
	for _, f := range tune {
		f(cfg)
	}

	skCfg := serverkit.Config{
		Addr:            fmt.Sprintf("127.0.0.1:%d", port),
		ServiceName:     "ranger-test",
		Environment:     cfg.Environment,
		DatabaseURL:     dsn,
		ReadMaxBytes:    int(cfg.ReadMaxBytes),
		SendMaxBytes:    int(cfg.SendMaxBytes),
		PreStopDelay:    cfg.PreStopDelay.AsDuration(),
		ShutdownTimeout: cfg.ShutdownTimeout.AsDuration(),
	}
	skCfg.Normalize()
	out := io.Writer(io.Discard)
	if os.Getenv("RANGER_TEST_LOG") != "" { // debugging aid: RANGER_TEST_LOG=1
		out = os.Stderr
	}
	logger := slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug})).With("replica", name)
	drainer := serverkit.NewDrainer(skCfg)
	drainer.Logger = logger
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	g := &app.Graph{
		Ctx: ctx, Cfg: cfg, Log: logger, ServerCfg: skCfg,
		Probes: &serverkit.Probes{Drainer: drainer, Logger: logger},
	}
	done := make(chan error, 1)
	go func() { done <- g.RunServer(ctx, lifecyclekit.Policy{Drainer: drainer, Logger: logger}) }()

	rep := &replica{url: "http://" + skCfg.Addr}
	stopped := false
	rep.stop = func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		if err := testkit.Receive(t, name+" shutdown", done, testkit.Within(15*time.Second)); err != nil {
			t.Errorf("replica %s: RunServer = %v", name, err)
		}
	}
	t.Cleanup(rep.stop)
	eventually(t, name+" ready", func() bool {
		resp, err := http.Get(rep.url + "/readyz") //nolint:noctx // a probe in a test
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	return rep
}

// eventually re-checks cond on a short tick until it holds.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(waitBudget)
	for !cond() {
		select {
		case <-tick.C:
		case <-deadline:
			t.Fatalf("timed out after %s waiting for %s", waitBudget, what)
		}
	}
}

// front is a reverse proxy whose backend can be switched, standing in for the
// Service in front of the replicas.
type front struct {
	srv     *httptest.Server
	backend atomic.Pointer[url.URL]
}

func newFront(t *testing.T) *front {
	f := &front{}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(f.backend.Load())
		},
		FlushInterval: -1, // stream watch responses as they are written
		// A backend going away mid-test is the point; do not log it.
		ErrorLog: log.New(io.Discard, "", 0),
	}
	f.srv = httptest.NewServer(proxy)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *front) point(r *replica) {
	u, _ := url.Parse(r.url)
	f.backend.Store(u)
}

func keyInterceptor(key string) connect.ClientInterceptor {
	return func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			if info, ok := connect.CallInfoForClientContext(ctx); ok {
				info.RequestHeader().Set(rangerclient.APIKeyHeader, key)
			}
			return next(ctx, spec)
		}
	}
}

func clients(target, key string) (jobsv1connect.JobsServiceClient, assignmentsv1connect.AssignmentsServiceClient) {
	c := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, target), keyInterceptor(key))
	return jobsv1connect.NewJobsServiceClient(c), assignmentsv1connect.NewAssignmentsServiceClient(c)
}

// migratedDSN is a fresh database with the project's migrations applied.
func migratedDSN(t *testing.T) (string, store.Service) {
	t.Helper()
	dsn, cleanup, err := pgtest.NewURL()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	db, err := sql.Open(pgtest.DriverName, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := migratekit.AutoMigrate(forgedb.Source(), forgedb.SourceDir)(db, testkit.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	client, err := orm.NewClientWithDB(db, "postgres")
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.New(store.Deps{DB: client, Logger: testkit.DiscardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	return dsn, st
}

func taskIDs(a *keyspace.Assignment) []string {
	if a == nil {
		return nil
	}
	var out []string
	for id := range a.Tasks {
		out = append(out, string(id))
	}
	sort.Strings(out)
	return out
}

func TestControlPlaneEndToEnd(t *testing.T) {
	testkit.Slow(t, "boots Postgres and two control-plane replicas, runs four rangelets through membership changes and a leader handoff")
	ctx := t.Context()
	dsn, st := migratedDSN(t)

	a := startReplica(t, dsn, "replica-a")
	fr := newFront(t)
	fr.point(a)

	admin, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "admin", Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	jobs, _ := clients(fr.srv.URL, admin.Key)
	params, err := structpb.NewStruct(map[string]any{"bootstrap_ranges_per_task": 8.0, "move_churn": 0.3})
	if err != nil {
		t.Fatal(err)
	}
	created, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "kv", Spec: &jobsv1.JobSpec{
		BalancerParams:    params,
		RebalanceInterval: durationpb.New(time.Hour), // only requested rebalances here
	}})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	jobID := created.GetJob().GetId()
	if ns := created.GetJob().GetNamespace(); ns != "default" {
		t.Errorf("namespace stored as %q, want default", ns)
	}
	dp, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "kv-dataplane", Role: store.RoleDataplane, JobID: jobID})
	if err != nil {
		t.Fatal(err)
	}
	// A dataplane key may not administer.
	dpJobs, dpAssign := clients(fr.srv.URL, dp.Key)
	if _, err := dpJobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "nope"}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("dataplane CreateJob = %v, want permission_denied", err)
	}

	base := rangerclient.Config{
		Target:  fr.srv.URL,
		APIKey:  dp.Key,
		Job:     rangerclient.Job{Name: "kv"},
		Logger:  testkit.DiscardLogger(),
		Backoff: rangerclient.Backoff{Initial: 20 * time.Millisecond, Max: 200 * time.Millisecond},
	}
	sls := map[string]*rangelet.Rangelet{}
	for i := range 4 {
		id := fmt.Sprintf("task-%d", i)
		sl, err := rangelet.New(rangelet.Config{Config: base, TaskID: id, Address: fmt.Sprintf("10.0.0.%d:9000", i)})
		if err != nil {
			t.Fatal(err)
		}
		if err := sl.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sl.Close(context.WithoutCancel(ctx)) })
		sls[id] = sl
	}
	ck, err := routing.New(routing.Config{Config: base})
	if err != nil {
		t.Fatal(err)
	}
	if err := ck.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ck.Close)

	// 1. Bootstrap (and any join that followed) covers every task.
	eventually(t, "an assignment over all four tasks", func() bool { return len(taskIDs(ck.Assignment())) == 4 })

	// 2. The routing routes every key to the rangelet that owns it.
	keys := make([]string, 2000)
	for i := range keys {
		keys[i] = fmt.Sprintf("user:%d", i)
	}
	assertRouting := func(label string) {
		t.Helper()
		gen := ck.Generation()
		for _, sl := range sls {
			wctx, cancel := context.WithTimeout(ctx, waitBudget)
			if err := sl.WaitGeneration(wctx, gen); err != nil {
				t.Fatalf("%s: %s never reached generation %d: %v", label, sl.TaskID(), gen, err)
			}
			cancel()
		}
		for _, k := range keys {
			r, ok := ck.RouteString(k)
			if !ok {
				t.Fatalf("%s: no route for %q", label, k)
			}
			owner := sls[string(r.TaskID)]
			if owner == nil {
				t.Fatalf("%s: %q routed to unknown task %q", label, k, r.TaskID)
			}
			if !owner.OwnsString(k) {
				t.Fatalf("%s: %q routed to %s, which does not own it (gen %d vs %d)", label, k, r.TaskID, ck.Generation(), owner.Generation())
			}
		}
	}
	assertRouting("after bootstrap")

	// 3. Skewed load + RequestRebalance lowers the imbalance.
	hot := sls["task-0"]
	for _, k := range keys {
		for id, sl := range sls {
			if sl.OwnsString(k) {
				cost := 1.0
				if id == hot.TaskID() {
					cost = 50
				}
				sl.RecordLoadString(k, cost)
			}
		}
	}
	for _, sl := range sls {
		if err := sl.Flush(ctx); err != nil {
			t.Fatalf("flush %s: %v", sl.TaskID(), err)
		}
	}
	status, err := jobs.GetJobStatus(ctx, &jobsv1.GetJobStatusRequest{Job: &sharedv1.JobRef{Name: "kv"}})
	if err != nil {
		t.Fatalf("GetJobStatus: %v", err)
	}
	var loads []float64
	for _, ts := range status.GetTasks() {
		if !ts.GetLive() {
			t.Errorf("task %s not live", ts.GetTaskId())
		}
		loads = append(loads, ts.GetLoad())
	}
	before := imbalanceOf(loads)
	if before < 2 {
		t.Fatalf("skew did not register: per-task load %v (imbalance %.2f)", loads, before)
	}
	genBefore := ck.Generation()
	if _, err := dpAssign.RequestRebalance(ctx, &assignmentsv1.RequestRebalanceRequest{Job: &sharedv1.JobRef{Name: "kv"}}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("dataplane RequestRebalance = %v, want permission_denied", err)
	}
	_, assign := clients(fr.srv.URL, admin.Key)
	if _, err := assign.RequestRebalance(ctx, &assignmentsv1.RequestRebalanceRequest{Job: &sharedv1.JobRef{Name: "kv"}}); err != nil {
		t.Fatalf("RequestRebalance: %v", err)
	}
	eventually(t, "the requested rebalance", func() bool { return ck.Generation() > genBefore })
	rebalanced := ck.Assignment()
	if rebalanced.Stats.Reason != "requested" {
		t.Errorf("reason = %q, want requested", rebalanced.Stats.Reason)
	}
	if after := rebalanced.Stats.Imbalance; after >= before {
		t.Errorf("imbalance %.3f after rebalance, %.3f before", after, before)
	}
	assertRouting("after rebalance")

	// 4. A rangelet that stops has its ranges reassigned to the survivors.
	if err := sls["task-3"].Close(ctx); err != nil {
		t.Fatal(err)
	}
	delete(sls, "task-3")
	start := time.Now()
	eventually(t, "task-3's ranges to move", func() bool {
		ids := taskIDs(ck.Assignment())
		return len(ids) == 3 && ids[2] == "task-2"
	})
	// forge:lint-disable-next-line forge-test-wall-clock-bound: this is the test OF reaction latency — a deregistered task's ranges must move within seconds, not a TTL or rebalance interval later
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("reassignment took %s", d)
	}
	assertRouting("after task-3 left")

	// 5. A second replica takes over when the first stops, and the history
	// stays one gap-free sequence.
	b := startReplica(t, dsn, "replica-b")
	leaderA, err := st.GetLease(ctx, jobID)
	if err != nil {
		t.Fatal(err)
	}
	fr.point(b)
	a.stop()
	eventually(t, "replica-b to lead", func() bool {
		l, err := st.GetLease(ctx, jobID)
		return err == nil && !l.Expired && l.Holder != leaderA.Holder
	})
	if err := sls["task-2"].Close(ctx); err != nil {
		t.Fatal(err)
	}
	delete(sls, "task-2")
	eventually(t, "the new leader to move task-2's ranges", func() bool { return len(taskIDs(ck.Assignment())) == 2 })
	assertRouting("after the handoff")

	gens, err := st.ListGenerations(ctx, jobID, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	leaders := map[string]bool{}
	for i, g := range gens {
		if i > 0 && gens[i-1].Generation != g.Generation+1 {
			t.Errorf("generation history has a gap: %d then %d", gens[i-1].Generation, g.Generation)
		}
		leaders[g.Leader] = true
	}
	if gens[0].Leader == leaderA.Holder || !leaders[leaderA.Holder] || len(leaders) != 2 {
		t.Errorf("leaders by generation = %+v; want replica-a's then replica-b's", gens)
	}
}

func imbalanceOf(loads []float64) float64 {
	var sum, peak float64
	for _, l := range loads {
		sum += l
		peak = math.Max(peak, l)
	}
	if sum == 0 {
		return 1
	}
	return peak / (sum / float64(len(loads)))
}
