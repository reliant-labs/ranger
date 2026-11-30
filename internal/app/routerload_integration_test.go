package app_test

// Router load end to end: a job on the "router" load source, two SDK Routers
// holding a proxy key, the real server and Postgres. The reports must reach
// the store, be summed by the load source, and be refused to every other
// role.

import (
	"context"
	"net/http"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/reliant-labs/forge/pkg/testkit"

	assignmentsv1 "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	loadv1 "github.com/reliant-labs/ranger/gen/services/load/v1"
	"github.com/reliant-labs/ranger/gen/services/load/v1/loadv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/loadsource"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/routing"
)

func TestRouterLoadEndToEnd(t *testing.T) {
	testkit.Slow(t, "boots Postgres and a control-plane replica, runs two routers reporting load through a proxy key")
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
	params, err := structpb.NewStruct(map[string]any{"bootstrap_ranges_per_task": 4.0})
	if err != nil {
		t.Fatal(err)
	}
	created, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "web", Spec: &jobsv1.JobSpec{
		LoadSource: "router", BalancerParams: params,
	}})
	if err != nil {
		t.Fatalf("CreateJob with the router load source: %v", err)
	}
	jobID := created.GetJob().GetId()
	for _, bad := range []string{"1ms", "soon"} {
		p, _ := structpb.NewStruct(map[string]any{"reporter_ttl": bad})
		_, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "bad-" + bad, Spec: &jobsv1.JobSpec{LoadSource: "router", LoadSourceParams: p}})
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("reporter_ttl %q: CreateJob = %v, want invalid_argument", bad, err)
		}
	}

	keyFor := func(role store.Role) string {
		k, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: string(role), Role: role, JobID: jobID})
		if err != nil {
			t.Fatal(err)
		}
		return k.Key
	}
	proxy, routingKey, dataplane := keyFor(store.RoleProxy), keyFor(store.RoleRouter), keyFor(store.RoleDataplane)

	// A task gives the job something to assign; its own heartbeats carry no
	// load, so every measurement the balancer sees comes from the routers.
	base := func(key string) rangerclient.Config {
		return rangerclient.Config{
			Target: fr.srv.URL, APIKey: key, Job: rangerclient.Job{Name: "web"}, Logger: testkit.DiscardLogger(),
			Backoff: rangerclient.Backoff{Initial: 20 * time.Millisecond, Max: 200 * time.Millisecond},
		}
	}
	sl, err := rangelet.New(rangelet.Config{Config: base(dataplane), TaskID: "task-0", Address: "10.0.0.1:9000"})
	if err != nil {
		t.Fatal(err)
	}
	if err := sl.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sl.Close(context.WithoutCancel(ctx)) })

	newRouter := func(id string) *routing.Router {
		ck, err := routing.New(routing.Config{Config: base(proxy), ReportLoad: true, ReporterID: id, ReportInterval: 100 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		if err := ck.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ck.Close)
		return ck
	}
	r0, r1 := newRouter("envoy-0"), newRouter("envoy-1")
	for _, ck := range []*routing.Router{r0, r1} {
		rctx, cancel := context.WithTimeout(ctx, waitBudget)
		if err := ck.Ready(rctx); err != nil {
			t.Fatalf("router never got an assignment: %v", err)
		}
		cancel()
	}

	// Each router routes its own share, all of it to one key.
	hot := keyspace.Hash([]byte("user:7"))
	for range 300 {
		r0.RecordLoadKey(hot, 1)
	}
	for range 100 {
		r1.RecordLoadKey(hot, 1)
	}

	eventually(t, "both routers' reports in the store", func() bool {
		reps, err := st.ListRouterLoadReports(ctx, jobID, 0)
		if err != nil {
			return false
		}
		seen := map[string]bool{}
		for _, r := range reps {
			seen[r.ReporterID] = true
		}
		return seen["envoy-0"] && seen["envoy-1"]
	})

	// The load source sums them: the hot key's range carries the load of
	// both routers, and the job's tasks are irrelevant to liveness.
	src, err := loadsource.New("router", loadsource.Params{"window": "5s"}, loadsource.Env{Store: st})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the router load source to see the routers' load", func() bool {
		loads, err := src.Load(ctx, store.Job{ID: jobID}, nil, nil)
		if err != nil {
			return false
		}
		var hotLoad float64
		for _, l := range loads {
			if l.Range.Start <= uint64(hot) && uint64(hot) < l.Range.End {
				hotLoad += l.Load
			}
		}
		return hotLoad > 0
	})

	// Only admin and proxy keys may report; routing and dataplane keys may
	// read or heartbeat but not report.
	report := func(key string) error {
		c := loadv1connect.NewLoadServiceClient(connect.NewClient(connecthttp.NewTransport(http.DefaultClient, fr.srv.URL), keyInterceptor(key)))
		now := time.Now()
		_, err := c.ReportLoad(ctx, &loadv1.ReportLoadRequest{
			Job: &sharedv1.JobRef{Name: "web"}, ReporterId: "probe", Incarnation: "x",
			Load: &sharedv1.LoadReport{
				WindowStart: timestamppb.New(now.Add(-time.Second)),
				WindowEnd:   timestamppb.New(now),
				Ranges:      []*sharedv1.Range{{Start: 0, End: keyspace.Size, Load: 1}},
			},
		})
		return err
	}
	for name, key := range map[string]string{"routing": routingKey, "dataplane": dataplane} {
		if err := report(key); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Errorf("%s key ReportLoad = %v, want permission_denied", name, err)
		}
	}
	if err := report(proxy); err != nil {
		t.Errorf("proxy key ReportLoad: %v", err)
	}
	if err := report(admin.Key); err != nil {
		t.Errorf("admin key ReportLoad: %v", err)
	}

	// A proxy key may read the assignment (the routers above did) but not act
	// as a task.
	_, proxyAssign := clients(fr.srv.URL, proxy)
	if _, err := proxyAssign.GetAssignment(ctx, &assignmentsv1.GetAssignmentRequest{Job: &sharedv1.JobRef{Name: "web"}}); err != nil {
		t.Errorf("proxy key refused reads: %v", err)
	}

	// Deleting the job takes its router reports with it.
	if _, err := jobs.DeleteJob(ctx, &jobsv1.DeleteJobRequest{Id: jobID}); err != nil {
		t.Fatal(err)
	}
	if reps, err := st.ListRouterLoadReports(ctx, jobID, 0); err != nil || len(reps) != 0 {
		t.Errorf("router reports after DeleteJob = %d, %v; want none", len(reps), err)
	}
}
