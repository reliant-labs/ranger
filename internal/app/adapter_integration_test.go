package app_test

// The adapter end to end against the real control plane: two rangelet-mode
// adapters (in process, on unix sockets) register their tasks, own the key
// space between them and drain one onto the other; a router-mode adapter on a
// PREHASHED job learns the hash function from the job itself; and a key the
// job's scope refuses ends Run.

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/reliant-labs/forge/pkg/testkit"

	adapterv1 "github.com/reliant-labs/ranger/gen/ranger/adapter/v1"
	"github.com/reliant-labs/ranger/gen/ranger/adapter/v1/adapterv1connect"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/adapter"
	"github.com/reliant-labs/ranger/internal/jobinfo"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// runAdapter runs an Adapter on a fresh unix socket until the test ends (or
// stop), and returns clients for it and Run's result channel.
func runAdapter(t *testing.T, cfg adapter.Config) (adapterv1connect.RouterServiceClient, adapterv1connect.RangeletServiceClient, func(), <-chan error) {
	t.Helper()
	a, err := adapter.New(cfg, testkit.DiscardLogger())
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("", "ra") // t.TempDir can exceed a socket path's 107 bytes
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "a.sock")
	ctx, cancel := context.WithCancel(context.Background())
	lis, err := adapter.ListenUnix(ctx, sock, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx, adapter.Listeners{API: []net.Listener{lis}}) }()
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			cancel()
		}
	}
	t.Cleanup(stop)
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	hc := &http.Client{Transport: &http.Transport{Protocols: &p, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", sock)
	}}}
	c := connect.NewClient(connecthttp.NewTransport(hc, "http://adapter", connecthttp.WithGRPC()))
	return adapterv1connect.NewRouterServiceClient(c), adapterv1connect.NewRangeletServiceClient(c), stop, done
}

func TestAdapterEndToEnd(t *testing.T) {
	testkit.Slow(t, "boots Postgres and a control-plane replica, runs three adapters against it")
	ctx := t.Context()
	dsn, st := migratedDSN(t)
	rep := startReplica(t, dsn, "replica-a")
	fr := newFront(t)
	fr.point(rep)

	admin, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "admin", Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	jobs, _ := clients(fr.srv.URL, admin.Key)
	kv, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "kv"})
	if err != nil {
		t.Fatal(err)
	}
	pre, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "pre", Spec: &jobsv1.JobSpec{Hash: sharedv1.HashFunction_HASH_FUNCTION_PREHASHED}})
	if err != nil {
		t.Fatal(err)
	}
	keyFor := func(role store.Role, jobID string) string {
		k, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: string(role) + jobID, Role: role, JobID: jobID})
		if err != nil {
			t.Fatal(err)
		}
		return k.Key
	}
	dataplane := keyFor(store.RoleDataplane, kv.GetJob().GetId())
	preRouting := keyFor(store.RoleRouter, pre.GetJob().GetId())
	conn := func(key, job string) rangerclient.Config {
		return rangerclient.Config{
			Target: fr.srv.URL, APIKey: key, Job: rangerclient.Job{Name: job}, Logger: testkit.DiscardLogger(),
			Backoff: rangerclient.Backoff{Initial: 20 * time.Millisecond, Max: 200 * time.Millisecond},
		}
	}
	task := func(id string) adapter.Config {
		return adapter.Config{Mode: adapter.ModeRangelet, Ranger: conn(dataplane, "kv"), TaskID: id, Address: id + ":80",
			DrainTimeout: 20 * time.Second, Linger: 50 * time.Millisecond}
	}

	// Two tasks share the key space.
	routerA, rlA, stopA, doneA := runAdapter(t, task("a"))
	_, rlB, _, _ := runAdapter(t, task("b"))
	for _, rl := range []adapterv1connect.RangeletServiceClient{rlA, rlB} {
		eventually(t, "the adapter to read the job", func() bool {
			_, err := rl.Start(ctx, &adapterv1.StartRequest{})
			return err == nil
		})
	}
	owned := func(rl adapterv1connect.RangeletServiceClient) float64 {
		s, err := rl.GetStatus(ctx, &adapterv1.RangeletServiceGetStatusRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return s.GetOwnedFraction()
	}
	eventually(t, "both tasks to own part of the key space", func() bool {
		fa, fb := owned(rlA), owned(rlB)
		return fa > 0 && fb > 0 && fa+fb > 0.999
	})
	// Route (through a's adapter) and Owns agree for a key.
	r, err := routerA.Route(ctx, &adapterv1.RouteRequest{Key: &adapterv1.Key{Value: &adapterv1.Key_Text{Text: "user:42"}}})
	if err != nil {
		t.Fatal(err)
	}
	owner := map[string]adapterv1connect.RangeletServiceClient{"a": rlA, "b": rlB}[r.GetRoute().GetTaskId()]
	if owner == nil {
		t.Fatalf("Route named %q", r.GetRoute().GetTaskId())
	}
	o, err := owner.Owns(ctx, &adapterv1.OwnsRequest{Keys: []*adapterv1.Key{{Value: &adapterv1.Key_Text{Text: "user:42"}}}})
	if err != nil || !o.GetOwned()[0] {
		t.Fatalf("the routed owner does not own the key: %v, %v", o, err)
	}

	// Draining a moves everything to b; a's shutdown then deregisters.
	wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	d, err := rlA.Drain(wctx, &adapterv1.DrainRequest{Wait: true})
	if err != nil || !d.GetReleased() {
		t.Fatalf("Drain = %v, %v; want released", d, err)
	}
	eventually(t, "b to own the whole key space", func() bool { return owned(rlB) > 0.999 })
	stopA()
	if err := testkit.Receive(t, "a's adapter to stop", doneA, testkit.Within(30*time.Second)); err != nil {
		t.Fatalf("Run = %v", err)
	}
	eventually(t, "a to leave the job", func() bool {
		s, err := jobs.GetJobStatus(ctx, &jobsv1.GetJobStatusRequest{Job: &sharedv1.JobRef{Name: "kv"}})
		if err != nil {
			t.Fatal(err)
		}
		for _, ts := range s.GetTasks() {
			if ts.GetTaskId() == "a" {
				return false
			}
		}
		return true
	})

	// A router on the PREHASHED job refuses raw keys: the adapter read the
	// hash function from the job.
	preRouter, _, _, _ := runAdapter(t, adapter.Config{Mode: adapter.ModeRouter, Ranger: conn(preRouting, "pre")})
	eventually(t, "the router adapter to read the job", func() bool {
		s, err := preRouter.GetStatus(ctx, &adapterv1.RouterServiceGetStatusRequest{})
		return err == nil && s.GetPrehashed()
	})
	if _, err := preRouter.Route(ctx, &adapterv1.RouteRequest{Key: &adapterv1.Key{Value: &adapterv1.Key_Text{Text: "k"}}}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("raw key on a PREHASHED job: %v, want INVALID_ARGUMENT", err)
	}

	// A key scoped to another job cannot read this one: Run ends.
	_, _, _, doneBad := runAdapter(t, adapter.Config{Mode: adapter.ModeRouter, Ranger: conn(preRouting, "kv")})
	if err := testkit.Receive(t, "the misconfigured adapter to stop", doneBad, testkit.Within(30*time.Second)); !errors.Is(err, jobinfo.ErrAccess) {
		t.Fatalf("Run with a key scoped to another job = %v, want ErrAccess", err)
	}
}
