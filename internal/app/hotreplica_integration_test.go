//go:build integration

package app_test

// Hot-range replication (docs/design/hot-range-replication.md) through the
// real control plane: real rangelets report the load a real Router sends
// them, the assigner's weighted-move gives a hot key's range more replicas
// and takes them away once the key cools. In a LEASED job the same happens
// with at most max_replicas tasks owning the key at every instant.

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/testkit"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/routing"
)

const (
	hrTasks       = 6
	hrMaxReplicas = 3
	// 40% of requests go to one key: 2.4x a task's fair share, so it needs
	// all 3 replicas (0.4/2 = 0.2 is still above the fair 0.167).
	hrHotShare = 0.4
	hrKeys     = 10_000
	// 20,000 requests per wall-clock second, one rebalance_interval per
	// round: ~3,300 per task, a noise trigger of about 1.05.
	hrBatch      = 200
	hrRoundTicks = 100
	hrMaxRounds  = 30
)

func TestHotRangeReplication(t *testing.T) {
	for _, mode := range []sharedv1.ConsistencyMode{
		sharedv1.ConsistencyMode_CONSISTENCY_MODE_EVENTUAL,
		sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED,
	} {
		t.Run(mode.String(), func(t *testing.T) { hotRangeReplication(t, mode) })
	}
}

func hotRangeReplication(t *testing.T, mode sharedv1.ConsistencyMode) {
	ctx := t.Context()
	leased := mode == sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED
	dsn, st := migratedDSN(t)
	rep := startReplica(t, dsn, "replica-hr")
	fr := newFront(t)
	fr.point(rep)
	admin, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "admin", Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	jobs, _ := clients(fr.srv.URL, admin.Key)
	spec := &jobsv1.JobSpec{
		MinReplicas:       1,
		MaxReplicas:       hrMaxReplicas,
		RebalanceInterval: durationpb.New(time.Second),
		TaskTtl:           durationpb.New(10 * time.Second), // see TestEquilibriumClosedLoop
		Consistency:       mode,
	}
	created, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "hr", Spec: spec})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	dp, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "hr-dataplane", Role: store.RoleDataplane, JobID: created.GetJob().GetId()})
	if err != nil {
		t.Fatal(err)
	}
	base := rangerclient.Config{
		Target: fr.srv.URL, APIKey: dp.Key, Job: rangerclient.Job{Name: "hr"},
		Logger:  testkit.DiscardLogger(),
		Backoff: rangerclient.Backoff{Initial: 20 * time.Millisecond, Max: 200 * time.Millisecond},
	}
	sls := map[string]*rangelet.Rangelet{}
	for i := range hrTasks {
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
	eventually(t, "an assignment over every task", func() bool { return len(taskIDs(ck.Assignment())) == hrTasks })

	hot := keyspace.HashString("the-hot-key")
	keys := universe("k:", hrKeys)
	rng := rand.New(rand.NewPCG(7, 11))
	maxOwners := 0
	// replicas counts the replicas the balancer gave a range: in a LEASED
	// assignment the ACTIVE and PENDING ones, not those on their way out
	// (a replica moving between tasks is briefly listed twice, once
	// REVOKING; the owners check below is what bounds serving).
	replicas := func(s keyspace.RangeAssignment) int {
		n := 0
		for _, r := range s.Replicas {
			if r.State != keyspace.StateRevoking {
				n++
			}
		}
		return n
	}
	hotReplicas := func() int {
		a := ck.Assignment()
		return replicas(a.Ranges[a.Find(hot)])
	}
	// round sends one rebalance_interval of requests, hotShare of them to
	// the hot key, and returns the imbalance of what tasks received and how
	// many tasks served the hot key. In a LEASED job it checks, every tick,
	// that no more than max_replicas tasks own the hot key.
	round := func(hotShare float64) (imbalance float64, hotServers int) {
		received := map[string]int{}
		servers := map[string]bool{}
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		deadline := time.Now().Add(hrRoundTicks * 10 * time.Millisecond)
		for at := range tick.C {
			if !at.Before(deadline) {
				break
			}
			for range hrBatch {
				k := keys[rng.IntN(len(keys))]
				if rng.Float64() < hotShare {
					k = hot
				}
				route, ok := ck.RouteKey(k)
				if !ok {
					continue
				}
				id := string(route.TaskID)
				sls[id].RecordLoadKey(k, 1)
				received[id]++
				if k == hot {
					servers[id] = true
				}
			}
			if leased {
				owners := 0
				for _, sl := range sls {
					if sl.OwnsKey(hot) {
						owners++
					}
				}
				maxOwners = max(maxOwners, owners)
				if owners > hrMaxReplicas {
					t.Errorf("%d tasks own the hot key at once, max_replicas is %d", owners, hrMaxReplicas)
				}
			}
		}
		loads := make([]float64, 0, hrTasks)
		for id := range sls {
			loads = append(loads, float64(received[id]))
		}
		return imbalanceOf(loads), len(servers)
	}

	// inFlight describes the replicas of the routed assignment that are not
	// ACTIVE, and the hot key's range: what a stalled LEASED job is waiting
	// on.
	inFlight := func() string {
		a := ck.Assignment()
		var b strings.Builder
		for i, s := range a.Ranges {
			for _, r := range s.Replicas {
				if r.State != keyspace.StateActive {
					fmt.Fprintf(&b, " range %d %s %s;", i, r.Task, r.State)
				}
			}
		}
		h := a.Find(hot)
		fmt.Fprintf(&b, " hot range %d:", h)
		for _, r := range a.Ranges[h].Replicas {
			fmt.Fprintf(&b, " %s %s", r.Task, r.State)
		}
		return b.String()
	}
	if leased {
		// A LEASED job starts with every replica PENDING for about one
		// lease (the bootstrap quarantine): start the clock once the hot
		// key has an owner that holds an ACTIVE lease.
		deadline := time.Now().Add(3 * waitBudget)
		for {
			owned := false
			for _, sl := range sls {
				owned = owned || sl.OwnsKey(hot)
			}
			if owned && !keyspace.InFlight(ck.Assignment()) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("no ACTIVE owner of the hot key after %s:%s", 3*waitBudget, inFlight())
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	// Hot: the key's range gains max_replicas replicas, routers spread the
	// key over them, and the job ends well below the 2.4 an exclusive
	// assignment cannot get under.
	var (
		reached = -1
		imb     float64
		servers int
	)
	for r := range hrMaxRounds {
		imb, servers = round(hrHotShare)
		a := ck.Assignment()
		t.Logf("hot round %2d gen %3d imbalance %.3f hot-key replicas %d served by %d tasks; %s", r, a.Generation, imb, hotReplicas(), servers, a.Stats.Reason)
		if hotReplicas() == hrMaxReplicas && servers >= hrMaxReplicas && imb < 1.6 {
			reached = r
			break
		}
	}
	if reached < 0 {
		t.Fatalf("the hot key never got %d replicas serving it with imbalance under 1.6 (last %.3f, %d replicas, %d servers):%s", hrMaxReplicas, imb, hotReplicas(), servers, inFlight())
	}
	// Hold: no flapping while the key stays hot.
	for r := range 3 {
		imb, servers = round(hrHotShare)
		if got := hotReplicas(); got != hrMaxReplicas {
			t.Errorf("hold round %d: hot key on %d replicas, want %d", r, got, hrMaxReplicas)
		}
		t.Logf("hold round %d imbalance %.3f served by %d tasks", r, imb, servers)
	}

	// Cool: the key gets no more traffic than any other; its extra
	// replicas go, and nothing else is left replicated.
	cooled := -1
	for r := range hrMaxRounds {
		imb, _ = round(0)
		a := ck.Assignment()
		extra := 0
		for _, s := range a.Ranges {
			if replicas(s) > 1 {
				extra++
			}
		}
		t.Logf("cool round %2d gen %3d imbalance %.3f hot-key replicas %d, %d ranges replicated; %s", r, a.Generation, imb, hotReplicas(), extra, a.Stats.Reason)
		if extra == 0 {
			cooled = r
			break
		}
	}
	if cooled < 0 {
		t.Fatalf("replicas still in place %d rounds after the key cooled:%s", hrMaxRounds, inFlight())
	}
	if leased {
		t.Logf("at most %d tasks owned the hot key at once (max_replicas %d)", maxOwners, hrMaxReplicas)
		if maxOwners < 2 {
			t.Errorf("at most %d tasks ever owned the hot key: replication never took effect in the leases", maxOwners)
		}
	}
}
