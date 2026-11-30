//go:build integration

package app_test

// The closed loop, end to end: a Zipf request stream, routed by a real routing
// to real rangelets that report the load they serve, through the real control
// plane's weighted-move balancer, back into the assignment that routes the
// next requests. The test measures what the tasks actually received — never
// what the balancer believed — and asks the shared equilibrium analysis
// (pkg/balancer/sim) whether the system converges from the uniform bootstrap
// split, re-converges when the hot keys move, and re-converges when a task
// leaves.
//
// It is an `integration`-tagged test (`task test:integration`, `task sim:e2e`)
// because it runs for about a minute of wall-clock rounds at a fixed request
// rate: under `task test`'s race detector and 120s package budget the request
// generator could not keep its rate, and the package would time out.

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"strconv"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/testkit"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/balancer/sim"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/routing"
)

const (
	eqTasks = 10
	// Keep the hottest key below half a task's fair share. At s=1, the
	// hottest key alone used 83% of a task's fair share: a mid-window shift
	// could strand nearby keys in the same coarse range for dozens of
	// rounds. The simulator covers that hot-key limit separately; this
	// test exercises the closed loop on a clearly skewed, splittable load.
	eqKeys  = 100_000
	eqZipfS = 0.9
	// 80,000 requests per wall-clock second. At about 8,000 samples per
	// task the expected maximum sampling fluctuation is ~2.4%. Keep the
	// batch small enough that the workload doesn't starve heartbeats on a
	// two-core runner with the race detector enabled.
	eqBatch = 800
	eqTick  = 10 * time.Millisecond
	// eqRoundTicks ticks make one round, one rebalance_interval (the 1s floor).
	eqRoundTicks = 100
	// eqProbeTicks is the shorter window that measures the initial state.
	eqProbeTicks = 30
	// eqHold is how many rounds past steady state each phase keeps running to
	// show the state is held.
	eqHold = 3
	// eqMaxRounds caps a phase so a system that never converges fails fast.
	eqMaxRounds = 50
)

// zipf draws ranks in [0, n) with probability proportional to 1/(rank+1)^s
// by inverse CDF, deterministically from its seed.
type zipf struct {
	cdf []float64
	rng *rand.Rand
}

func newZipf(n int, s float64, seed uint64) *zipf {
	cdf := make([]float64, n)
	var sum float64
	for i := range cdf {
		sum += math.Pow(float64(i+1), -s)
		cdf[i] = sum
	}
	for i := range cdf {
		cdf[i] /= sum
	}
	return &zipf{cdf: cdf, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
}

func (z *zipf) draw() int {
	return min(sort.SearchFloat64s(z.cdf, z.rng.Float64()), len(z.cdf)-1)
}

// topShare is the probability of the hottest rank.
func (z *zipf) topShare() float64 { return z.cdf[0] }

func universe(prefix string, n int) []keyspace.Key {
	keys := make([]keyspace.Key, n)
	for i := range keys {
		keys[i] = keyspace.HashString(prefix + strconv.Itoa(i))
	}
	return keys
}

// eqLoop is the request generator: it draws keys, routes each through the
// routing and records the request as load on the rangelet the routing named.
type eqLoop struct {
	ck   *routing.Router
	sls  map[string]*rangelet.Rangelet // live tasks only
	keys []keyspace.Key                // prehashed keys in the current universe
	z    *zipf
}

// round sends ticks batches and returns what each live task received, and how
// many requests were routed to a task that is not live (a departed one the
// routing had not yet heard of).
func (l *eqLoop) round(ticks int) (received map[string]int, dropped int) {
	received = make(map[string]int, len(l.sls))
	for id := range l.sls {
		received[id] = 0
	}
	tick := time.NewTicker(eqTick)
	defer tick.Stop()
	// Measure one wall-clock window, not a fixed number of batches. A late
	// tick drops a batch instead of silently stretching a "round" across
	// several real rebalances under CPU contention.
	deadline := time.Now().Add(time.Duration(ticks) * eqTick)
	for {
		if at := <-tick.C; !at.Before(deadline) {
			break
		}
		for range eqBatch {
			key := l.keys[l.z.draw()]
			route, ok := l.ck.RouteKey(key)
			if !ok {
				dropped++
				continue
			}
			id := string(route.TaskID)
			sl := l.sls[id]
			if sl == nil {
				dropped++
				continue
			}
			sl.RecordLoadKey(key, 1)
			received[id]++
		}
	}
	return received, dropped
}

// maxOverMean is the imbalance of the per-task request counts.
func maxOverMean(received map[string]int) float64 {
	loads := make([]float64, 0, len(received))
	for _, n := range received {
		loads = append(loads, float64(n))
	}
	return imbalanceOf(loads)
}

func TestEquilibriumClosedLoop(t *testing.T) {
	// No testkit.Slow: the integration build tag is this test's gate (Slow
	// skips tagged tests, which belong to the integration lane already).
	ctx := t.Context()
	dsn, st := migratedDSN(t)
	rep := startReplica(t, dsn, "replica-eq")
	fr := newFront(t)
	fr.point(rep)

	admin, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "admin", Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	jobs, _ := clients(fr.srv.URL, admin.Key)
	// Default weighted-move, exclusive ownership, and the 1s floor of
	// rebalance_interval. Keep the balancer's defaults to exercise the
	// noise-aware policy users actually get.
	created, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "eq", Spec: &jobsv1.JobSpec{
		MinReplicas:       1,
		MaxReplicas:       1,
		RebalanceInterval: durationpb.New(time.Second),
		// The harness's 1s task_ttl (five 200ms heartbeats) is meant for
		// failover tests. Here a task leaves only by deregistering, and on
		// a CPU-starved CI runner a 1s TTL let heartbeats that stalled
		// behind the request generator expire live tasks: membership
		// flapped and whole rounds moved 100% of the key space, which is
		// the test harness failing, not the balancer.
		TaskTtl: durationpb.New(10 * time.Second),
	}})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	dp, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "eq-dataplane", Role: store.RoleDataplane, JobID: created.GetJob().GetId()})
	if err != nil {
		t.Fatal(err)
	}
	base := rangerclient.Config{
		Target:  fr.srv.URL,
		APIKey:  dp.Key,
		Job:     rangerclient.Job{Name: "eq"},
		Logger:  testkit.DiscardLogger(),
		Backoff: rangerclient.Backoff{Initial: 20 * time.Millisecond, Max: 200 * time.Millisecond},
	}
	sls := map[string]*rangelet.Rangelet{}
	for i := range eqTasks {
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

	// Warm up: the routing sees an assignment over every task and every
	// rangelet has caught up to it, so the first window starts from the
	// settled bootstrap split.
	eventually(t, "an assignment over every task", func() bool { return len(taskIDs(ck.Assignment())) == eqTasks })
	for _, sl := range sls {
		wctx, cancel := context.WithTimeout(ctx, waitBudget)
		if err := sl.WaitGeneration(wctx, ck.Generation()); err != nil {
			t.Fatalf("%s never reached generation %d: %v", sl.TaskID(), ck.Generation(), err)
		}
		cancel()
	}

	z := newZipf(eqKeys, eqZipfS, 42)
	bound := math.Max(1, z.topShare()*eqTasks)
	if z.topShare()*eqTasks >= 0.5 {
		t.Fatal("workload leaves too little headroom for moving the hottest range")
	}
	t.Logf("workload: %d tasks, %d keys, zipf s=%.2f, up to %d req/s (%d/round); hottest key %.2f%% of load vs fair share %.1f%% => imbalance lower bound %.2f",
		eqTasks, eqKeys, eqZipfS, eqBatch*int(time.Second/eqTick), eqBatch*eqRoundTicks, 100*z.topShare(), 100.0/eqTasks, bound)
	loop := &eqLoop{ck: ck, sls: sls, keys: universe("user:", eqKeys), z: z}

	// Keep the 1.15 empirical target: the balancer judges a projection from
	// the previous observation window, while this test counts live requests
	// and includes watch propagation. At ~8,000 requests/task, sampling
	// alone adds ~2.4% to max/mean. The 0.5% steady criterion admits a few
	// individual bootstrap ranges (0.2% each), not another full merge pass.
	crit := sim.DefaultCriteria()
	crit.Target = 1.15
	crit.ChurnEpsilon = 0.005
	// A swing is an imbalance move of at least 0.05: the default 0.01 is
	// below the +-0.02 sampling noise of a measured round, so a settled
	// system's jitter would count as see-sawing (it did, in 1 of 6 runs). A
	// real see-saw, like the 1.3-1.7 swings of an unconverged system,
	// clears 0.05 easily.
	crit.SwingDelta = 0.05
	// Even including the extra hold windows, at most 2% may move in any
	// round and at most one round may exceed the steady threshold. This
	// allows one residual correction, not recurring 1% merge passes.
	const holdChurn = 0.02

	var (
		samples      []sim.Sample
		stamps       []time.Time // when each sample's window ended
		disturbances []int
		dropped      int
	)
	start := time.Now()
	record := func(ticks int) {
		t.Helper()
		before := ck.Assignment()
		received, d := loop.round(ticks)
		after := ck.Assignment()
		dropped += d
		s := sim.Sample{Imbalance: maxOverMean(received), Fingerprint: sim.Fingerprint(after)}
		if len(samples) > 0 {
			s.Churn = keyspace.KeyChurn(before, after)
		}
		samples = append(samples, s)
		stamps = append(stamps, time.Now())
		// sent is what the generator managed in the window, against the
		// eqBatch*(ticks-1) a punctual ticker allows. Well below it, the
		// runner starved the generator, and with it the heartbeats the
		// balancer measures by: read a failure in such rounds as the
		// runner's, not the balancer's.
		sent := d
		for _, n := range received {
			sent += n
		}
		t.Logf("round %2d  gen %3d  imbalance %.3f  churn %6.2f%%  tasks %2d  ranges %4d  balancer-believed %.3f (%s)  dropped %d  sent %d of at most %d",
			len(samples)-1, ck.Generation(), s.Imbalance, 100*s.Churn, len(received), len(after.Ranges), after.Stats.Imbalance, after.Stats.Reason, d, sent, eqBatch*(ticks-1))
	}

	// Sample 0: the initial state under the bootstrap split, measured over a
	// short probe window (the first load report needs a heartbeat to arrive,
	// so the leader has not rebalanced on it yet).
	record(eqProbeTicks)

	// phase runs rounds until segment seg (0: the first; k: the k-th
	// recovery) is steady and at target, then eqHold more, and fails if it
	// does not get there in eqMaxRounds or does not hold. It returns the
	// number of rounds it ran and the seconds from its first window to the
	// end of the window that confirmed steady state.
	type phaseResult struct {
		name           string
		toTarget       int
		toSteady       int
		secondsToReach float64
		rounds         int
	}
	var results []phaseResult
	phase := func(name string, seg int) {
		t.Helper()
		first := len(samples) // the first sample this phase produces
		phaseStart := stamps[len(stamps)-1]
		var eq sim.Equilibrium
		reached := -1
		for len(samples)-first < eqMaxRounds {
			record(eqRoundTicks)
			eq = sim.Analyze(samples, disturbances, crit)
			target, steady := eq.RoundsToTarget, eq.RoundsToSteady
			if seg > 0 {
				target, steady = eq.Recoveries[seg-1].RoundsToTarget, eq.Recoveries[seg-1].RoundsToSteady
			}
			if target >= 0 && steady >= 0 {
				reached = len(samples) - 1
				break
			}
		}
		if reached < 0 {
			t.Fatalf("%s: did not reach target and steady state within %d rounds (final imbalance %.3f)", name, eqMaxRounds, samples[len(samples)-1].Imbalance)
		}
		// The analysis confirmed K rounds, so the confirming window ended at
		// samples[reached]. Keep going to show the state is held.
		for range eqHold {
			record(eqRoundTicks)
		}
		var lateCorrections int
		for i := reached + 1; i < len(samples); i++ {
			if samples[i].Churn > crit.ChurnEpsilon {
				lateCorrections++
			}
			if samples[i].Imbalance > crit.Target {
				t.Errorf("%s: imbalance %.3f at round %d, after reaching steady state (target %.2f)", name, samples[i].Imbalance, i, crit.Target)
			}
			if samples[i].Churn > holdChurn {
				t.Errorf("%s: churn %.4f at round %d, after reaching steady state (limit %.4f)", name, samples[i].Churn, i, holdChurn)
			}
		}
		if lateCorrections > 1 {
			t.Errorf("%s: %d material corrections after steady state, want at most one", name, lateCorrections)
		}
		eq = sim.Analyze(samples, disturbances, crit)
		r := phaseResult{name: name, rounds: len(samples) - first, secondsToReach: stamps[reached].Sub(phaseStart).Seconds()}
		if seg == 0 {
			r.toTarget, r.toSteady = eq.RoundsToTarget, eq.RoundsToSteady
		} else {
			rc := eq.Recoveries[seg-1]
			r.toTarget, r.toSteady = rc.RoundsToTarget, rc.RoundsToSteady
		}
		results = append(results, r)
	}

	// Phase 1: converge from the skew the uniform bootstrap split leaves.
	phase("skew", 0)

	// Phase 2: the hot keys move. A different key prefix hashes the same Zipf
	// ranks to different places in the key space.
	disturbances = append(disturbances, len(samples)-1)
	loop.keys = universe("acct:", eqKeys)
	phase("hotspot shift", 1)

	// Phase 3: a task leaves. It deregisters, so its ranges move at once, and
	// nothing is routed to it after the routing hears of that.
	disturbances = append(disturbances, len(samples)-1)
	leaving := "task-3"
	if err := sls[leaving].Close(context.WithoutCancel(ctx)); err != nil {
		t.Fatalf("close %s: %v", leaving, err)
	}
	delete(sls, leaving)
	phase("task leaves", 2)

	// Summary.
	eq := sim.Analyze(samples, disturbances, crit)
	total := time.Since(start).Seconds()
	for _, r := range results {
		t.Logf("PHASE %-14s rounds-to-target %2d  rounds-to-steady %2d  ~%.1fs to steady (ran %d rounds)",
			r.name, r.toTarget, r.toSteady, r.secondsToReach, r.rounds)
	}
	t.Logf("TOTAL %.1fs loop time; final imbalance %.3f; cumulative churn to steady %.1f%%; total churn %.1f%%; relapses %d; reversals %d; cycle period %d; dropped requests %d",
		total, eq.FinalImbalance, 100*eq.CumulativeChurn, 100*eq.TotalChurn, eq.Relapses, eq.Reversals, eq.CyclePeriod, dropped)
	var misrouted uint64
	for _, sl := range sls {
		misrouted += sl.Misrouted()
	}
	t.Logf("rangelet-side misrouted records (stale view vs routing): %d", misrouted)

	// The bootstrap and departure must hit target quickly. A hotspot shift
	// can need more observations: old hot ranges were split finely, while
	// the new hot keys can share coarse ranges and are projected uniformly
	// until they are split and measured again. Retain the original latency
	// bounds and the stricter hold-churn check independently.
	bounds := []struct{ target, steady int }{{8, 45}, {8, 30}, {8, 30}}
	for i, r := range results {
		if r.toTarget < 0 || r.toTarget > bounds[i].target {
			t.Errorf("%s: rounds-to-target %d, want within [0, %d]", r.name, r.toTarget, bounds[i].target)
		}
		if r.toSteady < 0 || r.toSteady > bounds[i].steady {
			t.Errorf("%s: rounds-to-steady %d, want within [0, %d]", r.name, r.toSteady, bounds[i].steady)
		}
	}
	if eq.Oscillating {
		t.Errorf("the system oscillates: %+v", eq)
	}
	if eq.FinalImbalance > crit.Target {
		t.Errorf("final imbalance %.3f exceeds target %.2f", eq.FinalImbalance, crit.Target)
	}
	if got := len(eq.Recoveries); got != 2 {
		t.Fatalf("recoveries = %d, want 2: %+v", got, eq.Recoveries)
	}
}
