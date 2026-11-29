package leasesim

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/testkit"
)

var seedFlag = flag.Int64("seed", -1, "run only this seed of TestSafety, with its full trace")

// shortSeeds is the seed budget of `go test -short`: 1000 seeds are about 10s of CPU,
// a second or two of wall time on a developer machine.
const shortSeeds = 1000

func envSeeds(def int) int {
	if v := os.Getenv("RANGER_LEASESIM_SEEDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

// sweep runs seeds [from, from+n) with base config cfg across all cores and
// returns the failures in seed order and the merged stats. Every Run is its
// own single-goroutine simulation, so parallelism changes nothing about
// what a seed does.
func sweep(cfg Config, from uint64, n int, stopAtFirst bool) (fails []Result, stats Stats) {
	fails, stats, _ = sweepUntil(cfg, from, n, stopAtFirst, time.Time{})
	return fails, stats
}

// sweepUntil is sweep that also stops starting seeds at deadline (zero: no
// deadline), returning how many seeds ran. Which seeds run then depends on
// the machine's speed, but every seed's result is still a pure function of
// its number, so a failure reproduces exactly.
func sweepUntil(cfg Config, from uint64, n int, stopAtFirst bool, deadline time.Time) (fails []Result, stats Stats, ran int) {
	var (
		mu   sync.Mutex
		next = from
		done bool
		wg   sync.WaitGroup
	)
	stats = Stats{}
	for range runtime.GOMAXPROCS(0) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				if done || next >= from+uint64(n) || (!deadline.IsZero() && time.Now().After(deadline)) {
					mu.Unlock()
					return
				}
				seed := next
				next++
				mu.Unlock()
				c := cfg
				c.Seed = seed
				res := Run(c)
				mu.Lock()
				ran++
				stats.merge(res.Stats)
				if res.Err != nil {
					fails = append(fails, res)
					done = done || stopAtFirst
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	slices.SortFunc(fails, func(a, b Result) int { return int(a.Seed) - int(b.Seed) })
	return fails, stats, ran
}

// reproLine is how to rerun a seed.
func reproLine(seed uint64) string {
	return fmt.Sprintf("reproduce: RANGER_LEASESIM_SEED=%d go test ./internal/leasesim -run TestSafety -v   (or: go test ./internal/leasesim -run TestSafety -v -args -seed=%d)", seed, seed)
}

func failSeed(t *testing.T, cfg Config, res Result) {
	t.Helper()
	cfg.Seed, cfg.TraceLines = res.Seed, 120
	again := Run(cfg)
	t.Fatalf("%v\n%s\ntrace tail:\n  %s", res.Err, reproLine(res.Seed), strings.Join(again.Trace, "\n  "))
}

func TestSafety(t *testing.T) {
	if v := os.Getenv("RANGER_LEASESIM_SEED"); v != "" || *seedFlag >= 0 {
		seed := uint64(max(*seedFlag, 0))
		if v != "" {
			n, err := strconv.ParseUint(v, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			seed = n
		}
		res := Run(Config{Seed: seed, TraceLines: 400})
		t.Logf("seed=%d events=%d ended=%v stats=%v\n  %s", seed, res.Events, res.EndedAt, res.Stats, strings.Join(res.Trace, "\n  "))
		if res.Err != nil {
			t.Fatal(res.Err)
		}
		return
	}
	n := envSeeds(shortSeeds)
	start := time.Now()
	fails, stats := sweep(Config{}, 0, n, true)
	if len(fails) > 0 {
		failSeed(t, Config{}, fails[0])
	}
	t.Logf("%d seeds ok in %v", n, time.Since(start))
	requireCoverage(t, stats)
}

// slowBudget bounds TestSafetySlow's wall time in `task test` (which runs
// with -race and a 120s package timeout on machines of any size): it runs up
// to 20,000 seeds, stopping early at the budget.
const slowBudget = 45 * time.Second

// TestSafetySlow is the large run: the same property over many more seeds,
// from a disjoint range. In `task test` it is time-boxed (slowBudget); the
// nightly lane sets RANGER_LEASESIM_SEEDS to run an exact count with no
// deadline, e.g. RANGER_LEASESIM_SEEDS=200000 go test ./internal/leasesim
// -run TestSafetySlow -timeout 2h.
func TestSafetySlow(t *testing.T) {
	testkit.Slow(t, "runs up to 20,000 seeds of the LEASED safety simulation, about 10s of CPU per thousand")
	n, deadline := 20000, time.Now().Add(slowBudget)
	if os.Getenv("RANGER_LEASESIM_SEEDS") != "" {
		n, deadline = envSeeds(n), time.Time{}
	}
	start := time.Now()
	fails, stats, ran := sweepUntil(Config{}, 1_000_000, n, true, deadline)
	if len(fails) > 0 {
		failSeed(t, Config{}, fails[0])
	}
	t.Logf("%d seeds ok in %v; %v", ran, time.Since(start), stats)
}

// requireCoverage fails when a sweep never exercised the paths the safety
// argument leans on, so a regression in the fault generator or the leader
// that silently stops reaching them cannot turn the test into a no-op.
func requireCoverage(t *testing.T, stats Stats) {
	t.Helper()
	for _, name := range []string{
		"pub.revoke", "pub.promote", "pub.droppedDead", "pub.stale", "pub.fenced",
		"released.ack", "released.expiry", "hb.lapse", "hb.replace", "hb.superseded", "hb.resp.late",
		"fault.partition", "fault.pause", "fault.zombie", "fault.failover", "fault.distReset", "fault.recreate",
		"proc.crash", "proc.close", "dereg.drain", "install.ignored", "net.lost", "net.dup",
	} {
		if stats[name] == 0 {
			t.Errorf("no seed exercised %q; stats: %v", name, stats)
		}
	}
}

// TestCalmConverges: a cluster with no faults gets every range owned within
// the bound for every seed, and never violates safety.
func TestCalmConverges(t *testing.T) {
	fails, _ := sweep(Config{Calm: true}, 0, 100, true)
	if len(fails) > 0 {
		failSeed(t, Config{Calm: true}, fails[0])
	}
}

// TestSafetyTwoReplicas pins max_replicas = 2 (the default draw picks it for
// 30% of seeds) and lets the leader also run with a single task.
func TestSafetyTwoReplicas(t *testing.T) {
	cfg := Config{MaxReplicas: 2, Tasks: 3}
	fails, _ := sweep(cfg, 5000, 100, true)
	if len(fails) > 0 {
		failSeed(t, cfg, fails[0])
	}
}

// TestDeterministic: a seed's Run is a pure function of its Config, trace
// included, so a failing seed reproduces exactly.
func TestDeterministic(t *testing.T) {
	for _, seed := range []uint64{0, 7, 99, 1234} {
		a := Run(Config{Seed: seed, TraceLines: 50})
		b := Run(Config{Seed: seed, TraceLines: 50})
		if a.Events != b.Events || a.EndedAt != b.EndedAt || !slices.Equal(a.Trace, b.Trace) || fmt.Sprint(a.Err) != fmt.Sprint(b.Err) {
			t.Fatalf("seed %d is not deterministic", seed)
		}
	}
}

// knobSearchSeeds is how many seeds the teeth test may use per knob; the
// slower knobs need the most (see knobSeeds for what each is known to need).
const knobSearchSeeds = 6000

// knobSeeds are seeds known to violate the invariant under each knob, found
// by searching (sweep with the knob on; the 20,000-seed search found each
// within its first ~5,400 seeds). They keep the teeth test fast
// and are re-verified every run; if the model changes and a pinned seed no
// longer fails, the test falls back to searching, so the pins are an
// optimization, not part of the claim.
var knobSeeds = map[string]uint64{
	"LapseAtTxStart":      5378, // the bug this simulation found in internal/store.Heartbeat
	"SkipDeadRecheck":     39,
	"SkipLapseFence":      2,
	"PlainLastHeartbeat":  245,
	"ReleasePending":      0,
	"GrantAtReceipt":      751,
	"NoRevokeFence":       0,
	"NoQuarantine":        4,
	"IgnoreMinGeneration": 2,
	"SkipPredecessor":     2,
}

// TestKnobsHaveTeeth proves the simulation can fail: every knob that breaks
// one rule of the protocol is caught by some seed, which is then run again
// to show the failure reproduces and is a safety violation.
func TestKnobsHaveTeeth(t *testing.T) {
	for name, k := range AllKnobs() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := Config{Knobs: k}
			var found *Result
			if seed, ok := knobSeeds[name]; ok {
				c := cfg
				c.Seed = seed
				if r := Run(c); r.Err != nil {
					found = &r
				}
			}
			if found == nil {
				if testing.Short() && os.Getenv("RANGER_LEASESIM_KNOBS") == "" {
					t.Skipf("no pinned seed for %s; run without -short to search", name)
				}
				fails, _ := sweep(cfg, 0, knobSearchSeeds, true)
				if len(fails) == 0 {
					t.Fatalf("knob %s: no seed in %d violated anything; the simulation cannot see this bug", name, knobSearchSeeds)
				}
				found = &fails[0]
				t.Logf("knob %s: first failing seed %d (pin it in knobSeeds)", name, found.Seed)
			}
			if f, ok := found.Err.(*Failure); !ok || f.Kind != "safety" {
				t.Fatalf("knob %s: seed %d failed as %v, want a safety violation", name, found.Seed, found.Err)
			}
			c := cfg
			c.Seed = found.Seed
			if again := Run(c); fmt.Sprint(again.Err) != fmt.Sprint(found.Err) {
				t.Fatalf("knob %s: seed %d does not reproduce", name, found.Seed)
			}
		})
	}
}
