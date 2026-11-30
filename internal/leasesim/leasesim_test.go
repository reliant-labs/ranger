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
	fails, stats, _ = sweepN(cfg, from, n, stopAtFirst, runtime.GOMAXPROCS(0))
	return fails, stats
}

// sweepN is sweep with a bound on the workers, returning how many seeds ran.
// Every seed's result is a pure function of its number, whatever the worker
// count, so a failure reproduces exactly.
func sweepN(cfg Config, from uint64, n int, stopAtFirst bool, workers int) (fails []Result, stats Stats, ran int) {
	var (
		mu   sync.Mutex
		next = from
		done bool
		wg   sync.WaitGroup
	)
	stats = Stats{}
	for range max(workers, 1) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				if done || next >= from+uint64(n) {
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

// slowSeeds is TestSafetySlow's seed count in `task test`, which runs with
// -race and a 120s package timeout on machines of any size; slowWorkers
// bounds its parallelism so it never holds the whole machine. The count is
// exact, not time-boxed, so what it covers does not depend on how fast the
// machine is, and the floor below it can be exact too.
const (
	slowSeeds   = 3000
	slowWorkers = 4
)

// TestSafetySlow is the large run: the same property over more seeds, from a
// range disjoint from TestSafety's. Without RANGER_LEASESIM_SEEDS it runs
// exactly slowSeeds seeds on at most slowWorkers workers; the nightly lane
// (.github/workflows/leasesim-nightly.yml) sets RANGER_LEASESIM_SEEDS to run
// a huge count on every core. It fails if it ran fewer seeds than asked.
func TestSafetySlow(t *testing.T) {
	testkit.Slow(t, "runs 3,000 seeds of the LEASED safety simulation, about 10s of CPU per thousand")
	n, workers := slowSeeds, slowWorkers
	if os.Getenv("RANGER_LEASESIM_SEEDS") != "" {
		n, workers = envSeeds(n), runtime.GOMAXPROCS(0)
	}
	start := time.Now()
	fails, stats, ran := sweepN(Config{}, 1_000_000, n, true, workers)
	if len(fails) > 0 {
		failSeed(t, Config{}, fails[0])
	}
	if ran < n {
		t.Fatalf("ran %d seeds, want %d", ran, n)
	}
	t.Logf("%d seeds ok in %v on %d workers; %v", ran, time.Since(start), workers, stats)
	requireCoverage(t, stats)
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
		"fault.restore", "fault.crashloop", "fault.leaderPause", "redeliver.old", "install.newjob", "hb.nolease", "hb.nolease.dropped",
		"hb.replace.inactive", "ldr.flapping", "ldr.regressed", "pub.regressed", "crashloop.afterHeal",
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

// knobSearchSeeds is how many seeds the teeth test may use per switch when
// its pinned seed no longer fails (the model changed).
const knobSearchSeeds = 40000

// knobFocus names the fault a switch needs weighted up to be found within a
// modest budget; knobWant is the kind of failure the switch must produce
// (safety unless listed).
var (
	knobFocus = map[string]string{
		"NoTombstone":          "recreate-job",
		"RestoreKeepsPrev":     "restore",
		"RestoreWithoutOutage": "restore",
		"NoHeldIdentity":       "restore",
		"PredecessorAlways":    "crashloop",
		"ForgetFlapsOnDelete":  "crashloop",
		"NumberOnlyCAS":        "restore",
		"InsertNotActive":      "zombie",

		"ActiveChecksIncarnationOnly": "leader-pause",
	}
	knobWant = map[string]string{"PredecessorAlways": "liveness", "ForgetFlapsOnDelete": "liveness"}
)

// knobSeeds are seeds known to fail under each switch (with its knobFocus),
// found by searching (sweep with the switch on). They keep the teeth test
// fast and are re-verified every run; if the model changes and a pinned seed
// no longer fails, the test falls back to searching, so the pins are an
// optimization, not part of the claim.
var knobSeeds = map[string]uint64{
	"LapseAtTxStart":              2012, // the heartbeat/publish race of review round 1 (store.Heartbeat)
	"NoHeldIdentity":              2659, // restore: a regression publish reuses a generation number a task holds
	"NumberOnlyCAS":               60312,
	"InsertNotActive":             122990,
	"ActiveChecksIncarnationOnly": 7124,
	"ForgetFlapsOnDelete":         7033, // liveness: a gracefully closing crash loop is never flapping
	"SkipDeadRecheck":             123,
	"SkipLapseFence":              0,
	"PlainLastHeartbeat":          11,
	"ReleasePending":              8,
	"GrantAtReceipt":              701,
	"NoRevokeFence":               1,
	"NoQuarantine":                16,
	"IgnoreMinGeneration":         0,
	"SkipPredecessor":             1,
	"NoTombstone":                 148,
	"RestoreKeepsPrev":            11424,
	"RestoreWithoutOutage":        204, // expected to fail: the operator requirement is needed
	"PredecessorAlways":           3,   // liveness: a crash-looping task's revocations never expire
	"RangeletIgnoresIncarnation":  1,
	"SkipActiveCheck":             134,
}

// notCatchableAlone lists switches the simulation cannot catch by themselves
// because another rule covers the same hole. PublishSkipsCAS: the publish's
// compare-and-set on the latest generation is redundant with the active
// check (incarnation, and its replacement counter) plus the dead re-check:
// with those in place no seed fails without it, in 150,000 seeds each of the
// default mix and of the restore, leader-pause, zombie and crashloop focuses
// (it was caught, at seed 7124 with the leader-pause focus, only while the
// active check compared incarnation strings alone). The CAS still belongs in
// production: it is what makes a stale leader's plan fail fast rather than
// rely on those two checks catching each consequence of it.
var notCatchableAlone = map[string]string{
	"PublishSkipsCAS": "redundant with the active check plus the dead re-check",
}

// TestKnobsHaveTeeth proves the simulation can fail: every switch that breaks
// one rule of the protocol is caught by some seed, as a violation of the
// kind it should cause, which is then run again to show it reproduces.
func TestKnobsHaveTeeth(t *testing.T) {
	for name, k := range AllKnobs() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if why, ok := notCatchableAlone[name]; ok {
				t.Skipf("%s is not catchable alone: %s", name, why)
			}
			cfg := Config{Knobs: k, Focus: knobFocus[name]}
			want := knobWant[name]
			if want == "" {
				want = "safety"
			}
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
					t.Fatalf("switch %s: no seed in %d failed; the simulation cannot see this bug", name, knobSearchSeeds)
				}
				found = &fails[0]
				t.Logf("switch %s: first failing seed %d (pin it in knobSeeds)", name, found.Seed)
			}
			if f, ok := found.Err.(*Failure); !ok || f.Kind != want {
				t.Fatalf("switch %s: seed %d failed as %v, want a %s failure", name, found.Seed, found.Err, want)
			}
			c := cfg
			c.Seed = found.Seed
			if again := Run(c); fmt.Sprint(again.Err) != fmt.Sprint(found.Err) {
				t.Fatalf("switch %s: seed %d does not reproduce", name, found.Seed)
			}
		})
	}
}
