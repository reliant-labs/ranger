package balancer

import (
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

const half = keyspace.Size / 2

func near(a, b float64) bool {
	return math.Abs(a-b) <= 1e-9*math.Max(1, math.Max(math.Abs(a), math.Abs(b)))
}

func rl(lo, hi uint64, load float64) keyspace.RangeLoad {
	return keyspace.RangeLoad{Range: keyspace.Range{Start: lo, End: hi}, Load: load}
}

func rng(lo, hi uint64) keyspace.Range { return keyspace.Range{Start: lo, End: hi} }

func TestProfileNoLoadIsWidthProportional(t *testing.T) {
	for _, in := range [][]keyspace.RangeLoad{
		nil,
		{},
		{rl(0, half, 0), rl(half, keyspace.Size, 0)}, // measured, but all zero
		{rl(5, 5, 10)},  // empty range
		{rl(0, 10, -1)}, // negative
		{rl(0, 10, math.NaN())},
		{rl(0, 10, math.Inf(1))},
		{rl(0, keyspace.Size+1, 3)}, // beyond the key space
	} {
		p := NewLoadProfile(in)
		if p.Measured() {
			t.Errorf("%v: Measured() = true", in)
		}
		if !near(p.Total(), 1) || !near(p.Load(rng(0, half)), 0.5) || !near(p.Load(rng(half/2, half)), 0.25) {
			t.Errorf("%v: not width-proportional: total %v, half %v", in, p.Total(), p.Load(rng(0, half)))
		}
		if p.Reported() != 0 {
			t.Errorf("%v: Reported() = %v, want 0", in, p.Reported())
		}
	}
}

func TestProfileProjection(t *testing.T) {
	// 100 load on the first quarter, 40 on the third quarter, nothing
	// reported for the other two.
	q := keyspace.Size / 4
	p := NewLoadProfile([]keyspace.RangeLoad{rl(0, q, 100), rl(2*q, 3*q, 40)})
	if !p.Measured() || !near(p.Reported(), 140) {
		t.Fatalf("Measured %v Reported %v", p.Measured(), p.Reported())
	}
	// Unreported keys take the mean density of the reported keys: 140 over
	// 2 quarters = 70 per quarter.
	tests := []struct {
		name string
		r    keyspace.Range
		want float64
	}{
		{"whole first quarter", rng(0, q), 100},
		{"half of first quarter", rng(0, q/2), 50},
		{"straddles reported and unreported", rng(q/2, q+q/2), 50 + 35},
		{"unreported quarter", rng(q, 2*q), 70},
		{"third quarter", rng(2*q, 3*q), 40},
		{"last quarter (unreported)", rng(3*q, keyspace.Size), 70},
		{"whole space", rng(0, keyspace.Size), 100 + 70 + 40 + 70},
		{"empty", rng(5, 5), 0},
		{"single key", rng(7, 8), 100 / float64(q)},
	}
	for _, tt := range tests {
		if got := p.Load(tt.r); !near(got, tt.want) {
			t.Errorf("%s: Load(%v) = %v, want %v", tt.name, tt.r, got, tt.want)
		}
	}
	if !near(p.Total(), 280) {
		t.Errorf("Total = %v, want 280", p.Total())
	}
}

func TestProfileOverlapAdds(t *testing.T) {
	// Two replicas of one range each report half its load; a third range
	// overlaps part of it.
	p := NewLoadProfile([]keyspace.RangeLoad{rl(0, half, 10), rl(0, half, 10), rl(half/2, half, 20)})
	if !near(p.Load(rng(0, half/2)), 10) { // 20 over [0,half) -> 10 in first half of it
		t.Errorf("first half: %v", p.Load(rng(0, half/2)))
	}
	if !near(p.Load(rng(half/2, half)), 10+20) {
		t.Errorf("second half: %v", p.Load(rng(half/2, half)))
	}
	if !near(p.Reported(), 40) {
		t.Errorf("Reported = %v", p.Reported())
	}
}

func TestProfileOrderIndependent(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	for c := 0; c < 100; c++ {
		in := randomLoad(r, 1+r.Intn(30))
		want := NewLoadProfile(in)
		for k := 0; k < 3; k++ {
			shuf := append([]keyspace.RangeLoad(nil), in...)
			r.Shuffle(len(shuf), func(i, j int) { shuf[i], shuf[j] = shuf[j], shuf[i] })
			got := NewLoadProfile(shuf)
			for q := 0; q < 10; q++ {
				a, b := r.Uint64()%keyspace.Size, r.Uint64()%keyspace.Size
				rg := rng(min(a, b), max(a, b)+1)
				if got.Load(rg) != want.Load(rg) {
					t.Fatalf("Load(%v) depends on input order: %v vs %v", rg, got.Load(rg), want.Load(rg))
				}
			}
		}
	}
}

func randomLoad(r *rand.Rand, n int) []keyspace.RangeLoad {
	out := make([]keyspace.RangeLoad, 0, n)
	for i := 0; i < n; i++ {
		a, b := r.Uint64()%keyspace.Size, r.Uint64()%keyspace.Size
		if a == b {
			continue
		}
		out = append(out, rl(min(a, b), max(a, b), r.Float64()*100))
	}
	return out
}

func TestProfileAdditiveAndConserving(t *testing.T) {
	r := rand.New(rand.NewSource(5))
	for c := 0; c < 200; c++ {
		in := randomLoad(r, 1+r.Intn(20))
		p := NewLoadProfile(in)
		var reported float64
		for _, x := range in {
			reported += x.Load
		}
		if !p.Measured() {
			continue
		}
		if !near(p.Reported(), reported) {
			t.Fatalf("Reported %v, want %v", p.Reported(), reported)
		}
		if !near(p.Load(rng(0, keyspace.Size)), p.Total()) {
			t.Fatalf("whole-space load %v != Total %v", p.Load(rng(0, keyspace.Size)), p.Total())
		}
		if p.Total() < p.Reported()-1e-9 {
			t.Fatalf("Total %v below Reported %v", p.Total(), p.Reported())
		}
		// Adjacent ranges sum to their union.
		cuts := []uint64{0, keyspace.Size}
		for i := 0; i < 8; i++ {
			cuts = append(cuts, r.Uint64()%keyspace.Size)
		}
		sortU(cuts)
		var sum float64
		for i := 0; i+1 < len(cuts); i++ {
			if cuts[i] == cuts[i+1] {
				continue
			}
			l := p.Load(rng(cuts[i], cuts[i+1]))
			if l < 0 {
				t.Fatalf("negative load %v", l)
			}
			sum += l
		}
		if !near(sum, p.Total()) {
			t.Fatalf("pieces sum to %v, total %v", sum, p.Total())
		}
	}
}

func sortU(xs []uint64) {
	for i := 1; i < len(xs); i++ {
		for j := i; j > 0 && xs[j] < xs[j-1]; j-- {
			xs[j], xs[j-1] = xs[j-1], xs[j]
		}
	}
}

// TestProfileDensityPrecisionNextToHotKey is the regression test for a
// cancellation bug: the profile's sweep kept one running density sum, so a
// one-key range carrying a hot key (density ~1e4 per key) left a rounding
// residue of ~1e-12 per key behind it, swamping the true density of the wide
// cold ranges after it (~1e-13 per key). Every range from there to the end
// of the key space was then modelled as idle or as many times hotter than it
// was; weighted-move merged real load onto one task for dozens of rounds
// (sim scenario hotkey-10/t100/r3 went from imbalance 3.3 to 19).
func TestProfileDensityPrecisionNextToHotKey(t *testing.T) {
	const hot = keyspace.Size / 3
	var load []keyspace.RangeLoad
	var want []float64
	var ranges []keyspace.Range
	add := func(lo, hi uint64, l float64, reps int) {
		for range reps {
			load = append(load, rl(lo, hi, l/float64(reps)))
		}
		ranges = append(ranges, keyspace.Range{Start: lo, End: hi})
		want = append(want, l)
	}
	// Cold ranges of 1/1000 of the key space, the hot key alone in a range of
	// width 1 replicated three times, then cold ranges to the end.
	step := keyspace.Size / 1000
	lo := uint64(0)
	for lo+step <= hot {
		add(lo, lo+step, 900, 1)
		lo += step
	}
	add(lo, hot, 900*float64(hot-lo)/float64(step), 1)
	add(hot, hot+1, 1e5/3*3, 3)
	for lo = hot + 1; lo < keyspace.Size; lo += step {
		hi := min(lo+step, keyspace.Size)
		add(lo, hi, 900*float64(hi-lo)/float64(step), 1)
	}
	got := NewLoadProfile(load).Project(ranges)
	for i := range want {
		if math.Abs(got[i]-want[i]) > 1e-6*max(want[i], 1) {
			t.Fatalf("range %d %v: projected %v, reported %v", i, ranges[i], got[i], want[i])
		}
	}
}

func TestSampleProfileRequiresCoverage(t *testing.T) {
	first := keyspace.RangeLoad{Range: keyspace.Range{Start: 0, End: half}, Load: 10}
	second := keyspace.RangeLoad{Range: keyspace.Range{Start: half, End: keyspace.Size}, Load: 1}
	if p := NewSampleProfile([]keyspace.RangeLoad{first, second}); p != nil {
		t.Fatal("legacy reports enabled noise detection")
	}
	first.Samples = 100
	if p := NewSampleProfile([]keyspace.RangeLoad{first, second}); p != nil {
		t.Fatal("a material part of the load has no counts")
	}
	second.Load = 0.01 // a small rounded-to-zero count must not disable it
	p := NewSampleProfile([]keyspace.RangeLoad{first, second})
	if p == nil || !near(p.Total(), 100) || p.Load(second.Range) != 0 {
		t.Fatalf("sample profile = %+v; want only the 100 known samples", p)
	}
}

func TestProjectLoadMisalignedRanges(t *testing.T) {
	// Load was measured against 2 ranges; the assignment now has 4.
	ranges := make([]keyspace.RangeAssignment, 4)
	for i := range ranges {
		ranges[i].Start = uint64(i) * (keyspace.Size / 4)
	}
	got := ProjectLoad(ranges, []keyspace.RangeLoad{rl(0, half, 8), rl(half, keyspace.Size, 2)})
	want := []float64{4, 4, 1, 1}
	for i := range want {
		if !near(got[i], want[i]) {
			t.Errorf("range %d: %v, want %v", i, got[i], want[i])
		}
	}
	if r := RangeBounds(ranges); r[0] != rng(0, keyspace.Size/4) || r[3].End != keyspace.Size {
		t.Errorf("RangeBounds = %v", r)
	}
}

func tasksN(n int) []keyspace.Task {
	out := make([]keyspace.Task, n)
	for i := range out {
		out[i] = keyspace.Task{ID: keyspace.TaskID(fmt.Sprintf("t%03d", i)), Incarnation: "i", Address: "a"}
	}
	return out
}

func TestTaskLoadsAndImbalance(t *testing.T) {
	ranges := []keyspace.RangeAssignment{
		{Start: 0, Replicas: []keyspace.Replica{{Task: "a"}, {Task: "b"}}},
		{Start: 100, Replicas: []keyspace.Replica{{Task: "a"}}},
		{Start: 200, Replicas: []keyspace.Replica{{Task: "c"}}},
	}
	loads := TaskLoads(ranges, []float64{10, 20, 6})
	if loads["a"] != 25 || loads["b"] != 5 || loads["c"] != 6 || len(loads) != 3 {
		t.Fatalf("loads = %v", loads)
	}
	tasks := []keyspace.Task{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "idle"}}
	u := Utilization(tasks, loads)
	if u[0] != 25 || u[3] != 0 {
		t.Errorf("utilization = %v", u)
	}
	// mean of {25,5,6,0} = 9; max 25.
	if got := Imbalance(tasks, loads); !near(got, 25.0/9) {
		t.Errorf("Imbalance = %v", got)
	}
	// Capacity normalizes: a has capacity 5, so its utilization is 5.
	tasks[0].Capacity = 5
	if got := Imbalance(tasks, loads); !near(got, 6.0/4) { // {5,5,6,0}: mean 4, max 6
		t.Errorf("Imbalance with capacity = %v", got)
	}
	if got := Imbalance(tasks, nil); got != 1 {
		t.Errorf("no load: %v, want 1", got)
	}
	if got := ImbalanceOf([]float64{3, 3, 3}); !near(got, 1) {
		t.Errorf("perfect balance: %v", got)
	}
}

func TestProfileHostileLoads(t *testing.T) {
	nan, inf := math.NaN(), math.Inf(1)
	tests := []struct {
		name     string
		in       []keyspace.RangeLoad
		measured bool
	}{
		{"max float", []keyspace.RangeLoad{rl(0, half, math.MaxFloat64)}, true},
		{"two overlapping max floats", []keyspace.RangeLoad{rl(0, half, math.MaxFloat64), rl(0, half, math.MaxFloat64)}, true},
		{"many overlapping huge", func() []keyspace.RangeLoad {
			var out []keyspace.RangeLoad
			for i := 0; i < 1000; i++ {
				out = append(out, rl(0, keyspace.Size, 1e300))
			}
			return out
		}(), true},
		{"huge on one key", []keyspace.RangeLoad{rl(5, 6, math.MaxFloat64)}, true},
		{"nan and inf dropped, rest kept", []keyspace.RangeLoad{rl(0, half, nan), rl(half, keyspace.Size, inf), rl(10, 20, 4)}, true},
		{"only nan and inf", []keyspace.RangeLoad{rl(0, half, nan), rl(half, keyspace.Size, inf)}, false},
		{"subnormal underflows to no load", []keyspace.RangeLoad{rl(0, keyspace.Size, math.SmallestNonzeroFloat64)}, false},
	}
	for _, tt := range tests {
		p := NewLoadProfile(tt.in)
		if p.Measured() != tt.measured {
			t.Errorf("%s: Measured() = %v, want %v", tt.name, p.Measured(), tt.measured)
		}
		for _, v := range []float64{p.Total(), p.Reported(), p.Load(rng(0, keyspace.Size)), p.Load(rng(5, 6)), p.Load(rng(0, half)), p.Load(rng(half-3, half+3))} {
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
				t.Errorf("%s: non-finite or negative figure %v (total %v)", tt.name, v, p.Total())
			}
		}
		ranges := []keyspace.RangeAssignment{{Start: 0}, {Start: 5}, {Start: 6}, {Start: half}}
		for i, v := range p.Project(RangeBounds(ranges)) {
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
				t.Errorf("%s: projected range %d = %v", tt.name, i, v)
			}
		}
		if !p.Measured() && (!near(p.Total(), 1) || p.Reported() != 0) {
			t.Errorf("%s: fallback total %v reported %v", tt.name, p.Total(), p.Reported())
		}
	}
	// A clamped load still counts, relative to the others: the huge range is
	// the hottest by far.
	p := NewLoadProfile([]keyspace.RangeLoad{rl(0, half, math.MaxFloat64), rl(half, keyspace.Size, 1)})
	if p.Load(rng(0, half)) < 1e17 || p.Load(rng(0, half)) > MaxRangeLoad*(1+1e-9) {
		t.Errorf("clamped load = %v, want about %v", p.Load(rng(0, half)), MaxRangeLoad)
	}
}

func TestImbalanceNonFinite(t *testing.T) {
	for _, u := range [][]float64{{math.Inf(1), 1}, {math.NaN(), 1}, {math.Inf(1), math.Inf(1)}, {}, {0, 0}} {
		if got := ImbalanceOf(u); math.IsNaN(got) || math.IsInf(got, 0) || got < 1 {
			t.Errorf("ImbalanceOf(%v) = %v, want finite >= 1", u, got)
		}
	}
}

func TestSetStatsUnmeasuredIsBalanced(t *testing.T) {
	tasks := tasksN(2)
	a := asgn(tasks, ids("t000"), ids("t000")) // all width on one task: width imbalance 2
	if got := AssignmentImbalance(tasks, a, NewLoadProfile(nil)); !near(got, 2) {
		t.Fatalf("width imbalance = %v, want 2", got)
	}
	FillStats(a, tasks, NewLoadProfile(nil), "x", "why")
	if a.Stats.Imbalance != 1 || a.Stats.TotalLoad != 0 || !strings.Contains(a.Stats.Reason, NoLoadNote) {
		t.Errorf("unmeasured stats = %+v, want imbalance 1, total 0 and the no-load note", a.Stats)
	}
	measured := NewLoadProfile([]keyspace.RangeLoad{rl(0, keyspace.Size, 10)})
	FillStats(a, tasks, measured, "x", "why")
	if !near(a.Stats.Imbalance, 2) || a.Stats.TotalLoad != 10 || strings.Contains(a.Stats.Reason, NoLoadNote) {
		t.Errorf("measured stats = %+v, want imbalance 2, total 10", a.Stats)
	}
	SetStats(a, math.NaN(), measured, "x", "why")
	if a.Stats.Imbalance != 1 {
		t.Errorf("NaN imbalance published as %v", a.Stats.Imbalance)
	}
}

func TestMeasuredImbalance(t *testing.T) {
	tasks := []keyspace.Task{{ID: "a"}, {ID: "b"}, {ID: "c", Capacity: 2}}
	r := keyspace.Range{Start: 0, End: keyspace.Size}
	// One range on a and b, served 3:1 by them (routers that do not spread
	// it evenly), and c at the mean utilization: max/mean = 3/2.
	load := []keyspace.RangeLoad{{Range: r, Load: 6, Task: "a"}, {Range: r, Load: 2, Task: "b"}, {Range: r, Load: 8, Task: "c"}}
	if got, ok := MeasuredImbalance(tasks, load); !ok || math.Abs(got-1.5) > 1e-12 {
		t.Errorf("MeasuredImbalance = %v, %v; want 1.5", got, ok)
	}
	// Unattributed load (the router source): unknown.
	if _, ok := MeasuredImbalance(tasks, append(load, keyspace.RangeLoad{Range: r, Load: 1})); ok {
		t.Error("unattributed load measured")
	}
	// No load, or only from tasks outside the set: unknown.
	if _, ok := MeasuredImbalance(tasks, nil); ok {
		t.Error("no load measured")
	}
	if _, ok := MeasuredImbalance(tasks, []keyspace.RangeLoad{{Range: r, Load: 1, Task: "gone"}}); ok {
		t.Error("load of a departed task measured")
	}
}
