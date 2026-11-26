package sim_test

import (
	"math"
	"testing"

	"github.com/reliant-labs/ranger/pkg/balancer/sim"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// series builds samples from imbalances and churns (churn[0] is ignored:
// sample 0 is the initial state).
func series(imb []float64, churn []float64) []sim.Sample {
	out := make([]sim.Sample, len(imb))
	for i := range imb {
		out[i].Imbalance = imb[i]
		if i < len(churn) {
			out[i].Churn = churn[i]
		}
	}
	return out
}

func TestAnalyzeDefinitions(t *testing.T) {
	c := sim.Criteria{Target: 1.1, Window: 3, ChurnEpsilon: 0.001, SwingDelta: 0.01}
	for _, tc := range []struct {
		name         string
		imb, churn   []float64
		dist         []int
		wantTarget   int
		wantSteady   int
		wantCum      float64
		wantOsc      bool
		wantRecovery []sim.Recovery
	}{
		{
			name: "already balanced", imb: []float64{1.0, 1.0, 1.0, 1.0}, churn: []float64{0, 0, 0, 0},
			wantTarget: 0, wantSteady: 0,
		},
		{
			// Converges by round 3, then holds.
			name: "converges", imb: []float64{3, 2, 1.5, 1.08, 1.05, 1.05, 1.05, 1.05},
			churn:      []float64{0, 0.09, 0.09, 0.05, 0.0005, 0, 0, 0},
			wantTarget: 3, wantSteady: 3, wantCum: 0.23,
		},
		{
			// Dips below target for fewer than K rounds: not reached there.
			name: "transient dip", imb: []float64{3, 1.05, 1.5, 1.4, 1.09, 1.09, 1.09, 1.09},
			churn:      []float64{0, 0.1, 0.1, 0.1, 0.1, 0, 0, 0},
			wantTarget: 4, wantSteady: 4, wantCum: 0.4,
		},
		{
			// A plateau above target: never reaches target, but is steady.
			name: "plateau", imb: []float64{9, 8, 7.9, 7.9, 7.9, 7.9}, churn: []float64{0, 0.01, 0.0001, 0, 0, 0},
			wantTarget: -1, wantSteady: 1, wantCum: 0.01,
		},
		{
			// Keeps churning and see-saws: never steady, oscillating.
			name: "see-saw", imb: []float64{1.3, 1.2, 1.3, 1.2, 1.3, 1.2, 1.3, 1.2},
			churn:      []float64{0, 0.01, 0.01, 0.01, 0.01, 0.01, 0.01, 0.01},
			wantTarget: -1, wantSteady: -1, wantCum: 0.07, wantOsc: true,
		},
		{
			// A disturbance at round 4 (visible in sample 5); recovery takes
			// 2 rounds to target and is steady after 1 more.
			name: "recovery", imb: []float64{2, 1.05, 1.05, 1.05, 1.05, 1.8, 1.3, 1.05, 1.05, 1.05, 1.05},
			churn:      []float64{0, 0.05, 0, 0, 0, 0.02, 0.05, 0.01, 0, 0, 0},
			dist:       []int{4},
			wantTarget: 1, wantSteady: 1, wantCum: 0.05,
			wantRecovery: []sim.Recovery{{Round: 4, RoundsToTarget: 3, RoundsToSteady: 3, Churn: 0.08}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := sim.Analyze(series(tc.imb, tc.churn), tc.dist, c)
			if e.RoundsToTarget != tc.wantTarget || e.RoundsToSteady != tc.wantSteady {
				t.Errorf("target %d steady %d, want %d %d", e.RoundsToTarget, e.RoundsToSteady, tc.wantTarget, tc.wantSteady)
			}
			if math.Abs(e.CumulativeChurn-tc.wantCum) > 1e-9 {
				t.Errorf("cumulative churn %v, want %v", e.CumulativeChurn, tc.wantCum)
			}
			if e.Oscillating != tc.wantOsc {
				t.Errorf("oscillating %v, want %v (%+v)", e.Oscillating, tc.wantOsc, e)
			}
			if len(e.Recoveries) != len(tc.wantRecovery) {
				t.Fatalf("recoveries %+v, want %+v", e.Recoveries, tc.wantRecovery)
			}
			for i, r := range e.Recoveries {
				w := tc.wantRecovery[i]
				if r.Round != w.Round || r.RoundsToTarget != w.RoundsToTarget || r.RoundsToSteady != w.RoundsToSteady || math.Abs(r.Churn-w.Churn) > 1e-9 {
					t.Errorf("recovery %d = %+v, want %+v", i, r, w)
				}
			}
			if e.FinalImbalance != tc.imb[len(tc.imb)-1] {
				t.Errorf("final %v", e.FinalImbalance)
			}
		})
	}
}

func TestAnalyzeRelapseAndCycle(t *testing.T) {
	c := sim.Criteria{Target: 1.1, Window: 2, ChurnEpsilon: 0.001, SwingDelta: 0.01}
	// Settles, then churn comes back while imbalance see-saws.
	imb := []float64{2, 1.05, 1.05, 1.05, 1.2, 1.05, 1.2, 1.05, 1.2}
	churn := []float64{0, 0.05, 0, 0, 0.01, 0.01, 0.01, 0.01, 0.01}
	e := sim.Analyze(series(imb, churn), nil, c)
	if e.RoundsToSteady != 1 || e.Relapses < 2 || e.Reversals < 2 || !e.Oscillating {
		t.Errorf("relapse not flagged: %+v", e)
	}
	// An assignment that comes back identical after rounds that changed it
	// is a limit cycle, even with little imbalance movement.
	s := series([]float64{1.2, 1.15, 1.15, 1.15, 1.15, 1.15}, []float64{0, 0.01, 0.01, 0.01, 0.01, 0.01})
	for i, fp := range []uint64{1, 2, 3, 2, 3, 2} {
		s[i].Fingerprint = fp
	}
	e = sim.Analyze(s, nil, c)
	if e.CyclePeriod != 2 || !e.Oscillating {
		t.Errorf("cycle not found: %+v", e)
	}
	// The same fingerprint with no churn in between is just "unchanged".
	for i := range s {
		s[i].Fingerprint, s[i].Churn = 7, 0
	}
	if e = sim.Analyze(s, nil, c); e.CyclePeriod != 0 || e.Oscillating {
		t.Errorf("unchanged assignment flagged: %+v", e)
	}
}

func TestAnalyzeEdges(t *testing.T) {
	if e := sim.Analyze(nil, nil, sim.Criteria{}); e.RoundsToTarget != -1 || e.RoundsToSteady != -1 {
		t.Errorf("empty series: %+v", e)
	}
	// Zero criteria take the defaults.
	e := sim.Analyze(series([]float64{1, 1}, nil), nil, sim.Criteria{})
	if e.Criteria != sim.DefaultCriteria() {
		t.Errorf("criteria %+v, want defaults", e.Criteria)
	}
	// Too short to confirm K rounds: never.
	if e.RoundsToTarget != -1 || e.RoundsToSteady != -1 {
		t.Errorf("unconfirmed series: %+v", e)
	}
	// Disturbances out of range, duplicated or at round 0 are ignored.
	e = sim.Analyze(series(make([]float64, 12), nil), []int{0, -3, 5, 5, 99}, sim.DefaultCriteria())
	if len(e.Recoveries) != 1 || e.Recoveries[0].Round != 5 {
		t.Errorf("recoveries %+v", e.Recoveries)
	}
}

func TestFingerprint(t *testing.T) {
	tr := run(t, sim.Config{Balancer: wm(t, nil), Workload: sim.Zipf(2000, 1.0, 0.1, 100), Tasks: tasksN(6), Rounds: 3})
	a := tr.Final
	if sim.Fingerprint(a) == 0 || sim.Fingerprint(nil) != 0 {
		t.Fatal("fingerprint zero")
	}
	if sim.Fingerprint(a) != sim.Fingerprint(a.Clone()) {
		t.Error("clone fingerprints differ")
	}
	if sim.Fingerprint(a) == sim.Fingerprint(tr.Bootstrap) {
		t.Error("a changed assignment kept its fingerprint")
	}
	// Splitting a range without moving keys keeps the fingerprint.
	split := a.Clone()
	r := split.Range(0)
	mid := r.Start + r.Width()/2
	s0 := split.Ranges[0]
	s1 := keyspace.RangeAssignment{Start: mid, Replicas: append([]keyspace.Replica(nil), s0.Replicas...)}
	split.Ranges = append([]keyspace.RangeAssignment{s0, s1}, split.Ranges[1:]...)
	if err := split.Validate(); err != nil {
		t.Fatal(err)
	}
	if sim.Fingerprint(split) != sim.Fingerprint(a) {
		t.Error("an ownership-preserving split changed the fingerprint")
	}
}

func TestLowerBound(t *testing.T) {
	eq := tasksN(10)
	for _, tc := range []struct {
		name  string
		w     sim.Workload
		tasks []keyspace.Task
		reps  int
		want  float64
	}{
		{"continuous", sim.Uniform(100), eq, 1, 1},
		{"hotrange is continuous", sim.HotRange(1, 0.001, 0.9, 100), eq, 1, 1},
		// One key with 30% of load over 10 tasks: 3x the mean task load.
		{"hot key", sim.HotKey(0.3, 100), eq, 1, 3},
		{"hot key replicated", sim.HotKey(0.3, 100), eq, 3, 1},
		{"hot key, replicas capped by tasks", sim.HotKey(0.9, 100), eq[:2], 5, 1},
		{"small hot key", sim.HotKey(0.05, 100), eq, 1, 1},
		{"mix takes hottest component", sim.Mix(sim.Uniform(50), sim.HotKey(0.4, 50)), eq, 1, 2},
	} {
		if got := sim.LowerBound(tc.w, 0, tc.tasks, tc.reps); math.Abs(got-tc.want) > 1e-9 {
			t.Errorf("%s: bound %v, want %v", tc.name, got, tc.want)
		}
	}
	// Zipf's hottest key is rank 1.
	z := sim.Zipf(100, 1.0, 0, 100)
	var h float64
	for k := 1; k <= 100; k++ {
		h += 1 / float64(k)
	}
	if got, want := sim.LowerBound(z, 0, eq, 1), 100/h/10; math.Abs(got-want) > 1e-9 {
		t.Errorf("zipf bound %v, want %v", got, want)
	}
	// Unequal capacities: a hot key of 40% on the biggest of tasks of
	// capacity 1,1,2 (C=4, L/C=25): M0 = 40/2 = 20 < 25 -> balanced load
	// fits, bound 1. At 60%: M0 = 30; filling the small tasks to 30 first
	// leaves 40 for the big one (u=20), mean (30+30+20)/3, bound 30/26.67.
	het := []keyspace.Task{{ID: "a", Capacity: 1}, {ID: "b", Capacity: 1}, {ID: "c", Capacity: 2}}
	if got := sim.LowerBound(sim.HotKey(0.4, 100), 0, het, 1); math.Abs(got-1) > 1e-9 {
		t.Errorf("het 40%%: %v", got)
	}
	if got, want := sim.LowerBound(sim.HotKey(0.6, 100), 0, het, 1), 30/(80.0/3); math.Abs(got-want) > 1e-9 {
		t.Errorf("het 60%%: %v, want %v", got, want)
	}
}

func TestNoiseSampler(t *testing.T) {
	// Exact measurements without Noise; Poisson counts with it, mean and
	// variance matching, deterministic per seed.
	w := sim.Uniform(1000)
	cfg := sim.Config{Balancer: uni(t), Workload: w, Tasks: tasksN(4), Rounds: 1}
	if _, err := sim.Run(cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Noise = &sim.Noise{RequestsPerRound: 0}
	if _, err := sim.Run(cfg); err == nil {
		t.Error("zero request rate accepted")
	}
	for _, lambda := range []float64{3, 50} {
		got := sim.SampleCounts(lambda, 20000, 9)
		var sum, sq float64
		for _, v := range got {
			sum += v
		}
		mean := sum / float64(len(got))
		for _, v := range got {
			sq += (v - mean) * (v - mean)
		}
		variance := sq / float64(len(got)-1)
		if math.Abs(mean-lambda) > 0.05*lambda || math.Abs(variance-lambda) > 0.1*lambda {
			t.Errorf("lambda %v: mean %v variance %v", lambda, mean, variance)
		}
		again := sim.SampleCounts(lambda, 20000, 9)
		for i := range got {
			if got[i] != again[i] {
				t.Fatalf("lambda %v: not deterministic", lambda)
			}
		}
	}
	if f := sim.NoiseFloor(100, 1000); math.Abs(f-1.0960) > 1e-3 {
		t.Errorf("noise floor %v", f)
	}
	if sim.NoiseFloor(1, 10) != 1 || sim.NoiseFloor(10, 0) != 1 {
		t.Error("degenerate noise floor")
	}
}

// scaled shrinks a catalog scenario to tasks tasks and rounds rounds,
// keeping its shape: membership events at the same rounds, and noise at the
// same request rate per task.
func scaled(s sim.Scenario, tasks, rounds int) sim.Scenario {
	if s.Noise != nil {
		n := *s.Noise
		n.RequestsPerRound = n.RequestsPerRound / float64(s.Tasks) * float64(tasks)
		s.Noise = &n
	}
	s.Tasks, s.Rounds = tasks, rounds
	return s
}
