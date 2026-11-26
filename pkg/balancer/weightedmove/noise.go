package weightedmove

import "math"

// Noise awareness. A load report counts requests in a window, so a task's
// measured load is a sample: a task that served n requests reports n ± √n.
// Even a perfectly even job then measures an imbalance above 1 — the maximum
// of N noisy task loads over their mean — and a balancer that acts on it
// moves keys every round to "fix" noise. The load reports' sample counts
// (keyspace.RangeLoad.Samples) let the balancer size that noise.

// noiseExcess is how far above 1 pure sampling noise puts the measured
// imbalance of a perfectly balanced job: sqrt(2 ln N) x sigma, the expected
// maximum of N standard normals (to first order) times sigma, the relative
// noise of one task's load at the mean utilization.
//
// A task of capacity c at the mean utilization serves a share c/C of the
// job's S measurements, so sigma = 1/sqrt(S c / C); the smallest task is the
// noisiest, and sets it. For N equal tasks that is 1/sqrt(lambda), lambda the
// measurements per task: the excess is sqrt(2 ln N / lambda). It is 0 when
// sample counts are unknown, or with fewer than two tasks.
func (s *state) noiseExcess() float64 {
	if s.samples == nil || len(s.tasks) < 2 {
		return 0
	}
	var total, capSum float64
	capMin := math.Inf(1)
	for _, sl := range s.ranges {
		total += sl.samp
	}
	for _, c := range s.capv {
		capSum += c
		capMin = min(capMin, c)
	}
	if !(total > 0) || !(capMin > 0) {
		return 0
	}
	sigma := math.Sqrt(capSum / (total * capMin))
	return math.Sqrt(2*math.Log(float64(len(s.tasks)))) * sigma
}

// signal reports whether a phase 4 move of range sl, whose load changes on
// the tasks as ds says, is a decision on measured signal rather than noise:
// its benefit (the drop in the largest touched utilization) must exceed
// margin times the largest uncertainty of the utilization changes. Each
// delta is a share of the same range's estimated load, whose relative
// standard error is 1/sqrt(sl.samp). With counts unknown every move qualifies.
func (s *state) signal(sl *workRange, ds []delta, benefit, margin float64) bool {
	if s.samples == nil || margin <= 0 {
		return true
	}
	if !(sl.samp > 0) {
		return false
	}
	var change float64
	for _, d := range ds {
		change = max(change, math.Abs(d.d)/s.capv[d.t])
	}
	return benefit > margin*change/math.Sqrt(sl.samp)
}
