package sim

import (
	"math"
	"sort"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// LowerBound is a lower bound on the imbalance any assignment of w's round
// load over tasks can reach with at most maxReplicas replicas per slice,
// counting only what no balancer can work around: a single key cannot be
// split.
//
// The hottest key (Granular.HottestKey, h) lands in one slice whose load is
// shared equally by its R = min(maxReplicas, len(tasks)) replicas, on R
// distinct tasks. One of them has utilization at least h/R divided by its
// capacity, so at best (the R largest tasks) the maximum utilization is
//
//	M >= M0 = max(L/C, h / (R x c_R))
//
// with L the total load, C the total capacity and c_R the R-th largest
// capacity (L/C because the load must fit somewhere). Imbalance is M over the
// mean utilization, and the mean is largest when the smallest tasks are filled
// to M first; that ratio only grows with M, so the bound is M0 over that
// greedy mean. For equal capacities it is simply
//
//	max(1, hottestKeyLoad / meanTaskLoad / R).
//
// Continuous workloads (no Granular) have bound 1.
func LowerBound(w Workload, round int, tasks []keyspace.Task, maxReplicas int) float64 {
	g, ok := w.(Granular)
	if !ok || len(tasks) == 0 {
		return 1
	}
	h := g.HottestKey(round)
	total := w.Load(round, keyspace.Range{Start: 0, End: keyspace.Size})
	if !(h > 0) || !(total > 0) {
		return 1
	}
	caps := make([]float64, len(tasks))
	var capSum float64
	for i, t := range tasks {
		caps[i] = t.EffectiveCapacity()
		capSum += caps[i]
	}
	sort.Float64s(caps)
	r := min(max(maxReplicas, 1), len(tasks))
	m0 := max(total/capSum, h/float64(r)/caps[len(caps)-r])

	// The largest mean utilization with every task at most m0: fill the
	// smallest tasks to m0 first.
	var sumUtil float64
	left := total
	for _, c := range caps {
		if left <= 0 {
			break
		}
		take := min(m0*c, left)
		sumUtil += take / c
		left -= take
	}
	b := m0 / (sumUtil / float64(len(caps)))
	if math.IsNaN(b) || math.IsInf(b, 0) {
		return 1
	}
	return max(1, b)
}
