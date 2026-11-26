package sim

import (
	"encoding/binary"
	"hash/fnv"
	"math"
	"slices"
	"sort"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Criteria are the thresholds that define equilibrium. DefaultCriteria holds
// the documented defaults; docs/simulation.md explains each.
type Criteria struct {
	// Target is the imbalance a balanced system must stay at or below.
	Target float64
	// Window is K: how many consecutive rounds a condition must hold before
	// it counts as reached.
	Window int
	// ChurnEpsilon is the per-round key churn (a fraction of the key space)
	// at or below which the assignment counts as unchanged.
	ChurnEpsilon float64
	// SwingDelta is the smallest change of imbalance between two rounds
	// that counts as a move up or down when looking for see-sawing.
	SwingDelta float64
}

// DefaultCriteria is target imbalance 1.10 held for 5 rounds, steady state at
// per-round churn of at most 0.1% of the key space for 5 rounds, and swings
// of at least 0.01 imbalance.
func DefaultCriteria() Criteria {
	return Criteria{Target: 1.10, Window: 5, ChurnEpsilon: 0.001, SwingDelta: 0.01}
}

// normalized replaces invalid fields with their defaults; the zero Criteria
// is DefaultCriteria (a zero ChurnEpsilon is otherwise valid: "no churn").
func (c Criteria) normalized() Criteria {
	d := DefaultCriteria()
	if c == (Criteria{}) {
		return d
	}
	if c.Target <= 0 || math.IsNaN(c.Target) {
		c.Target = d.Target
	}
	if c.Window <= 0 {
		c.Window = d.Window
	}
	if c.ChurnEpsilon < 0 || math.IsNaN(c.ChurnEpsilon) {
		c.ChurnEpsilon = d.ChurnEpsilon
	}
	if c.SwingDelta <= 0 || math.IsNaN(c.SwingDelta) {
		c.SwingDelta = d.SwingDelta
	}
	return c
}

// Sample is the state of a balanced system after one rebalancing round. A
// series of samples starts with the initial state (index 0, the bootstrap
// assignment); sample i is the state after the i-th rebalance.
type Sample struct {
	// Imbalance is the true imbalance of the state: max/mean of actual
	// per-task utilization, not what the balancer believed.
	Imbalance float64
	// Churn is the fraction of the key space whose replica set changed in
	// the round that produced this state (0 for the initial state).
	Churn float64
	// Fingerprint identifies the key-to-owners mapping of the state (see
	// Fingerprint); 0 means unknown and disables limit-cycle detection.
	Fingerprint uint64
}

// Equilibrium is what Analyze found in a series of samples.
//
// The series is cut into segments at each disturbance (a workload shift or a
// membership change). The headline figures describe the first segment: how
// the system converged from its initial skew. Each later segment is a
// Recovery: how it re-converged after that disturbance.
type Equilibrium struct {
	Criteria Criteria `json:"criteria"`
	// RoundsToTarget is the number of rebalances after which imbalance is at
	// most Criteria.Target and stays there for Criteria.Window consecutive
	// samples: the smallest i with samples i..i+K-1 all at or below target.
	// 0 means the initial state was already balanced; -1 means never (or not
	// confirmed before the segment ended).
	RoundsToTarget int `json:"rounds_to_target"`
	// RoundsToSteady is the number of rebalances after which the assignment
	// stops changing materially: the smallest i such that each of the next
	// Window rounds churns at most Criteria.ChurnEpsilon. It catches a
	// plateau above target, which RoundsToTarget alone reports as never.
	// -1 means never.
	RoundsToSteady int `json:"rounds_to_steady"`
	// SteadyImbalance is the imbalance at RoundsToSteady (0 when never).
	SteadyImbalance float64 `json:"steady_imbalance"`
	// FinalImbalance is the imbalance of the last sample.
	FinalImbalance float64 `json:"final_imbalance"`
	// CumulativeChurn is the key churn summed over the rounds up to steady
	// state (the cost of reaching equilibrium); over the whole first segment
	// when it is never reached.
	CumulativeChurn float64 `json:"cumulative_churn"`
	// TotalChurn is the key churn summed over every round.
	TotalChurn float64 `json:"total_churn"`
	// MaxRoundChurn is the largest single-round churn.
	MaxRoundChurn float64 `json:"max_round_churn"`
	// Relapses counts rounds after a segment's steady state was confirmed
	// whose churn exceeded ChurnEpsilon again, summed over segments.
	Relapses int `json:"relapses"`
	// Reversals counts direction changes of imbalance by at least
	// SwingDelta in each segment's tail (after steady state, or the second
	// half of a segment that never settled), summed over segments.
	Reversals int `json:"reversals"`
	// CyclePeriod is non-zero when an assignment recurred, identical, after
	// rounds that changed it: a limit cycle of that many rounds.
	CyclePeriod int `json:"cycle_period"`
	// Oscillating reports a limit cycle, or churn that relapses (twice or
	// more) while imbalance see-saws (two or more reversals), or a segment
	// that never settles and see-saws.
	Oscillating bool `json:"oscillating"`
	// Recoveries describes each disturbance after the first segment.
	Recoveries []Recovery `json:"recoveries,omitempty"`
}

// Recovery is how the system re-converged after one disturbance.
type Recovery struct {
	// Round is the round at whose start the disturbance happened.
	Round int `json:"round"`
	// RoundsToTarget and RoundsToSteady count rebalances from Round, with
	// the definitions of Equilibrium's fields; a re-reached target counts
	// at least 1, since the state before the round predates the change.
	RoundsToTarget int `json:"rounds_to_target"`
	RoundsToSteady int `json:"rounds_to_steady"`
	// Churn is the key churn summed until steady state (or until the next
	// disturbance when it never settled).
	Churn float64 `json:"churn"`
}

// MaxRecoveryRounds is the largest RoundsToTarget over the recoveries, or
// -1 if any recovery never reached target. It is 0 with no recoveries.
func (e Equilibrium) MaxRecoveryRounds() int {
	m := 0
	for _, r := range e.Recoveries {
		if r.RoundsToTarget < 0 {
			return -1
		}
		m = max(m, r.RoundsToTarget)
	}
	return m
}

// Analyze measures convergence over samples (index 0 is the initial state).
// disturbances lists the rounds at whose start the workload or the task set
// changed; round d's change is first visible in sample d+1. It is pure and
// deterministic.
func Analyze(samples []Sample, disturbances []int, c Criteria) Equilibrium {
	c = c.normalized()
	e := Equilibrium{Criteria: c, RoundsToTarget: -1, RoundsToSteady: -1}
	if len(samples) == 0 {
		return e
	}
	e.FinalImbalance = samples[len(samples)-1].Imbalance
	for _, s := range samples[1:] {
		e.TotalChurn += s.Churn
		e.MaxRoundChurn = max(e.MaxRoundChurn, s.Churn)
	}

	// Segment boundaries in sample indexes: segment k starts at the sample
	// before disturbance k reacts (d) and ends before the next one's.
	ds := uniqueSorted(disturbances, len(samples)-1)
	starts := append([]int{0}, ds...)
	for k, d := range starts {
		end := len(samples)
		if k+1 < len(starts) {
			end = starts[k+1] + 1
		}
		seg := analyzeSegment(samples, d, end, k > 0, c)
		e.Relapses += seg.relapses
		e.Reversals += seg.reversals
		if seg.cycle > 0 && e.CyclePeriod == 0 {
			e.CyclePeriod = seg.cycle
		}
		if seg.oscillating {
			e.Oscillating = true
		}
		if k == 0 {
			e.RoundsToTarget, e.RoundsToSteady, e.CumulativeChurn = seg.target, seg.steady, seg.churn
			if seg.steady >= 0 {
				e.SteadyImbalance = samples[seg.steady].Imbalance
			}
			continue
		}
		e.Recoveries = append(e.Recoveries, Recovery{
			Round: d, RoundsToTarget: rel(seg.target, d), RoundsToSteady: rel(seg.steady, d), Churn: seg.churn,
		})
	}
	return e
}

type segment struct {
	target, steady      int // absolute sample indexes, -1 for never
	churn               float64
	relapses, reversals int
	cycle               int
	oscillating         bool
}

// analyzeSegment examines samples[start:end]. For a recovery segment
// (afterDisturbance) sample start predates the change, so the target can
// only be re-reached from start+1.
func analyzeSegment(samples []Sample, start, end int, afterDisturbance bool, c Criteria) segment {
	seg := segment{target: -1, steady: -1}
	from := start
	if afterDisturbance {
		from = start + 1
	}
	for i := from; i+c.Window <= end; i++ {
		if allAtMost(samples[i:i+c.Window], c.Target) {
			seg.target = i
			break
		}
	}
	for i := start; i+c.Window < end; i++ {
		ok := true
		for _, s := range samples[i+1 : i+1+c.Window] {
			if s.Churn > c.ChurnEpsilon {
				ok = false
				break
			}
		}
		if ok {
			seg.steady = i
			break
		}
	}
	upTo := end - 1
	if seg.steady >= 0 {
		upTo = seg.steady
	}
	for _, s := range samples[start+1 : upTo+1] {
		seg.churn += s.Churn
	}

	tail := start + (end-start)/2
	if seg.steady >= 0 {
		tail = seg.steady
		for _, s := range samples[min(seg.steady+c.Window+1, end):end] {
			if s.Churn > c.ChurnEpsilon {
				seg.relapses++
			}
		}
	}
	seg.reversals = reversals(samples[tail:end], c.SwingDelta)
	seg.cycle = cycle(samples[start:end])
	seg.oscillating = seg.cycle > 0 ||
		(seg.relapses >= 2 && seg.reversals >= 2) ||
		(seg.steady < 0 && seg.reversals >= 2)
	return seg
}

// reversals counts direction changes of imbalance, ignoring moves smaller
// than delta.
func reversals(samples []Sample, delta float64) int {
	n, dir := 0, 0
	last := math.NaN()
	for _, s := range samples {
		if math.IsNaN(last) {
			last = s.Imbalance
			continue
		}
		d := s.Imbalance - last
		if math.Abs(d) < delta {
			continue
		}
		nd := 1
		if d < 0 {
			nd = -1
		}
		if dir != 0 && nd != dir {
			n++
		}
		dir, last = nd, s.Imbalance
	}
	return n
}

// cycle returns the period of the first assignment that recurs after rounds
// that changed it, or 0.
func cycle(samples []Sample) int {
	seen := map[uint64]int{}
	var churnSince []float64 // cumulative churn up to each index
	var cum float64
	for i, s := range samples {
		if i > 0 {
			cum += s.Churn
		}
		churnSince = append(churnSince, cum)
		if s.Fingerprint == 0 {
			continue
		}
		if j, ok := seen[s.Fingerprint]; ok && churnSince[i]-churnSince[j] > 0 {
			return i - j
		}
		seen[s.Fingerprint] = i
	}
	return 0
}

// Fingerprint hashes the key-to-owners mapping of a: adjacent slices with the
// same replica set hash as one range, so splits and merges that move no key do
// not change it, and replica order does not matter. It is never 0 for a
// non-nil assignment.
func Fingerprint(a *keyspace.Assignment) uint64 {
	if a == nil {
		return 0
	}
	h := fnv.New64a()
	var buf [8]byte
	var prev []string
	for i, s := range a.Slices {
		ids := make([]string, len(s.Replicas))
		for j, r := range s.Replicas {
			ids[j] = string(r.Task)
		}
		sort.Strings(ids)
		if i > 0 && slices.Equal(ids, prev) {
			continue
		}
		binary.BigEndian.PutUint64(buf[:], s.Start)
		_, _ = h.Write(buf[:])
		for _, id := range ids {
			_, _ = h.Write([]byte(id))
			_, _ = h.Write([]byte{0})
		}
		_, _ = h.Write([]byte{1})
		prev = ids
	}
	return max(h.Sum64(), 1)
}

func allAtMost(samples []Sample, limit float64) bool {
	for _, s := range samples {
		if s.Imbalance > limit || math.IsNaN(s.Imbalance) {
			return false
		}
	}
	return true
}

func rel(abs, origin int) int {
	if abs < 0 {
		return -1
	}
	return abs - origin
}

// uniqueSorted returns the rounds of ds in (0, last), sorted and deduplicated.
// A disturbance at round 0 is part of the initial skew.
func uniqueSorted(ds []int, last int) []int {
	out := make([]int, 0, len(ds))
	for _, d := range ds {
		if d > 0 && d < last {
			out = append(out, d)
		}
	}
	sort.Ints(out)
	j := 0
	for i, d := range out {
		if i == 0 || d != out[j-1] {
			out[j] = d
			j++
		}
	}
	return out[:j]
}
