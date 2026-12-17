package balancer

import (
	"cmp"
	"math"
	"slices"
	"sort"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// LoadProfile is the balancers' load model: a piecewise-constant load
// density over the whole key space, built from the load ranges tasks
// reported. Within a reported range load is assumed uniform per key, so a
// profile can answer "how much load is in [a, b)?" for any range, whether or
// not it lines up with the boundaries the load was measured against.
//
// Reported ranges may overlap (each replica of a range reports its own
// share); overlapping loads add, as Input.Load specifies.
//
// Policy for keys nobody reported on (a task died with its report, a new
// range has no history):
//
//   - If nothing was reported, or everything reported is zero, there is no
//     information to balance on, so load is proportional to key-space width
//     (the whole key space weighs 1). This is the paper's static-sharding
//     behaviour for an idle or unmeasured job and matches the documented
//     Input.Load contract.
//   - Otherwise unreported keys take the mean density of the reported keys.
//     Zero would make orphaned or unmeasured keys look free, so a balancer
//     would dump them on one task; the mean assumes "typical", which spreads
//     them in proportion to their width without inventing a hot spot.
//
// Hostile or buggy reports cannot poison a profile: a range's load is clamped
// to MaxRangeLoad, NaN and infinite loads are dropped, and a profile whose
// totals are still not finite is treated as unmeasured.
//
// A LoadProfile is immutable and safe for concurrent use.
type LoadProfile struct {
	bounds   []uint64  // segment i covers [bounds[i], bounds[i+1]); first 0, last keyspace.Size
	dens     []float64 // load per key in segment i
	cum      []float64 // cum[i] is the load in [0, bounds[i])
	total    float64
	reported float64
	measured bool
}

// MaxRangeLoad is the largest load one reported range counts for; larger
// finite loads are clamped to it. It is far above any real measurement and
// far enough below the float64 limit that summing millions of overlapping
// ranges stays finite.
const MaxRangeLoad = 1e18

// NewLoadProfile builds the profile for a set of reported range loads.
// Malformed ranges (empty, outside the key space) and negative, NaN or
// infinite loads are ignored; loads above MaxRangeLoad are clamped to it. If
// the sums are nevertheless not finite, the profile is the unmeasured,
// width-proportional fallback.
func NewLoadProfile(load []keyspace.RangeLoad) *LoadProfile {
	type event struct {
		pos   uint64
		d     float64
		delta int
	}
	evs := make([]event, 0, 2*len(load))
	for _, rl := range load {
		if !rl.Range.Valid() || !(rl.Load >= 0) || math.IsInf(rl.Load, 0) {
			continue
		}
		d := min(rl.Load, MaxRangeLoad) / float64(rl.Range.Width())
		evs = append(evs, event{rl.Range.Start, d, 1}, event{rl.Range.End, -d, -1})
	}
	if len(evs) == 0 {
		return widthProfile()
	}
	// A total order, so the float sums below do not depend on the order the
	// caller listed the ranges in.
	slices.SortFunc(evs, func(a, b event) int {
		if c := cmp.Compare(a.pos, b.pos); c != 0 {
			return c
		}
		if c := cmp.Compare(a.d, b.d); c != 0 {
			return c
		}
		return cmp.Compare(a.delta, b.delta)
	})

	p := &LoadProfile{bounds: []uint64{0}, measured: true}
	var covered []bool
	emit := func(hi uint64, d float64, cov bool) {
		p.bounds = append(p.bounds, hi)
		p.dens = append(p.dens, max(d, 0))
		covered = append(covered, cov)
	}
	// The running density is a compensated (Neumaier) sum. Densities span
	// many orders of magnitude — a one-key range holding a hot key is ~1e17
	// times denser than a wide cold one — and a plain running sum would keep
	// the rounding residue of adding and removing the hot density, which is
	// larger than every cold density after it.
	var run density
	pos, active := uint64(0), 0
	for i := 0; i < len(evs); {
		at := evs[i].pos
		if at > pos {
			emit(at, run.value(), active > 0)
			pos = at
		}
		for i < len(evs) && evs[i].pos == at {
			run.add(evs[i].d)
			active += evs[i].delta
			i++
		}
		if active == 0 {
			run = density{} // drop accumulated rounding error between clusters of ranges
		}
	}
	if pos < keyspace.Size {
		emit(keyspace.Size, 0, false)
	}

	var coveredLoad, coveredWidth float64
	for i, cov := range covered {
		if cov {
			w := float64(p.bounds[i+1] - p.bounds[i])
			coveredLoad += p.dens[i] * w
			coveredWidth += w
		}
	}
	if !(coveredLoad > 0) || math.IsInf(coveredLoad, 0) {
		return widthProfile()
	}
	fill := coveredLoad / coveredWidth
	for i, cov := range covered {
		if !cov {
			p.dens[i] = fill
		}
	}
	p.cum = make([]float64, len(p.bounds))
	for i, d := range p.dens {
		p.cum[i+1] = p.cum[i] + d*float64(p.bounds[i+1]-p.bounds[i])
	}
	p.total = p.cum[len(p.cum)-1]
	p.reported = coveredLoad
	if math.IsNaN(p.total) || math.IsInf(p.total, 0) {
		return widthProfile()
	}
	return p
}

// density is a Neumaier compensated sum: sum holds the running total and
// comp the low-order parts each addition rounded away, so adding a large
// term and later removing it restores the small terms exactly.
type density struct{ sum, comp float64 }

func (d *density) add(x float64) {
	t := d.sum + x
	if math.Abs(d.sum) >= math.Abs(x) {
		d.comp += (d.sum - t) + x
	} else {
		d.comp += (x - t) + d.sum
	}
	d.sum = t
}

func (d density) value() float64 { return d.sum + d.comp }

// NewSampleProfile projects measurement counts with the same range rules as
// NewLoadProfile. It returns nil unless counts cover virtually all measured
// load. Tiny gaps are possible when an SDK rounds a fractional count to zero
// or a measurement straddles two heartbeats; don't disable job-wide noise
// detection for those gaps. No counts are inferred for those ranges.
func NewSampleProfile(load []keyspace.RangeLoad) *LoadProfile {
	const maxUnknownLoadFraction = 0.01
	var known, unknown float64
	counts := make([]keyspace.RangeLoad, 0, len(load))
	for _, rl := range load {
		if !rl.Range.Valid() || !(rl.Load >= 0) || math.IsInf(rl.Load, 0) {
			continue // NewLoadProfile ignores it too
		}
		if !(rl.Samples > 0) || math.IsInf(rl.Samples, 0) {
			unknown += min(rl.Load, MaxRangeLoad)
			counts = append(counts, keyspace.RangeLoad{Range: rl.Range})
			continue
		}
		known += min(rl.Load, MaxRangeLoad)
		counts = append(counts, keyspace.RangeLoad{Range: rl.Range, Load: rl.Samples})
	}
	if known <= 0 || unknown > maxUnknownLoadFraction*known {
		return nil
	}
	p := NewLoadProfile(counts)
	if !p.Measured() {
		return nil
	}
	return p
}

func widthProfile() *LoadProfile {
	return &LoadProfile{
		bounds: []uint64{0, keyspace.Size},
		dens:   []float64{1 / float64(keyspace.Size)},
		cum:    []float64{0, 1},
		total:  1,
	}
}

// Measured reports whether the profile carries real measurements; false
// means it is the width-proportional fallback.
func (p *LoadProfile) Measured() bool { return p.measured }

// Total is the load the profile puts on the whole key space: the reported
// load plus whatever the unreported keys were assigned. It is 1 for the
// width-proportional fallback.
func (p *LoadProfile) Total() float64 { return p.total }

// Reported is the load actually reported (before filling unreported keys);
// 0 for the width-proportional fallback.
func (p *LoadProfile) Reported() float64 { return p.reported }

func (p *LoadProfile) segment(k uint64) int {
	return sort.Search(len(p.bounds), func(i int) bool { return p.bounds[i] > k }) - 1
}

// Load is the load the profile puts on r. Load is additive: the loads of
// adjacent ranges sum (up to float rounding) to the load of their union.
func (p *LoadProfile) Load(r keyspace.Range) float64 {
	if r.End <= r.Start {
		return 0
	}
	i, j := p.segment(r.Start), p.segment(r.End-1)
	if i == j {
		return p.dens[i] * float64(r.Width())
	}
	first := p.dens[i] * float64(p.bounds[i+1]-r.Start)
	last := p.dens[j] * float64(r.End-p.bounds[j])
	return first + max(p.cum[j]-p.cum[i+1], 0) + last
}

// Project returns the load on each range in ranges. Ranges that are sorted
// and non-overlapping, like a range list's, are projected in one linear
// sweep; any other order still works, one binary search per range.
func (p *LoadProfile) Project(ranges []keyspace.Range) []float64 {
	out := make([]float64, len(ranges))
	i, prevEnd := 0, uint64(0)
	for k, r := range ranges {
		if r.Start < prevEnd || r.End <= r.Start {
			for k, r := range ranges {
				out[k] = p.Load(r)
			}
			return out
		}
		prevEnd = r.End
		for p.bounds[i+1] <= r.Start {
			i++
		}
		j := i
		for p.bounds[j+1] < r.End {
			j++
		}
		if i == j {
			out[k] = p.dens[i] * float64(r.Width())
			continue
		}
		first := p.dens[i] * float64(p.bounds[i+1]-r.Start)
		last := p.dens[j] * float64(r.End-p.bounds[j])
		out[k] = first + max(p.cum[j]-p.cum[i+1], 0) + last
	}
	return out
}

// RangeBounds returns the key range of every range, in order.
func RangeBounds(ranges []keyspace.RangeAssignment) []keyspace.Range {
	out := make([]keyspace.Range, len(ranges))
	for i, s := range ranges {
		end := keyspace.Size
		if i+1 < len(ranges) {
			end = ranges[i+1].Start
		}
		out[i] = keyspace.Range{Start: s.Start, End: end}
	}
	return out
}

// ProjectLoad is NewLoadProfile(load).Project(RangeBounds(ranges)): the load
// on each range, whether or not the reported ranges line up with it.
func ProjectLoad(ranges []keyspace.RangeAssignment, load []keyspace.RangeLoad) []float64 {
	return NewLoadProfile(load).Project(RangeBounds(ranges))
}

// TaskLoads is each task's load given the load on every range: a range's
// load is split equally among its replicas, which is what Routers'
// uniform-random replica choice produces on average. Tasks that serve
// nothing are absent from the map.
func TaskLoads(ranges []keyspace.RangeAssignment, rangeLoad []float64) map[keyspace.TaskID]float64 {
	out := make(map[keyspace.TaskID]float64)
	for i, s := range ranges {
		if len(s.Replicas) == 0 {
			continue
		}
		share := rangeLoad[i] / float64(len(s.Replicas))
		for _, r := range s.Replicas {
			out[r.Task] += share
		}
	}
	return out
}

// Utilization is each of tasks' load divided by its capacity, in tasks'
// order. Tasks missing from load have 0.
func Utilization(tasks []keyspace.Task, load map[keyspace.TaskID]float64) []float64 {
	out := make([]float64, len(tasks))
	for i, t := range tasks {
		out[i] = load[t.ID] / t.EffectiveCapacity()
	}
	return out
}

// Imbalance is max/mean of load/capacity over tasks: 1 is perfect. Idle
// tasks count toward the mean, so a task that serves no range (a fresh joiner
// before a load-driven round has placed anything on it) raises it. It is 1
// when there is no load at all or the loads are not finite.
func Imbalance(tasks []keyspace.Task, load map[keyspace.TaskID]float64) float64 {
	return ImbalanceOf(Utilization(tasks, load))
}

// ImbalanceOf is max/mean of the given per-task utilizations.
func ImbalanceOf(util []float64) float64 {
	var sum, mx float64
	for _, u := range util {
		sum += u
		mx = max(mx, u)
	}
	if !(sum > 0) || math.IsInf(sum, 0) {
		return 1
	}
	return max(mx/(sum/float64(len(util))), 1)
}

// AssignmentImbalance is the imbalance of assignment a over tasks under the
// load model p.
func AssignmentImbalance(tasks []keyspace.Task, a *keyspace.Assignment, p *LoadProfile) float64 {
	return Imbalance(tasks, TaskLoads(a.Ranges, p.Project(RangeBounds(a.Ranges))))
}

// MeasuredImbalance is the imbalance of what tasks actually served: each
// task's own reported load (keyspace.RangeLoad.Task), over its capacity,
// max/mean over tasks. Where AssignmentImbalance projects an assignment
// under the model that a range's load splits equally among its replicas,
// this does no projection, so it shows when that model is wrong — routers
// that do not spread a replicated range (an older router, a rendezvous hot
// picker, a custom picker). ok is false, and the result 0, when some load
// is not attributed to a task (the router load source), or no task in
// tasks reported any. Load from tasks not in tasks is ignored.
func MeasuredImbalance(tasks []keyspace.Task, load []keyspace.RangeLoad) (imbalance float64, ok bool) {
	if len(tasks) == 0 {
		return 0, false
	}
	in := make(map[keyspace.TaskID]bool, len(tasks))
	for _, t := range tasks {
		in[t.ID] = true
	}
	per := make(map[keyspace.TaskID]float64, len(tasks))
	var total float64
	for _, rl := range load {
		if !(rl.Load > 0) || math.IsInf(rl.Load, 0) {
			continue
		}
		if rl.Task == "" {
			return 0, false
		}
		if in[rl.Task] {
			l := min(rl.Load, MaxRangeLoad)
			per[rl.Task] += l
			total += l
		}
	}
	if !(total > 0) || math.IsInf(total, 0) {
		return 0, false
	}
	return Imbalance(tasks, per), true
}
