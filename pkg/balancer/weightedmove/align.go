package weightedmove

import (
	"cmp"
	"math"
	"slices"
	"sort"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// maxAlignWork bounds alignLoad's work, in (load range, current range) pieces.
// Honest reports need about one piece per current range and earlier generation
// in the window; past the bound the remaining loads are left as they are.
const maxAlignWork = 1 << 20

// alignLoad rewrites load measured on ranges wider than the current ones,
// typically from before a split, onto the current ranges.
//
// A load window holds reports made against several generations. balancer.LoadProfile
// assumes load is uniform inside a reported range, which is wrong for a report
// that predates a split when newer reports have since measured the parts: it
// puts load on a part that has none and takes it from the part that has it all.
// A balancer then underestimates what the busy part carries and can give one
// task nearly every key.
//
// Each load that spans a current range boundary is divided among the current
// ranges it covers in proportion to what was measured inside them, by narrower
// loads. Load and sample totals are unchanged. Its share of keys that nothing
// narrower measured stays where a uniform spread puts it, as does all of it
// when the narrower loads measured nothing. Loads within one current range are
// returned as they are, so without a split in the window the result is load
// itself.
//
// ranges is the current assignment's, sorted and covering the key space.
func alignLoad(ranges []keyspace.RangeAssignment, load []keyspace.RangeLoad) []keyspace.RangeLoad {
	if len(ranges) < 2 {
		return load
	}
	// index is the current range holding key k. Reports list their ranges in
	// key order, so the range after the last one found is usually the answer.
	last := 0
	index := func(k uint64) int {
		for i := last; i < min(last+2, len(ranges)); i++ {
			if ranges[i].Start <= k && (i+1 == len(ranges) || k < ranges[i+1].Start) {
				last = i
				return i
			}
		}
		last = sort.Search(len(ranges), func(i int) bool { return ranges[i].Start > k }) - 1
		return last
	}
	end := func(i int) uint64 {
		if i+1 < len(ranges) {
			return ranges[i+1].Start
		}
		return keyspace.Size
	}
	usable := func(rl keyspace.RangeLoad) bool { // what balancer.NewLoadProfile counts
		return rl.Range.Valid() && rl.Load >= 0 && !math.IsInf(rl.Load, 0)
	}
	wider := func(rl keyspace.RangeLoad) bool {
		return usable(rl) && rl.Range.End > end(index(rl.Range.Start))
	}
	first := slices.IndexFunc(load, wider)
	if first < 0 {
		return load
	}

	var coarse []keyspace.RangeLoad
	out := make([]keyspace.RangeLoad, 0, len(load)+len(ranges))
	// inside[i] is the load measured within current range i, and seen[i]
	// whether anything was (an idle range reports zero).
	inside := make([]float64, len(ranges))
	seen := make([]bool, len(ranges))
	measure := func(i int, l float64) {
		inside[i] += min(l, balancer.MaxRangeLoad)
		seen[i] = true
	}
	for _, rl := range load {
		switch {
		case !usable(rl):
			out = append(out, rl)
		case wider(rl):
			coarse = append(coarse, rl)
		default:
			out = append(out, rl)
			measure(index(rl.Range.Start), rl.Load)
		}
	}

	// Narrowest first, so that a load from two splits ago is shaped by what
	// the ones in between say. Loads of one width do not shape each other.
	slices.SortFunc(coarse, func(a, b keyspace.RangeLoad) int {
		return cmp.Or(
			cmp.Compare(a.Range.Width(), b.Range.Width()),
			cmp.Compare(a.Range.Start, b.Range.Start),
			cmp.Compare(a.Load, b.Load),
			cmp.Compare(a.Samples, b.Samples))
	})
	work := 0
	type piece struct {
		i      int
		lo, hi uint64
		share  float64 // of the load being divided
	}
	var pieces []piece
	for g := 0; g < len(coarse); {
		width := coarse[g].Range.Width()
		added := len(out)
		for g < len(coarse) && coarse[g].Range.Width() == width {
			// Every report of one range is divided the same way.
			r := coarse[g].Range
			var sum keyspace.RangeLoad
			for ; g < len(coarse) && coarse[g].Range == r; g++ {
				sum.Load += min(coarse[g].Load, balancer.MaxRangeLoad)
				sum.Samples += coarse[g].Samples
			}
			i, j := index(r.Start), index(r.End-1)
			if work += j - i + 1; work > maxAlignWork {
				out = append(out, keyspace.RangeLoad{Range: r, Load: sum.Load, Samples: sum.Samples})
				continue
			}
			pieces = pieces[:0]
			var measured, measuredShare float64
			for ; i <= j; i++ {
				lo, hi := max(r.Start, ranges[i].Start), min(r.End, end(i))
				p := piece{i: i, lo: lo, hi: hi, share: float64(hi-lo) / float64(width)}
				pieces = append(pieces, p)
				if seen[i] {
					measured += inside[i] * float64(hi-lo) / float64(end(i)-ranges[i].Start)
					measuredShare += p.share
				}
			}
			for _, p := range pieces {
				if seen[p.i] && measured > 0 {
					in := inside[p.i] * float64(p.hi-p.lo) / float64(end(p.i)-ranges[p.i].Start)
					p.share = measuredShare * in / measured
				}
				out = append(out, keyspace.RangeLoad{
					Range: keyspace.Range{Start: p.lo, End: p.hi},
					Load:  sum.Load * p.share, Samples: sum.Samples * p.share,
				})
			}
		}
		for _, rl := range out[added:] {
			if i := index(rl.Range.Start); rl.Range.End <= end(i) {
				measure(i, rl.Load)
			}
		}
	}
	return out
}
