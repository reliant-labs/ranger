// Package loadcount is the per-range load accounting shared by the Rangelet
// (the load a task served) and the Router (the load a router sent): sharded,
// lock-free counters for the hot path, and the folding of drained counters
// into a wire LoadReport.
package loadcount

import (
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"sort"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Cell is one shard of a range's load counter: a float64 accumulated with
// compare-and-swap, plus the number of additions, padded to its own cache
// line so that cores recording load for the same hot range do not fight over
// one line.
type Cell struct {
	bits  atomic.Uint64
	count atomic.Uint64
	_     [48]byte
}

// Add accumulates x and counts one sample.
func (c *Cell) Add(x float64) {
	for {
		o := c.bits.Load()
		if c.bits.CompareAndSwap(o, math.Float64bits(math.Float64frombits(o)+x)) {
			break
		}
	}
	c.count.Add(1)
}

// Take returns the accumulated value and the number of additions behind it,
// and resets both. An Add racing with Take lands either in the returned
// values or in the next window, never nowhere; its cost and its count may
// straddle the boundary, which is off by one sample in one window.
func (c *Cell) Take() (load float64, samples uint64) {
	return math.Float64frombits(c.bits.Swap(0)), c.count.Swap(0)
}

// MaxCells bounds the cells one Counters allocates; past it the counters stop
// sharding.
const MaxCells = 1 << 16

// Counters is a fixed set of slots, each a load counter sharded over cells.
type Counters struct {
	shards int // cells per slot; a power of two
	cells  []Cell
}

// NewCounters allocates counters for slots slots, sharded by the number of
// cores (at most 8) unless that would exceed MaxCells cells.
func NewCounters(slots int) *Counters {
	shards := 1
	for shards < min(runtime.GOMAXPROCS(0), 8) {
		shards <<= 1
	}
	if slots*shards > MaxCells {
		shards = 1
	}
	return &Counters{shards: shards, cells: make([]Cell, slots*shards)}
}

// Add records cost against slot, on a random shard. slot must be in range.
func (c *Counters) Add(slot int, cost float64) {
	c.cells[slot*c.shards+int(rand.Uint32()&uint32(c.shards-1))].Add(cost)
}

// Take drains slot, returning its load and the number of additions behind it.
func (c *Counters) Take(slot int) (load float64, samples uint64) {
	for k := range c.shards {
		l, n := c.cells[slot*c.shards+k].Take()
		load, samples = load+l, samples+n
	}
	return load, samples
}

// Disjoint turns possibly overlapping range loads (from assignments of
// different generations) into sorted, non-overlapping ones with the same
// totals. Where ranges overlap, each one's load and sample count are spread
// over the pieces it is cut into in proportion to their width — the same
// assumption of uniform load within a range the server makes.
func Disjoint(es []keyspace.RangeLoad) []keyspace.RangeLoad {
	if len(es) == 0 {
		return nil
	}
	bounds := make([]uint64, 0, 2*len(es))
	for _, e := range es {
		bounds = append(bounds, e.Range.Start, e.Range.End)
	}
	slices.Sort(bounds)
	bounds = slices.Compact(bounds)
	loads := make([]float64, len(bounds)-1)
	samples := make([]float64, len(bounds)-1)
	covered := make([]bool, len(bounds)-1)
	for _, e := range es {
		width := float64(e.Range.Width())
		i := sort.Search(len(bounds), func(i int) bool { return bounds[i] >= e.Range.Start })
		for ; bounds[i] < e.Range.End; i++ {
			frac := float64(bounds[i+1]-bounds[i]) / width
			loads[i] += e.Load * frac
			samples[i] += e.Samples * frac
			covered[i] = true
		}
	}
	out := make([]keyspace.RangeLoad, 0, len(loads))
	for i, l := range loads {
		if covered[i] {
			out = append(out, keyspace.RangeLoad{Range: keyspace.Range{Start: bounds[i], End: bounds[i+1]}, Load: l, Samples: samples[i]})
		}
	}
	return out
}

// Merge combines two sets of range loads into one disjoint set.
func Merge(a, b []keyspace.RangeLoad) []keyspace.RangeLoad {
	return Disjoint(append(slices.Clone(a), b...))
}

// Report builds the wire report for the window [start, end].
func Report(gen uint64, loads []keyspace.RangeLoad, start, end time.Time) *sharedv1.LoadReport {
	r := &sharedv1.LoadReport{
		Generation:  gen,
		WindowStart: timestamppb.New(start),
		WindowEnd:   timestamppb.New(end),
		Ranges:      make([]*sharedv1.Range, len(loads)),
	}
	for i, l := range loads {
		r.Ranges[i] = &sharedv1.Range{Start: l.Range.Start, End: l.Range.End, Load: l.Load, Samples: uint64(math.Round(l.Samples))}
	}
	return r
}
