package sim

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Workload is the ground truth of how much load each part of the key space
// carries in a given round. Load must be additive over adjacent ranges.
type Workload interface {
	Name() string
	// Load is the load that falls on r during round.
	Load(round int, r keyspace.Range) float64
}

// Shifter is implemented by workloads that change between rounds: Shifts
// lists the rounds in (0, rounds) at whose start the load moves. The
// simulator reports re-convergence after each.
type Shifter interface {
	Shifts(rounds int) []int
}

// Granular is implemented by workloads whose load sits on indivisible keys:
// HottestKey is the load of the hottest single key in round. No balancer can
// split a key, so it bounds how balanced any assignment can be (see
// LowerBound). Workloads that do not implement it are continuous.
type Granular interface {
	HottestKey(round int) float64
}

// Uniform spreads total load evenly over the key space.
func Uniform(total float64) Workload { return uniform{total} }

type uniform struct{ total float64 }

func (u uniform) Name() string { return "uniform" }
func (u uniform) Load(_ int, r keyspace.Range) float64 {
	return u.total * r.Fraction()
}

// Zipf is a power-law workload: keys ranked 1..n by popularity, key of rank
// k receiving weight 1/k^s, at fixed positions spread over the key space
// (the hash of the rank, as real keys would be). It is static across rounds.
// A fraction background of the total load is spread uniformly instead, for
// the long tail of keys not modelled individually.
func Zipf(n int, s, background, total float64) Workload {
	z := &zipf{s: s, total: total, background: background}
	layout := zipfKeys(n)
	var sum float64
	for k := 1; k <= n; k++ {
		sum += math.Pow(float64(k), -s)
	}
	z.pos = layout.pos
	z.cum = make([]float64, n+1)
	for i, rank := range layout.rank {
		z.cum[i+1] = z.cum[i] + math.Pow(float64(rank), -s)/sum*(1-background)*total
	}
	if n > 0 {
		z.top = (1 - background) * total / sum // rank 1 has weight 1
	}
	return z
}

// zipfLayout is where the keys of ranks 1..n sit: pos sorted, rank[i] the
// rank of the key at pos[i]. It depends only on n, so it is shared.
type zipfLayout struct {
	pos  []uint64
	rank []int
}

var (
	zipfLayoutsMu sync.Mutex
	zipfLayouts   = map[int]*zipfLayout{}
)

// zipfKeys returns the (immutable, shared) layout of n Zipf keys: each rank's
// key at the hash of its name, as real keys would be.
func zipfKeys(n int) *zipfLayout {
	zipfLayoutsMu.Lock()
	defer zipfLayoutsMu.Unlock()
	if l, ok := zipfLayouts[n]; ok {
		return l
	}
	l := &zipfLayout{pos: make([]uint64, n), rank: make([]int, n)}
	for k := 1; k <= n; k++ {
		l.pos[k-1], l.rank[k-1] = uint64(keyspace.HashString(fmt.Sprintf("zipf-key-%d", k))), k
	}
	sort.Sort(byPos{l})
	zipfLayouts[n] = l
	return l
}

type byPos struct{ *zipfLayout }

func (b byPos) Len() int           { return len(b.pos) }
func (b byPos) Less(i, j int) bool { return b.pos[i] < b.pos[j] }
func (b byPos) Swap(i, j int) {
	b.pos[i], b.pos[j] = b.pos[j], b.pos[i]
	b.rank[i], b.rank[j] = b.rank[j], b.rank[i]
}

type zipf struct {
	s, total, background float64
	top                  float64
	pos                  []uint64
	cum                  []float64
}

// HottestKey implements Granular.
func (z *zipf) HottestKey(int) float64 { return z.top }

func (z *zipf) Name() string { return fmt.Sprintf("zipf(s=%.2f)", z.s) }
func (z *zipf) Load(_ int, r keyspace.Range) float64 {
	i := sort.Search(len(z.pos), func(i int) bool { return z.pos[i] >= r.Start })
	j := sort.Search(len(z.pos), func(i int) bool { return z.pos[i] >= r.End })
	return z.cum[j] - z.cum[i] + z.background*z.total*r.Fraction()
}

// HotKey puts fraction of total load on one key (at the hash of "hot-key")
// and spreads the rest uniformly: the worst case for an exclusive (one
// replica) assignment, since that key's task carries it all.
func HotKey(fraction, total float64) Workload {
	return &hotKey{pos: uint64(keyspace.HashString("hot-key")), fraction: fraction, total: total}
}

// CoolingHotKey is HotKey until round coolAt, after which the key is no
// hotter than any other and the load is uniform (the total is unchanged):
// a hot spot that goes away, whose extra replicas a balancer should shed.
func CoolingHotKey(fraction, total float64, coolAt int) Workload {
	return &hotKey{pos: uint64(keyspace.HashString("hot-key")), fraction: fraction, total: total, coolAt: coolAt}
}

type hotKey struct {
	pos             uint64
	fraction, total float64
	coolAt          int // 0: never
}

func (h *hotKey) Name() string {
	if h.coolAt > 0 {
		return fmt.Sprintf("hotkey(%.0f%%, cools at %d)", h.fraction*100, h.coolAt)
	}
	return fmt.Sprintf("hotkey(%.0f%%)", h.fraction*100)
}

// share is the hot key's fraction of load in round.
func (h *hotKey) share(round int) float64 {
	if h.coolAt > 0 && round >= h.coolAt {
		return 0
	}
	return h.fraction
}

func (h *hotKey) Load(round int, r keyspace.Range) float64 {
	f := h.share(round)
	l := (1 - f) * h.total * r.Fraction()
	if r.Start <= h.pos && h.pos < r.End {
		l += f * h.total
	}
	return l
}

// HottestKey implements Granular. A cooled key carries no more than any
// other: the workload is then continuous.
func (h *hotKey) HottestKey(round int) float64 { return h.share(round) * h.total }

// Shifts implements Shifter: the round the key cools, if it does.
func (h *hotKey) Shifts(rounds int) []int {
	if h.coolAt > 0 && h.coolAt < rounds {
		return []int{h.coolAt}
	}
	return nil
}

// HotRange puts hotShare of the load on one fixed contiguous range of
// hotWidth (a fraction of the key space, placed by seed) and the rest
// uniformly: a scan-heavy prefix, a popular tenant. The load is continuous
// inside the range, so splitting can always spread it.
func HotRange(seed int64, hotWidth, hotShare, total float64) Workload {
	return &hotspot{seed: seed, width: hotWidth, share: hotShare, total: total}
}

// ShiftingHotspot puts hotShare of the load on one contiguous range of
// hotWidth (a fraction of the key space) and the rest uniformly. Every
// period rounds the hot range jumps to a new, seed-determined place.
func ShiftingHotspot(seed int64, period int, hotWidth, hotShare, total float64) Workload {
	return &hotspot{seed: seed, period: period, width: hotWidth, share: hotShare, total: total}
}

type hotspot struct {
	seed         int64
	period       int
	width, share float64
	total        float64

	// cache memoizes Hot for the last epoch asked: seeding a math/rand
	// source costs microseconds, and Load is called for every range.
	mu     sync.Mutex
	cached bool
	epoch  int
	hot    keyspace.Range
}

func (h *hotspot) Name() string {
	if h.period <= 0 {
		return fmt.Sprintf("hotrange(%.2g of keys, %.0f%% of load)", h.width, h.share*100)
	}
	return fmt.Sprintf("hotspot(period=%d)", h.period)
}

// Shifts implements Shifter: every period rounds.
func (h *hotspot) Shifts(rounds int) []int {
	var out []int
	for r := h.period; h.period > 0 && r < rounds; r += h.period {
		out = append(out, r)
	}
	return out
}

// Hot returns the hot range during round.
func (h *hotspot) Hot(round int) keyspace.Range {
	epoch := 0
	if h.period > 0 {
		epoch = round / h.period
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cached && h.epoch == epoch {
		return h.hot
	}
	rng := rand.New(rand.NewSource(h.seed*7919 + int64(epoch)))
	w := uint64(h.width * float64(keyspace.Size))
	start := uint64(rng.Int63n(int64(keyspace.Size - w)))
	h.cached, h.epoch, h.hot = true, epoch, keyspace.Range{Start: start, End: start + w}
	return h.hot
}

func (h *hotspot) Load(round int, r keyspace.Range) float64 {
	hot := h.Hot(round)
	l := (1 - h.share) * h.total * r.Fraction()
	l += h.share * h.total * float64(hot.Overlap(r)) / float64(hot.Width())
	return l
}

// Mix is the sum of several workloads.
func Mix(ws ...Workload) Workload { return mix(ws) }

type mix []Workload

func (m mix) Name() string {
	s := "mix("
	for i, w := range m {
		if i > 0 {
			s += "+"
		}
		s += w.Name()
	}
	return s + ")"
}

// Shifts implements Shifter: the union of the components' shifts.
func (m mix) Shifts(rounds int) []int {
	seen := map[int]bool{}
	var out []int
	for _, w := range m {
		if sh, ok := w.(Shifter); ok {
			for _, r := range sh.Shifts(rounds) {
				if !seen[r] {
					seen[r] = true
					out = append(out, r)
				}
			}
		}
	}
	sort.Ints(out)
	return out
}

// HottestKey implements Granular: the hottest key of any component. Keys of
// different components are assumed not to coincide.
func (m mix) HottestKey(round int) float64 {
	var top float64
	for _, w := range m {
		if g, ok := w.(Granular); ok {
			top = max(top, g.HottestKey(round))
		}
	}
	return top
}

func (m mix) Load(round int, r keyspace.Range) float64 {
	var l float64
	for _, w := range m {
		l += w.Load(round, r)
	}
	return l
}
