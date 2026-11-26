package sim

import (
	"fmt"
	"math"
	"math/rand"
	"sort"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Workload is the ground truth of how much load each part of the key space
// carries in a given round. Load must be additive over adjacent ranges.
type Workload interface {
	Name() string
	// Load is the load that falls on r during round.
	Load(round int, r keyspace.Range) float64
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
	type pt struct {
		pos uint64
		w   float64
	}
	pts := make([]pt, n)
	var sum float64
	for k := 1; k <= n; k++ {
		w := math.Pow(float64(k), -s)
		sum += w
		pts[k-1] = pt{uint64(keyspace.HashString(fmt.Sprintf("zipf-key-%d", k))), w}
	}
	sort.Slice(pts, func(i, j int) bool { return pts[i].pos < pts[j].pos })
	z.pos = make([]uint64, n)
	z.cum = make([]float64, n+1)
	for i, p := range pts {
		z.pos[i] = p.pos
		z.cum[i+1] = z.cum[i] + p.w/sum*(1-background)*total
	}
	return z
}

type zipf struct {
	s, total, background float64
	pos                  []uint64
	cum                  []float64
}

func (z *zipf) Name() string { return fmt.Sprintf("zipf(s=%.2f)", z.s) }
func (z *zipf) Load(_ int, r keyspace.Range) float64 {
	i := sort.Search(len(z.pos), func(i int) bool { return z.pos[i] >= r.Start })
	j := sort.Search(len(z.pos), func(i int) bool { return z.pos[i] >= r.End })
	return z.cum[j] - z.cum[i] + z.background*z.total*r.Fraction()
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
}

func (h *hotspot) Name() string { return fmt.Sprintf("hotspot(period=%d)", h.period) }

// Hot returns the hot range during round.
func (h *hotspot) Hot(round int) keyspace.Range {
	epoch := round / h.period
	rng := rand.New(rand.NewSource(h.seed*7919 + int64(epoch)))
	w := uint64(h.width * float64(keyspace.Size))
	start := uint64(rng.Int63n(int64(keyspace.Size - w)))
	return keyspace.Range{Start: start, End: start + w}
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

func (m mix) Load(round int, r keyspace.Range) float64 {
	var l float64
	for _, w := range m {
		l += w.Load(round, r)
	}
	return l
}
