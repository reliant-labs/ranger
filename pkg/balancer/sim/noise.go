package sim

import (
	"math"
	"math/rand"
)

// sampler draws the noisy measurements of a Noise model. It is
// deterministic for a given seed and call order.
type sampler struct {
	rate float64
	rng  *rand.Rand
}

func newSampler(n Noise) *sampler {
	return &sampler{rate: n.RequestsPerRound, rng: rand.New(rand.NewSource(n.Seed))}
}

// measure turns a true load into a sampled one: the number of requests a
// replica would count if total load were RequestsPerRound requests, scaled
// back into the workload's units so noise-free and noisy runs are
// comparable.
// It also returns the request count itself: the load report's sample count.
func (s *sampler) measure(load, total float64) (measured, count float64) {
	if !(total > 0) || !(load > 0) {
		return 0, 0
	}
	n := float64(s.poisson(load / total * s.rate))
	return n * total / s.rate, n
}

// poisson draws from Poisson(lambda): Knuth's method for small means, the
// normal approximation (continuity-corrected, clamped at 0) above 30, where
// it is accurate to well under the noise it models.
func (s *sampler) poisson(lambda float64) int64 {
	if lambda <= 0 {
		return 0
	}
	if lambda > 30 {
		v := math.Round(lambda + math.Sqrt(lambda)*s.rng.NormFloat64())
		return int64(max(v, 0))
	}
	l, k, p := math.Exp(-lambda), int64(0), 1.0
	for {
		p *= s.rng.Float64()
		if p <= l {
			return k
		}
		k++
	}
}

// NoiseFloor is the imbalance pure measurement noise shows on a perfectly
// balanced job of n equal tasks, each counting lambda requests per window:
// the expected maximum of n Poisson(lambda) counts over their mean, about
// 1 + sqrt(2 ln n / lambda). A min_imbalance below it makes weighted-move
// chase noise forever (see docs/simulation.md).
func NoiseFloor(n int, lambda float64) float64 {
	if n < 2 || !(lambda > 0) {
		return 1
	}
	return 1 + math.Sqrt(2*math.Log(float64(n))/lambda)
}
