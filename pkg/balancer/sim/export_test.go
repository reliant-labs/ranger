package sim

// SampleCounts draws n Poisson(lambda) counts from a sampler seeded with
// seed, for the external tests of the noise model.
func SampleCounts(lambda float64, n int, seed int64) []float64 {
	s := newSampler(Noise{RequestsPerRound: 1, Seed: seed})
	out := make([]float64, n)
	for i := range out {
		out[i] = float64(s.poisson(lambda))
	}
	return out
}
