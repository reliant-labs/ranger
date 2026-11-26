package weightedmove

import (
	"math"
	"testing"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func TestNoiseExcessUsesExpectedSamplesAtCapacity(t *testing.T) {
	r := keyspace.Range{Start: 0, End: keyspace.Size}
	counts := balancer.NewSampleProfile([]keyspace.RangeLoad{{Range: r, Load: 1000, Samples: 500}})
	s := state{
		tasks:   []keyspace.Task{{ID: "a"}, {ID: "b"}},
		capv:    []float64{1, 4},
		samples: counts,
		ranges:  []workRange{{samp: 490}, {samp: 10}},
	}
	// At equilibrium the smaller task expects 100 samples (1/5 of 500),
	// not the 490 this assignment gave it. A skew must not set its own bar.
	want := math.Sqrt(2 * math.Log(2) / 100)
	if got := s.noiseExcess(); math.Abs(got-want) > 1e-12 {
		t.Errorf("noise excess %g, want %g", got, want)
	}
}

func TestSignalRejectsMoveBasedOnFewSamples(t *testing.T) {
	r := keyspace.Range{Start: 0, End: keyspace.Size}
	s := state{capv: []float64{2, 1}, samples: balancer.NewSampleProfile([]keyspace.RangeLoad{{Range: r, Load: 10, Samples: 10}})}
	move := []delta{{t: 0, d: -10}, {t: 1, d: 10}}
	sl := workRange{samp: 1}
	if s.signal(&sl, move, 4, 1.5) {
		t.Error("a move based on one observation cleared the noise margin")
	}
	sl.samp = 100
	if !s.signal(&sl, move, 4, 1.5) {
		t.Error("the same benefit with 100 observations did not clear the margin")
	}
	s.samples = nil
	if !s.signal(&workRange{}, move, 4, 1.5) {
		t.Error("missing counts must not activate the noise gate")
	}
}
