package weightedmove

import (
	"fmt"
	"testing"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// keyLoad is what tasks would report for share of a load window while a was in
// force: keys of equal load, measured against a's ranges.
func keyLoad(a *keyspace.Assignment, keys []keyspace.Key, share float64) []keyspace.RangeLoad {
	if share == 0 {
		return nil
	}
	return loadOf(a, func(_ int, r keyspace.Range) float64 {
		n := 0
		for _, k := range keys {
			if uint64(k) >= r.Start && uint64(k) < r.End {
				n++
			}
		}
		return float64(n) * 1200 * share
	})
}

// A task that joins while the load window still holds reports made before the
// last split must get about its share: read as uniform over the old, wide
// ranges, those reports hid most of each key's load and gave the joiner nearly
// every key.
func TestJoinWithPreSplitLoadInTheWindow(t *testing.T) {
	two := []keyspace.Task{{ID: "a"}, {ID: "b"}}
	three := append([]keyspace.Task{{ID: "c"}}, two...)
	for _, seed := range []string{"lab", "east", "west"} {
		var keys []keyspace.Key
		for i := range 16 {
			keys = append(keys, keyspace.Key(uint64(keyspace.HashString(fmt.Sprint(seed, "/", i)))%uint64(keyspace.Size)))
		}
		b := mustNew(t, nil)
		first := balance(t, b, balancer.Input{Tasks: two, MinReplicas: 1, MaxReplicas: 1}).Assignment
		second := balance(t, b, balancer.Input{Previous: first, Tasks: two, Load: keyLoad(first, keys, 1), MinReplicas: 1, MaxReplicas: 1}).Assignment
		if len(second.Ranges) <= len(first.Ranges) {
			t.Fatalf("%s: the first rebalance split nothing (%d ranges)", seed, len(second.Ranges))
		}
		for _, stale := range []float64{0.25, 0.5, 0.75, 0.9} {
			load := append(keyLoad(first, keys, stale), keyLoad(second, keys, 1-stale)...)
			third := balance(t, b, balancer.Input{Previous: second, Tasks: three, Load: load, MinReplicas: 1, MaxReplicas: 1}).Assignment
			joiner, moved := 0, 0
			for _, k := range keys {
				owner := third.Lookup(k)[0].Task
				if owner == "c" {
					joiner++
				}
				if owner != second.Lookup(k)[0].Task {
					moved++
				}
			}
			if joiner < 4 || joiner > 7 || moved > 7 {
				t.Errorf("%s, %.0f%% of the window pre-split: joiner holds %d of 16 keys (%d moved), want 4-7", seed, stale*100, joiner, moved)
			}
		}
	}
}

func TestAlignLoad(t *testing.T) {
	const quarter = keyspace.Size / 4
	current := []keyspace.RangeAssignment{{Start: 0}, {Start: quarter}, {Start: 2 * quarter}, {Start: 3 * quarter}}
	load := func(from, to uint64, l, samples float64) keyspace.RangeLoad {
		return keyspace.RangeLoad{Range: keyspace.Range{Start: from * quarter, End: to * quarter}, Load: l, Samples: samples}
	}
	tests := []struct {
		name string
		in   []keyspace.RangeLoad
		want [4]float64 // load per current range; samples are a tenth of it
	}{
		{"nothing wider than a current range", []keyspace.RangeLoad{load(0, 1, 40, 4), load(2, 3, 80, 8)}, [4]float64{40, 0, 80, 0}},
		{"only wide: spread uniformly", []keyspace.RangeLoad{load(0, 4, 80, 8)}, [4]float64{20, 20, 20, 20}},
		{
			"wide follows what the parts measured, idle ones included",
			[]keyspace.RangeLoad{load(0, 4, 80, 8), load(0, 1, 30, 3), load(1, 2, 10, 1), load(2, 3, 0, 0), load(3, 4, 0, 0)},
			[4]float64{90, 30, 0, 0},
		},
		{
			"keys nothing narrower measured keep their uniform share",
			[]keyspace.RangeLoad{load(0, 4, 80, 8), load(0, 1, 30, 3), load(1, 2, 10, 1)},
			[4]float64{60, 20, 20, 20},
		},
		{
			"two splits ago follows one split ago",
			[]keyspace.RangeLoad{load(0, 4, 40, 4), load(0, 2, 20, 2), load(2, 4, 0, 0), load(0, 1, 30, 3), load(1, 2, 0, 0)},
			[4]float64{90, 0, 0, 0},
		},
		{
			"parts that measured nothing say nothing",
			[]keyspace.RangeLoad{load(0, 4, 80, 8), load(0, 1, 0, 0), load(1, 2, 0, 0)},
			[4]float64{20, 20, 20, 20},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got, samples [4]float64
			for _, rl := range alignLoad(current, tc.in) {
				i, j := rl.Range.Start/quarter, (rl.Range.End-1)/quarter
				if i != j {
					t.Fatalf("%+v still spans current ranges", rl)
				}
				got[i] += rl.Load
				samples[i] += rl.Samples
			}
			for i := range got {
				if !near(got[i], tc.want[i]) || !near(samples[i], tc.want[i]/10) {
					t.Fatalf("load %v samples %v, want load %v and samples a tenth of it", got, samples, tc.want)
				}
			}
		})
	}
}

// A window still holding the previous generation's reports, on ranges since
// split in four: the round after a rebalance that split every range.
func BenchmarkBalancePreSplitLoad1000Tasks(b *testing.B) {
	tasks := tasksN(1000)
	bal := mustNew(b, balancer.Params{"bootstrap_ranges_per_task": 100.0})
	prev := balance(b, bal, balancer.Input{Tasks: tasks, MinReplicas: 1, MaxReplicas: 1}).Assignment
	load := loadOf(prev, func(int, keyspace.Range) float64 { return 1 })
	for i := 0; i+4 <= len(prev.Ranges); i += 4 {
		r := keyspace.Range{Start: prev.Range(i).Start, End: prev.Range(i + 3).End}
		load = append(load, keyspace.RangeLoad{Range: r, Load: 4})
	}
	in := balancer.Input{Previous: prev, Tasks: tasks, MinReplicas: 1, MaxReplicas: 1, Load: load}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := bal.Balance(in); err != nil {
			b.Fatal(err)
		}
	}
}
