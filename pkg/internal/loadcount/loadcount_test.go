package loadcount

import (
	"math"
	"testing"
	"time"
	"unsafe"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func TestCellIsOneCacheLine(t *testing.T) {
	if n := unsafe.Sizeof(Cell{}); n != 64 {
		t.Fatalf("cell is %d bytes, want one 64-byte cache line", n)
	}
}

func TestCellCountsAdditions(t *testing.T) {
	var c Cell
	c.Add(1.5)
	c.Add(2)
	if l, n := c.Take(); l != 3.5 || n != 2 {
		t.Fatalf("take = (%v, %d), want (3.5, 2)", l, n)
	}
	if l, n := c.Take(); l != 0 || n != 0 {
		t.Fatalf("take after reset = (%v, %d), want zero", l, n)
	}
}

func TestDisjointSplitsSamplesLikeLoad(t *testing.T) {
	// [0,100) carries 10 load / 4 samples; [50,150) carries 6 / 2. The
	// pieces are [0,50), [50,100), [100,150), each half of its source.
	got := Disjoint([]keyspace.RangeLoad{
		{Range: keyspace.Range{Start: 0, End: 100}, Load: 10, Samples: 4},
		{Range: keyspace.Range{Start: 50, End: 150}, Load: 6, Samples: 2},
	})
	want := []keyspace.RangeLoad{
		{Range: keyspace.Range{Start: 0, End: 50}, Load: 5, Samples: 2},
		{Range: keyspace.Range{Start: 50, End: 100}, Load: 8, Samples: 3},
		{Range: keyspace.Range{Start: 100, End: 150}, Load: 3, Samples: 1},
	}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	var load, samples float64
	for i := range got {
		if got[i].Range != want[i].Range || math.Abs(got[i].Load-want[i].Load) > 1e-9 || math.Abs(got[i].Samples-want[i].Samples) > 1e-9 {
			t.Errorf("piece %d = %+v, want %+v", i, got[i], want[i])
		}
		load, samples = load+got[i].Load, samples+got[i].Samples
	}
	if math.Abs(load-16) > 1e-9 || math.Abs(samples-6) > 1e-9 {
		t.Errorf("totals %v / %v not conserved, want 16 / 6", load, samples)
	}
}

func TestLoadReportRoundsSamples(t *testing.T) {
	r := Report(1, []keyspace.RangeLoad{
		{Range: keyspace.Range{Start: 0, End: 10}, Load: 1, Samples: 2.4},
		{Range: keyspace.Range{Start: 10, End: 20}, Load: 1, Samples: 2.6},
		{Range: keyspace.Range{Start: 20, End: 30}, Load: 1},
	}, time.Time{}, time.Time{})
	got := []uint64{r.Ranges[0].Samples, r.Ranges[1].Samples, r.Ranges[2].Samples}
	if got[0] != 2 || got[1] != 3 || got[2] != 0 {
		t.Fatalf("samples %v, want [2 3 0]", got)
	}
}

func TestCountersShardAndDrain(t *testing.T) {
	c := NewCounters(3)
	for range 100 {
		c.Add(1, 2)
	}
	c.Add(2, 0.5)
	if l, n := c.Take(1); l != 200 || n != 100 {
		t.Fatalf("slot 1 = (%v, %d), want (200, 100)", l, n)
	}
	if l, n := c.Take(1); l != 0 || n != 0 {
		t.Fatalf("slot 1 after Take = (%v, %d), want zero", l, n)
	}
	if l, n := c.Take(2); l != 0.5 || n != 1 {
		t.Fatalf("slot 2 = (%v, %d)", l, n)
	}
	if l, n := c.Take(0); l != 0 || n != 0 {
		t.Fatalf("slot 0 = (%v, %d), want zero", l, n)
	}
}

func TestCountersStopShardingPastTheBound(t *testing.T) {
	if c := NewCounters(MaxCells); c.shards != 1 || len(c.cells) != MaxCells {
		t.Fatalf("shards %d cells %d, want 1 and %d", c.shards, len(c.cells), MaxCells)
	}
}

func TestWindowStartFollowsTheCarriedWindow(t *testing.T) {
	t0 := time.Unix(1000, 0)
	tr := NewTracker(t0)
	if got := tr.WindowStart(t0); !got.Equal(t0) {
		t.Fatalf("fresh tracker: %v, want %v", got, t0)
	}
	// A harvest at t0+50ms starts a new window; keeping the short one
	// carries its start, which is what the next report will span from.
	t1 := t0.Add(50 * time.Millisecond)
	_, _, start, _ := tr.Harvest(t1, func() Drainer { return nil })
	tr.Keep(nil, start)
	if got := tr.WindowStart(t1); !got.Equal(t0) {
		t.Errorf("with a carried window: %v, want its start %v", got, t0)
	}
	// A carried window past MaxCarry is dropped by Resume, so it no longer
	// counts.
	if got := tr.WindowStart(t0.Add(MaxCarry + time.Second)); !got.Equal(t1) {
		t.Errorf("with a stale carried window: %v, want the current window's start %v", got, t1)
	}
}
