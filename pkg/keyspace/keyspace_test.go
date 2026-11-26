package keyspace

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"testing"
)

// asg builds a valid assignment from slice starts and, per slice, the tasks
// serving it. Every task gets incarnation "i1".
func asg(gen uint64, starts []uint64, owners [][]TaskID) *Assignment {
	a := &Assignment{Generation: gen, Tasks: map[TaskID]Task{}}
	for i, s := range starts {
		sl := Slice{Start: s}
		for _, id := range owners[i] {
			sl.Replicas = append(sl.Replicas, Replica{Task: id, Since: gen})
			a.Tasks[id] = Task{ID: id, Incarnation: "i1", Address: string(id) + ":1"}
		}
		a.Slices = append(a.Slices, sl)
	}
	return a
}

func own(ids ...TaskID) []TaskID { return ids }

const half = Size / 2

func TestHashGolden(t *testing.T) {
	// The first two are the published XXH64 (seed 0) vectors for "" and "a"
	// with the top bit cleared; every SDK must reproduce all of them.
	tests := []struct {
		in   string
		want Key
	}{
		{"", 0x6f46db3751d8e999},
		{"a", 0x524ec4f1a98c6e5b},
		{"hello", 0x26c7827d889f6da3},
		{"user:42", 0x5c1fea7da8d2d1c2},
		{"The quick brown fox jumps over the lazy dog", 0x0b242d361fda71bc},
	}
	for _, tt := range tests {
		if got := HashString(tt.in); got != tt.want {
			t.Errorf("HashString(%q) = %#x, want %#x", tt.in, uint64(got), uint64(tt.want))
		}
		if got := Hash([]byte(tt.in)); got != tt.want {
			t.Errorf("Hash(%q) = %#x, want %#x", tt.in, uint64(got), uint64(tt.want))
		}
		if uint64(tt.want) >= Size {
			t.Errorf("golden key %#x outside the key space", uint64(tt.want))
		}
	}
}

func TestFromUint64MasksTopBit(t *testing.T) {
	for in, want := range map[uint64]Key{0: 0, 1: 1, Size - 1: Key(Size - 1), Size: 0, math.MaxUint64: Key(Size - 1)} {
		if got := FromUint64(in); got != want {
			t.Errorf("FromUint64(%#x) = %#x, want %#x", in, uint64(got), uint64(want))
		}
	}
}

func TestHashAlwaysInSpace(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	buf := make([]byte, 16)
	for i := 0; i < 10000; i++ {
		rng.Read(buf[:rng.Intn(len(buf)+1)])
		if k := Hash(buf); uint64(k) >= Size {
			t.Fatalf("Hash gave %#x outside the key space", uint64(k))
		}
	}
}

func TestRange(t *testing.T) {
	r := Range{Start: 10, End: 20}
	if r.Width() != 10 {
		t.Errorf("Width = %d", r.Width())
	}
	if (Range{Start: 0, End: Size}).Fraction() != 1 || (Range{Start: 0, End: half}).Fraction() != 0.5 {
		t.Error("Fraction wrong")
	}
	for k, want := range map[Key]bool{9: false, 10: true, 19: true, 20: false} {
		if r.Contains(k) != want {
			t.Errorf("Contains(%d) = %v", k, !want)
		}
	}
	overlap := []struct {
		o    Range
		want uint64
	}{
		{Range{0, 10}, 0}, {Range{20, 30}, 0}, {Range{5, 15}, 5}, {Range{15, 30}, 5},
		{Range{12, 14}, 2}, {Range{0, 100}, 10}, {Range{10, 20}, 10},
	}
	for _, tt := range overlap {
		if got := r.Overlap(tt.o); got != tt.want {
			t.Errorf("Overlap(%v) = %d, want %d", tt.o, got, tt.want)
		}
		if got := tt.o.Overlap(r); got != tt.want {
			t.Errorf("reverse Overlap(%v) = %d, want %d", tt.o, got, tt.want)
		}
	}
	valid := map[Range]bool{
		{0, 1}: true, {0, Size}: true, {5, 5}: false, {6, 5}: false, {0, Size + 1}: false, {Size - 1, Size}: true,
	}
	for r, want := range valid {
		if r.Valid() != want {
			t.Errorf("%v.Valid() = %v, want %v", r, !want, want)
		}
	}
}

func TestEffectiveCapacity(t *testing.T) {
	for in, want := range map[float64]float64{
		0: 1, -3: 1, 1: 1, 2.5: 2.5, math.Inf(1): 1, math.Inf(-1): 1,
		1e-12: MinCapacity, 1e12: MaxCapacity, math.SmallestNonzeroFloat64: MinCapacity, math.MaxFloat64: MaxCapacity,
	} {
		if got := (Task{Capacity: in}).EffectiveCapacity(); got != want {
			t.Errorf("capacity %v -> %v, want %v", in, got, want)
		}
	}
	if got := (Task{Capacity: math.NaN()}).EffectiveCapacity(); got != 1 {
		t.Errorf("NaN capacity -> %v, want 1", got)
	}
}

func TestFindLookup(t *testing.T) {
	a := asg(1, []uint64{0, 100, half, Size - 1}, [][]TaskID{own("a"), own("b"), own("c", "a"), own("b")})
	tests := []struct {
		k    Key
		want int
	}{
		{0, 0}, {99, 0}, {100, 1}, {Key(half - 1), 1}, {Key(half), 2}, {Key(Size - 2), 2}, {Key(Size - 1), 3},
	}
	for _, tt := range tests {
		if got := a.Find(tt.k); got != tt.want {
			t.Errorf("Find(%#x) = %d, want %d", uint64(tt.k), got, tt.want)
		}
	}
	if got := a.Lookup(Key(half)); len(got) != 2 || got[0].Task != "c" || got[1].Task != "a" {
		t.Errorf("Lookup(half) = %v", got)
	}
	// A Key outside the space is masked into it, never past the last slice.
	for _, k := range []Key{Key(Size), Key(Size) + 100, Key(Size) + Key(half), Key(math.MaxUint64)} {
		if got, want := a.Find(k), a.Find(Key(uint64(k)&(Size-1))); got != want {
			t.Errorf("Find(%#x) = %d, want %d (masked)", uint64(k), got, want)
		}
	}
	if got := a.Find(Key(Size)); got != 0 {
		t.Errorf("Find(Size) = %d, want 0", got)
	}
	if got := a.Find(Key(math.MaxUint64)); got != 3 {
		t.Errorf("Find(MaxUint64) = %d, want 3", got)
	}
	if (*Assignment)(nil).Lookup(5) != nil || (&Assignment{}).Lookup(5) != nil {
		t.Error("Lookup on nil/empty should be nil")
	}
	if got := a.TaskSlices("a"); len(got) != 2 || got[0] != 0 || got[1] != 2 {
		t.Errorf("TaskSlices(a) = %v", got)
	}
	if got := a.TaskSlices("zz"); got != nil {
		t.Errorf("TaskSlices(zz) = %v", got)
	}
	want := []Range{{0, 100}, {100, half}, {half, Size - 1}, {Size - 1, Size}}
	for i, w := range want {
		if got := a.SliceRange(i); got != w {
			t.Errorf("SliceRange(%d) = %v, want %v", i, got, w)
		}
	}
}

func TestFindMatchesLinearScan(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for c := 0; c < 50; c++ {
		n := 1 + rng.Intn(40)
		starts := []uint64{0}
		for len(starts) < n {
			starts = append(starts, uint64(rng.Int63()))
		}
		sortUnique(&starts)
		owners := make([][]TaskID, len(starts))
		for i := range owners {
			owners[i] = own("t")
		}
		a := asg(1, starts, owners)
		for q := 0; q < 200; q++ {
			k := Key(rng.Int63())
			want := 0
			for i, s := range a.Slices {
				if s.Start <= uint64(k) {
					want = i
				}
			}
			if got := a.Find(k); got != want {
				t.Fatalf("Find(%#x) = %d, want %d", uint64(k), got, want)
			}
			if !a.SliceRange(a.Find(k)).Contains(k) {
				t.Fatalf("slice %d does not contain %#x", a.Find(k), uint64(k))
			}
		}
	}
}

func sortUnique(xs *[]uint64) {
	m := map[uint64]bool{}
	var out []uint64
	for _, x := range *xs {
		if !m[x] {
			m[x] = true
			out = append(out, x)
		}
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	*xs = out
}

func TestClone(t *testing.T) {
	a := asg(3, []uint64{0, half}, [][]TaskID{own("a"), own("b", "a")})
	c := a.Clone()
	c.Slices[1].Replicas[0].Task = "x"
	c.Tasks["x"] = Task{ID: "x"}
	c.Slices[0].Start = 0
	if a.Slices[1].Replicas[0].Task != "b" || len(a.Tasks) != 2 {
		t.Error("Clone shares memory with the original")
	}
	if (*Assignment)(nil).Clone() != nil {
		t.Error("Clone of nil should be nil")
	}
	// Replica lists share one backing array; appending to one must not
	// overwrite its neighbour.
	d := a.Clone()
	d.Slices[0].Replicas = append(d.Slices[0].Replicas, Replica{Task: "zz"})
	if len(d.Slices[1].Replicas) != 2 || d.Slices[1].Replicas[0].Task != "b" {
		t.Errorf("append to slice 0 clobbered slice 1: %+v", d.Slices[1].Replicas)
	}
}

func TestValidate(t *testing.T) {
	ok := func() *Assignment { return asg(1, []uint64{0, half}, [][]TaskID{own("a"), own("b")}) }
	if err := ok().Validate(); err != nil {
		t.Fatalf("valid assignment rejected: %v", err)
	}
	tests := []struct {
		name string
		mut  func(a *Assignment)
		nilA bool
	}{
		{name: "nil", nilA: true},
		{name: "no slices", mut: func(a *Assignment) { a.Slices = nil }},
		{name: "first start not zero", mut: func(a *Assignment) { a.Slices[0].Start = 1 }},
		{name: "start outside space", mut: func(a *Assignment) { a.Slices[1].Start = Size }},
		{name: "starts equal", mut: func(a *Assignment) { a.Slices[1].Start = 0 }},
		{name: "starts decreasing", mut: func(a *Assignment) {
			a.Slices = append(a.Slices, Slice{Start: 5, Replicas: []Replica{{Task: "a"}}})
		}},
		{name: "no replicas", mut: func(a *Assignment) { a.Slices[1].Replicas = nil }},
		{name: "unknown task", mut: func(a *Assignment) { a.Slices[1].Replicas[0].Task = "ghost" }},
		{name: "task keyed under another id", mut: func(a *Assignment) { a.Tasks["a"] = Task{ID: "b"} }},
		{name: "task with empty id", mut: func(a *Assignment) { a.Tasks[""] = Task{} }},
		{name: "duplicate replica among many", mut: func(a *Assignment) {
			var reps []Replica
			for i := 0; i < 20; i++ {
				id := TaskID(fmt.Sprintf("m%d", i))
				a.Tasks[id] = Task{ID: id}
				reps = append(reps, Replica{Task: id})
			}
			a.Slices[1].Replicas = append(reps, Replica{Task: "m7"})
		}},
		{name: "duplicate replica", mut: func(a *Assignment) {
			a.Slices[1].Replicas = []Replica{{Task: "b"}, {Task: "b"}}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var a *Assignment
			if !tt.nilA {
				a = ok()
				tt.mut(a)
			}
			err := a.Validate()
			if err == nil {
				t.Fatal("want an error")
			}
			if !errors.Is(err, ErrInvalid) {
				t.Errorf("error %v does not wrap ErrInvalid", err)
			}
		})
	}
}

// segments collects Overlay's output.
func segments(a, b *Assignment) []Segment {
	var out []Segment
	Overlay(a, b, func(s Segment) { out = append(out, s) })
	return out
}

func TestOverlay(t *testing.T) {
	a := asg(1, []uint64{0, 100}, [][]TaskID{own("a"), own("b")})
	b := asg(2, []uint64{0, 50, 100, 200}, [][]TaskID{own("a"), own("a"), own("b"), own("c")})
	want := []Segment{
		{Range{0, 50}, 0, 0}, {Range{50, 100}, 0, 1}, {Range{100, 200}, 1, 2}, {Range{200, Size}, 1, 3},
	}
	got := segments(a, b)
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("segment %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	if got := segments(nil, b); len(got) != 4 || got[0].A != -1 || got[0].B != 0 {
		t.Errorf("nil a: %+v", got)
	}
	if got := segments(a, &Assignment{}); len(got) != 2 || got[1].B != -1 || got[1].A != 1 {
		t.Errorf("empty b: %+v", got)
	}
	if got := segments(nil, nil); len(got) != 1 || got[0].Range != (Range{0, Size}) || got[0].A != -1 || got[0].B != -1 {
		t.Errorf("both nil: %+v", got)
	}
}

func TestOverlayTilesKeySpace(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	for c := 0; c < 200; c++ {
		a, b := randomAssignment(rng, 1), randomAssignment(rng, 2)
		var pos uint64
		Overlay(a, b, func(s Segment) {
			if s.Range.Start != pos || !s.Range.Valid() {
				t.Fatalf("segment %v does not continue from %#x", s.Range, pos)
			}
			if a.SliceRange(s.A).Overlap(s.Range) != s.Range.Width() || b.SliceRange(s.B).Overlap(s.Range) != s.Range.Width() {
				t.Fatalf("segment %v not inside its slices", s.Range)
			}
			pos = s.Range.End
		})
		if pos != Size {
			t.Fatalf("overlay ended at %#x", pos)
		}
	}
}

func randomAssignment(rng *rand.Rand, gen uint64) *Assignment {
	n := 1 + rng.Intn(12)
	starts := []uint64{0}
	for i := 1; i < n; i++ {
		starts = append(starts, uint64(rng.Int63()))
	}
	sortUnique(&starts)
	owners := make([][]TaskID, len(starts))
	ids := []TaskID{"a", "b", "c", "d"}
	for i := range owners {
		owners[i] = own(ids[rng.Intn(len(ids))])
	}
	return asg(gen, starts, owners)
}

func TestKeyChurn(t *testing.T) {
	a := asg(1, []uint64{0, half}, [][]TaskID{own("a"), own("b")})
	eq := func(got, want float64) {
		t.Helper()
		if math.Abs(got-want) > 1e-12 {
			t.Errorf("churn = %v, want %v", got, want)
		}
	}
	eq(KeyChurn(a, a.Clone()), 0)

	// Second half moves to c.
	b := asg(2, []uint64{0, half}, [][]TaskID{own("a"), own("c")})
	eq(KeyChurn(a, b), 0.5)

	// Boundaries move but owners stay: a quarter of the space changes owner.
	c := asg(2, []uint64{0, half + half/2}, [][]TaskID{own("a"), own("b")})
	eq(KeyChurn(a, c), 0.25)

	// Splitting a slice without changing owners is free.
	d := asg(2, []uint64{0, half / 2, half}, [][]TaskID{own("a"), own("a"), own("b")})
	eq(KeyChurn(a, d), 0)

	// Gaining a replica counts the keys once, as does losing one.
	e := asg(2, []uint64{0, half}, [][]TaskID{own("a", "b"), own("b")})
	eq(KeyChurn(a, e), 0.5)
	eq(KeyChurn(e, a), 0.5)

	// Replica order is irrelevant.
	f := asg(2, []uint64{0, half}, [][]TaskID{own("a", "b"), own("b")})
	g := asg(2, []uint64{0, half}, [][]TaskID{own("b", "a"), own("b")})
	eq(KeyChurn(f, g), 0)

	// Bootstrap and teardown.
	eq(KeyChurn(nil, a), 1)
	eq(KeyChurn(&Assignment{}, a), 1)
	eq(KeyChurn(nil, nil), 0)
	eq(KeyChurn(nil, &Assignment{}), 0)
	eq(KeyChurn(a, nil), 1) // a key with no replacement owner has moved
}

func TestKeyChurnSymmetricAndBounded(t *testing.T) {
	rng := rand.New(rand.NewSource(13))
	for c := 0; c < 300; c++ {
		a, b := randomAssignment(rng, 1), randomAssignment(rng, 2)
		x, y := KeyChurn(a, b), KeyChurn(b, a)
		if x < 0 || x > 1 || math.Abs(x-y) > 1e-12 {
			t.Fatalf("churn %v vs %v", x, y)
		}
		if KeyChurn(a, a.Clone()) != 0 {
			t.Fatal("self churn nonzero")
		}
	}
}

func since(a *Assignment, slice int, id TaskID) uint64 {
	for _, r := range a.Slices[slice].Replicas {
		if r.Task == id {
			return r.Since
		}
	}
	return math.MaxUint64
}

func TestStampSince(t *testing.T) {
	prev := asg(5, []uint64{0, half}, [][]TaskID{own("a"), own("b")})
	prev.Slices[0].Replicas[0].Since = 2
	prev.Slices[1].Replicas[0].Since = 4

	t.Run("nil prev stamps current generation", func(t *testing.T) {
		next := asg(6, []uint64{0}, [][]TaskID{own("a", "b")})
		StampSince(nil, next)
		if since(next, 0, "a") != 6 || since(next, 0, "b") != 6 {
			t.Errorf("got %+v", next.Slices[0].Replicas)
		}
	})

	t.Run("unchanged slices keep Since", func(t *testing.T) {
		next := asg(6, []uint64{0, half}, [][]TaskID{own("a"), own("b")})
		StampSince(prev, next)
		if since(next, 0, "a") != 2 || since(next, 1, "b") != 4 {
			t.Errorf("got %+v", next.Slices)
		}
	})

	t.Run("split keeps Since in both halves", func(t *testing.T) {
		next := asg(6, []uint64{0, half / 2, half}, [][]TaskID{own("a"), own("a"), own("b")})
		StampSince(prev, next)
		if since(next, 0, "a") != 2 || since(next, 1, "a") != 2 || since(next, 2, "b") != 4 {
			t.Errorf("got %+v", next.Slices)
		}
	})

	t.Run("merge of equal owners takes the latest Since", func(t *testing.T) {
		p := asg(5, []uint64{0, half}, [][]TaskID{own("a"), own("a")})
		p.Slices[0].Replicas[0].Since = 2
		p.Slices[1].Replicas[0].Since = 4
		next := asg(6, []uint64{0}, [][]TaskID{own("a")})
		StampSince(p, next)
		if since(next, 0, "a") != 4 {
			t.Errorf("got %d, want 4 (continuous only since the later one)", since(next, 0, "a"))
		}
	})

	t.Run("merge across different owners resets", func(t *testing.T) {
		next := asg(6, []uint64{0}, [][]TaskID{own("a", "b")})
		StampSince(prev, next)
		if since(next, 0, "a") != 6 || since(next, 0, "b") != 6 {
			t.Errorf("a held only half the new slice and b the other half; got %+v", next.Slices[0].Replicas)
		}
	})

	t.Run("moved slice and added replica get the new generation", func(t *testing.T) {
		next := asg(6, []uint64{0, half}, [][]TaskID{own("c"), own("b", "a")})
		StampSince(prev, next)
		if since(next, 0, "c") != 6 {
			t.Errorf("moved: got %d", since(next, 0, "c"))
		}
		if since(next, 1, "b") != 4 || since(next, 1, "a") != 6 {
			t.Errorf("replica set: %+v", next.Slices[1].Replicas)
		}
	})

	t.Run("boundary shift resets the growing side only partially covered", func(t *testing.T) {
		next := asg(6, []uint64{0, half + 10}, [][]TaskID{own("a"), own("b")})
		StampSince(prev, next)
		if since(next, 0, "a") != 6 {
			t.Errorf("a gained keys: want 6, got %d", since(next, 0, "a"))
		}
		if since(next, 1, "b") != 4 {
			t.Errorf("b only shrank: want 4, got %d", since(next, 1, "b"))
		}
	})

	t.Run("incarnation change resets", func(t *testing.T) {
		next := asg(6, []uint64{0, half}, [][]TaskID{own("a"), own("b")})
		next.Tasks["a"] = Task{ID: "a", Incarnation: "i2"}
		StampSince(prev, next)
		if since(next, 0, "a") != 6 {
			t.Errorf("restarted task: want 6, got %d", since(next, 0, "a"))
		}
		if since(next, 1, "b") != 4 {
			t.Errorf("unrelated task: want 4, got %d", since(next, 1, "b"))
		}
	})

	t.Run("prev is not modified", func(t *testing.T) {
		if since(prev, 0, "a") != 2 || since(prev, 1, "b") != 4 {
			t.Error("StampSince modified prev")
		}
	})
}
