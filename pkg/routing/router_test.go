package routing_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
	"github.com/reliant-labs/ranger/pkg/routing"
)

func testCtx(t testing.TB) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func newRouter(t *testing.T, srv *rangertest.Server, mod func(*routing.Config)) *routing.Router {
	t.Helper()
	cfg := routing.Config{Config: srv.Config()}
	if mod != nil {
		mod(&cfg)
	}
	ck, err := routing.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := ck.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ck.Close)
	return ck
}

func waitGen(t *testing.T, ck *routing.Router, gen uint64) {
	t.Helper()
	ctx := testCtx(t)
	ch := make(chan struct{}, 1)
	cancel := ck.OnChange(func(_, cur *keyspace.Assignment) {
		if cur.Generation >= gen {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	})
	defer cancel()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatalf("routing never reached generation %d", gen)
	}
}

func TestRouteBeforeReady(t *testing.T) {
	srv := rangertest.New(t) // nothing published
	ck := newRouter(t, srv, nil)
	if _, ok := ck.RouteString("k"); ok {
		t.Fatal("Route must report !ok before the first assignment")
	}
	if ck.Generation() != 0 || ck.Assignment() != nil {
		t.Fatal("no assignment expected yet")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := ck.Ready(ctx); err == nil {
		t.Fatal("Ready should time out")
	}
}

func TestRouteAcrossRanges(t *testing.T) {
	srv := rangertest.New(t)
	// Four ranges over four tasks; the boundaries are the quarter points.
	q := keyspace.Size / 4
	srv.Publish(rangertest.Assignment(7,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 7)),
		rangertest.RangeAssignment(q, rangertest.Rep("b", 7)),
		rangertest.RangeAssignment(2*q, rangertest.Rep("c", 7)),
		rangertest.RangeAssignment(3*q, rangertest.Rep("d", 7)),
	))
	ck := newRouter(t, srv, nil)
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		key  keyspace.Key
		want string
	}{
		{0, "a"}, {keyspace.Key(q - 1), "a"},
		{keyspace.Key(q), "b"}, {keyspace.Key(2*q - 1), "b"},
		{keyspace.Key(2 * q), "c"}, {keyspace.Key(3*q - 1), "c"},
		{keyspace.Key(3 * q), "d"}, {keyspace.Key(keyspace.Size - 1), "d"},
	} {
		r, ok := ck.RouteKey(tc.key)
		if !ok || string(r.TaskID) != tc.want || r.Address != tc.want+":80" || r.Generation != 7 || r.Key != tc.key {
			t.Errorf("RouteKey(%#x) = %+v, %v; want task %s", uint64(tc.key), r, ok, tc.want)
		}
	}

	// Byte and string keys agree with each other and with the hash.
	for _, s := range []string{"", "a", "user:42", "some longer key with ünicode"} {
		want, _ := ck.RouteKey(keyspace.Hash([]byte(s)))
		b, _ := ck.Route([]byte(s))
		str, _ := ck.RouteString(s)
		if b.TaskID != want.TaskID || str.TaskID != want.TaskID || b.Key != keyspace.Hash([]byte(s)) {
			t.Errorf("key %q: Route=%v RouteString=%v RouteKey=%v", s, b.TaskID, str.TaskID, want.TaskID)
		}
	}
}

func TestRouteFollowsNewGenerations(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	ck := newRouter(t, srv, nil)
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	k := keyspace.Key(keyspace.Size - 1)
	if r, _ := ck.RouteKey(k); r.TaskID != "b" {
		t.Fatalf("got %v", r.TaskID)
	}
	srv.Publish(rangertest.Even(2, 2, "x", "y"))
	waitGen(t, ck, 2)
	if r, _ := ck.RouteKey(k); r.TaskID != "y" || r.Generation != 2 {
		t.Fatalf("after reassign got %+v", r)
	}
}

func TestReplicaChoiceUniform(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Assignment(1, rangertest.RangeAssignment(0,
		rangertest.Rep("a", 1), rangertest.Rep("b", 1), rangertest.Rep("c", 1))))
	ck := newRouter(t, srv, nil)
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	counts := map[keyspace.TaskID]int{}
	const n = 30000
	for range n {
		r, _ := ck.RouteString("hot-key")
		if len(r.Replicas) != 3 {
			t.Fatalf("replicas %+v", r.Replicas)
		}
		counts[r.TaskID]++
	}
	for _, id := range []keyspace.TaskID{"a", "b", "c"} {
		if f := float64(counts[id]) / n; math.Abs(f-1.0/3) > 0.02 {
			t.Errorf("replica %s chosen %.3f of the time, want ≈ 1/3 (%v)", id, f, counts)
		}
	}
}

func TestCustomPicker(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Assignment(1, rangertest.RangeAssignment(0,
		rangertest.Rep("a", 1), rangertest.Rep("b", 1), rangertest.Rep("c", 1))))
	var calls int
	ck := newRouter(t, srv, func(c *routing.Config) {
		c.Picker = func(k keyspace.Key, reps []routing.Replica) int { calls++; return len(reps) - 1 }
	})
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if r, _ := ck.RouteString("x"); r.TaskID != "c" || calls != 1 {
		t.Fatalf("picker ignored: %+v calls=%d", r, calls)
	}

	// A nonsensical pick falls back to some replica rather than panicking.
	srv.Publish(rangertest.Assignment(2, rangertest.RangeAssignment(0, rangertest.Rep("a", 1), rangertest.Rep("b", 1))))
	waitGen(t, ck, 2)
	ck2 := newRouter(t, srv, func(c *routing.Config) {
		c.Picker = func(keyspace.Key, []routing.Replica) int { return 99 }
	})
	if err := ck2.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if r, ok := ck2.RouteString("x"); !ok || (r.TaskID != "a" && r.TaskID != "b") {
		t.Fatalf("bad fallback %+v", r)
	}
}

func TestSingleReplicaSkipsPicker(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a"))
	ck := newRouter(t, srv, func(c *routing.Config) {
		c.Picker = func(keyspace.Key, []routing.Replica) int { panic("must not be called") }
	})
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if r, _ := ck.RouteString("x"); r.TaskID != "a" {
		t.Fatal(r)
	}
}

func TestPrehashedPanicsOnRawKeys(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	ck := newRouter(t, srv, func(c *routing.Config) { c.Prehashed = true })
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if r, ok := ck.RouteKey(keyspace.FromUint64(^uint64(0))); !ok || r.TaskID != "b" {
		t.Fatalf("RouteKey on prehashed routing: %+v %v", r, ok)
	}
	for name, f := range map[string]func(){
		"Route":       func() { ck.Route([]byte("k")) },
		"RouteString": func() { ck.RouteString("k") },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s on a prehashed routing must panic", name)
				}
			}()
			f()
		}()
	}
}

func TestFailStaticRouting(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	ck := newRouter(t, srv, nil)
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	before, _ := ck.RouteString("k")
	srv.Stop()
	// forge:lint-disable-next-line forge-test-fixed-sleep: negative assertion — nothing is observable while the server is down, so we give the routing several backoff cycles
	time.Sleep(100 * time.Millisecond)
	after, ok := ck.RouteString("k")
	if !ok || after.TaskID != before.TaskID || after.Generation != 1 {
		t.Fatalf("routing changed while server down: %+v → %+v", before, after)
	}
	ck.Close()
	if after, ok = ck.RouteString("k"); !ok || after.TaskID != before.TaskID {
		t.Fatal("routing must survive Close")
	}
}

func TestOnChangeAndSharedKeyspaceEquality(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	ck := newRouter(t, srv, nil)
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	got := make(chan [2]uint64, 4)
	cancel := ck.OnChange(func(old, cur *keyspace.Assignment) {
		var o uint64
		if old != nil {
			o = old.Generation
		}
		got <- [2]uint64{o, cur.Generation}
	})
	defer cancel()
	if ev := <-got; ev != [2]uint64{0, 1} {
		t.Fatalf("initial event %v", ev)
	}
	srv.Publish(rangertest.Even(2, 1, "a", "b", "c"))
	if ev := <-got; ev != [2]uint64{1, 2} {
		t.Fatalf("change event %v", ev)
	}
	if ck.Assignment().Generation != 2 || ck.Generation() != 2 {
		t.Fatal("Assignment/Generation not updated")
	}
}

func TestNewValidatesConfig(t *testing.T) {
	if _, err := routing.New(routing.Config{}); err == nil {
		t.Fatal("empty config must be rejected")
	}
}

func BenchmarkRoute(b *testing.B) {
	srv := rangertest.New(b)
	const ranges = 4096
	step := keyspace.Size / ranges
	ss := make([]keyspace.RangeAssignment, ranges)
	for i := range ss {
		ss[i] = rangertest.RangeAssignment(uint64(i)*step, rangertest.Rep("t"+string(rune('a'+i%26)), 1))
	}
	srv.Publish(rangertest.Assignment(1, ss...))
	ck, err := routing.New(routing.Config{Config: srv.Config()})
	if err != nil {
		b.Fatal(err)
	}
	if err := ck.Start(context.Background()); err != nil {
		b.Fatal(err)
	}
	defer ck.Close()
	if err := ck.Ready(testCtx(b)); err != nil {
		b.Fatal(err)
	}
	b.Run("RouteKey", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			k := uint64(12345)
			for pb.Next() {
				k = k*6364136223846793005 + 1442695040888963407
				ck.RouteKey(keyspace.FromUint64(k))
			}
		})
	})
	b.Run("RouteString", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				ck.RouteString("user:1234567")
			}
		})
	})
}

func TestWaitGeneration(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	ck := newRouter(t, srv, nil)
	ctx := testCtx(t)
	if err := ck.WaitGeneration(ctx, 1); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- ck.WaitGeneration(ctx, 2) }()
	srv.Publish(rangertest.Even(2, 2, "x", "y"))
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	// Routing already reflects the generation when the wait returns.
	if r, _ := ck.RouteKey(keyspace.Key(keyspace.Size - 1)); r.TaskID != "y" || r.Generation != 2 {
		t.Fatalf("route after WaitGeneration: %+v", r)
	}
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := ck.WaitGeneration(short, 99); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	ck.Close()
	if err := ck.WaitGeneration(ctx, 99); !errors.Is(err, rangerclient.ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestRouteLeasedStates(t *testing.T) {
	srv := rangertest.New(t)
	a := rangertest.Assignment(5,
		rangertest.RangeAssignment(0, rangertest.RepState("new", 5, keyspace.StatePending), rangertest.RepState("old", 5, keyspace.StateRevoking)),
		rangertest.RangeAssignment(keyspace.Size/2, rangertest.RepState("p", 5, keyspace.StatePending), rangertest.Rep("x", 3)))
	a.Leased = true
	srv.Publish(a)
	ck, err := routing.New(routing.Config{Config: srv.Config()})
	if err != nil {
		t.Fatal(err)
	}
	if err := ck.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ck.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ck.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		r, _ := ck.RouteKey(1)
		if r.TaskID != "new" || len(r.Replicas) != 1 || r.Replicas[0].State != keyspace.StatePending {
			t.Fatalf("a range with no active replica routes to its pending one, never the revoking one: %+v", r)
		}
		r, _ = ck.RouteKey(keyspace.Key(keyspace.Size/2 + 1))
		if r.TaskID != "x" || len(r.Replicas) != 1 {
			t.Fatalf("a range with an active replica routes only to active ones: %+v", r)
		}
	}
}

// hotKeyCounts routes one key n times and counts the replicas it reached.
func hotKeyCounts(ck *routing.Router, key string, n int) map[keyspace.TaskID]int {
	counts := map[keyspace.TaskID]int{}
	for range n {
		r, _ := ck.RouteString(key)
		counts[r.TaskID]++
	}
	return counts
}

func TestLoadReplicatedRule(t *testing.T) {
	three := rangertest.RangeAssignment(0, rangertest.Rep("a", 1), rangertest.Rep("b", 1), rangertest.Rep("c", 1))
	one := rangertest.RangeAssignment(keyspace.Size/2, rangertest.Rep("a", 1))
	leasedPending := rangertest.RangeAssignment(0, // routable: only the PENDING one
		rangertest.RepState("a", 1, keyspace.StateRevoking), rangertest.RepState("b", 2, keyspace.StatePending), rangertest.RepState("c", 2, keyspace.StateRevoking))
	leasedActive := rangertest.RangeAssignment(0, // routable: both ACTIVE; the PENDING one is not
		rangertest.RepState("a", 1, keyspace.StateActive), rangertest.RepState("b", 1, keyspace.StateActive), rangertest.RepState("c", 2, keyspace.StatePending))
	for _, tc := range []struct {
		name string
		a    *keyspace.Assignment
		want []bool
	}{
		{"min unknown", rangertest.Assignment(1, three, one), []bool{false, false}},
		{"above min", withMin(rangertest.Assignment(1, three, one), 2), []bool{true, false}},
		{"at min", withMin(rangertest.Assignment(1, three, one), 3), []bool{false, false}},
		{"min 1 and one replica", withMin(rangertest.Assignment(1, three, one), 1), []bool{true, false}},
		{"leased pending only", withMin(rangertest.Leased(rangertest.Assignment(2, leasedPending), nil), 1), []bool{false}},
		{"leased active only counts", withMin(rangertest.Leased(rangertest.Assignment(2, leasedActive), nil), 1), []bool{true}},
		{"leased active at min", withMin(rangertest.Leased(rangertest.Assignment(2, leasedActive), nil), 2), []bool{false}},
	} {
		for i, want := range tc.want {
			if got := routing.LoadReplicated(tc.a, i); got != want {
				t.Errorf("%s: range %d LoadReplicated = %v, want %v", tc.name, i, got, want)
			}
		}
	}
}

func withMin(a *keyspace.Assignment, min int) *keyspace.Assignment {
	a.MinReplicas = min
	return a
}

// A hot key's requests spread over every replica of a load-replicated range
// with a uniform HotPicker even when the Picker is rendezvous, while a range
// at min_replicas, or one of a job whose min_replicas is unknown, keeps the
// key on one replica. A nil HotPicker follows the Picker: a Router set up
// for affinity keeps it unless told to spread.
func TestHotPickerSpreadsOnlyLoadReplicatedRanges(t *testing.T) {
	three := func(min int) *keyspace.Assignment {
		a := rangertest.Assignment(1, rangertest.RangeAssignment(0, rangertest.Rep("a", 1), rangertest.Rep("b", 1), rangertest.Rep("c", 1)))
		a.MinReplicas = min
		return a
	}
	for _, tc := range []struct {
		name      string
		min       int
		hotPicker routing.Picker
		spread    bool
	}{
		{"load-replicated, uniform hot picker", 1, routing.UniformRandom, true},
		{"load-replicated, nil hot picker follows the rendezvous picker", 1, nil, false},
		{"load-replicated, rendezvous hot picker", 1, routing.Rendezvous, false},
		{"at min_replicas", 3, nil, false},
		{"min_replicas unknown", 0, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := rangertest.New(t)
			srv.Publish(three(tc.min))
			ck := newRouter(t, srv, func(c *routing.Config) { c.Picker, c.HotPicker = routing.Rendezvous, tc.hotPicker })
			if err := ck.Ready(testCtx(t)); err != nil {
				t.Fatal(err)
			}
			counts := hotKeyCounts(ck, "hot-key", 3000)
			if tc.spread {
				for _, id := range []keyspace.TaskID{"a", "b", "c"} {
					if f := float64(counts[id]) / 3000; math.Abs(f-1.0/3) > 0.06 {
						t.Errorf("replica %s got %.3f of the hot key, want ≈ 1/3 (%v)", id, f, counts)
					}
				}
			} else if len(counts) != 1 {
				t.Errorf("key reached %d replicas, want one: %v", len(counts), counts)
			}
			if r, _ := ck.RouteString("hot-key"); r.LoadReplicated != (tc.min > 0 && tc.min < 3) {
				t.Errorf("Route.LoadReplicated = %v", r.LoadReplicated)
			}
		})
	}
}

// The Picker (not the HotPicker) serves ranges that are not load-replicated,
// and the HotPicker serves only load-replicated ones.
func TestHotPickerAndPickerAreDisjoint(t *testing.T) {
	srv := rangertest.New(t)
	a := rangertest.Assignment(1,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 1), rangertest.Rep("b", 1)),                                       // at min: ordinary
		rangertest.RangeAssignment(keyspace.Size/2, rangertest.Rep("a", 1), rangertest.Rep("b", 1), rangertest.Rep("c", 1))) // load-replicated
	a.MinReplicas = 2
	srv.Publish(a)
	var picker, hot int
	ck := newRouter(t, srv, func(c *routing.Config) {
		c.Picker = func(keyspace.Key, []routing.Replica) int { picker++; return 0 }
		c.HotPicker = func(keyspace.Key, []routing.Replica) int { hot++; return 2 }
	})
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	lo, _ := ck.RouteKey(keyspace.Key(5))
	hi, _ := ck.RouteKey(keyspace.Key(keyspace.Size/2 + 5))
	if lo.TaskID != "a" || lo.LoadReplicated || hi.TaskID != "c" || !hi.LoadReplicated || picker != 1 || hot != 1 {
		t.Fatalf("lo %+v hi %+v picker calls %d hot calls %d", lo, hi, picker, hot)
	}
}

// With no Picker at all, a nil HotPicker is uniform too: the Go Router's
// default spreads load-replicated ranges.
func TestDefaultRouterSpreadsHotRanges(t *testing.T) {
	srv := rangertest.New(t)
	a := rangertest.Assignment(1, rangertest.RangeAssignment(0, rangertest.Rep("a", 1), rangertest.Rep("b", 1), rangertest.Rep("c", 1)))
	a.MinReplicas = 1
	srv.Publish(a)
	ck := newRouter(t, srv, nil)
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if counts := hotKeyCounts(ck, "hot-key", 3000); len(counts) != 3 {
		t.Errorf("default Router sent the hot key to %d replicas, want 3: %v", len(counts), counts)
	}
}

func TestRouteStaysAllocationFreeWithHotRanges(t *testing.T) {
	srv := rangertest.New(t)
	a := rangertest.Assignment(1, rangertest.RangeAssignment(0, rangertest.Rep("a", 1), rangertest.Rep("b", 1), rangertest.Rep("c", 1)))
	a.MinReplicas = 1
	srv.Publish(a)
	ck := newRouter(t, srv, nil)
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(100, func() { _, _ = ck.RouteString("k") }); n != 0 {
		t.Fatalf("Route allocates %v times", n)
	}
}
