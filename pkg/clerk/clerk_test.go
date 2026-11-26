package clerk_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/pkg/clerk"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

func testCtx(t testing.TB) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func newClerk(t *testing.T, srv *rangertest.Server, mod func(*clerk.Config)) *clerk.Clerk {
	t.Helper()
	cfg := clerk.Config{Config: srv.Config()}
	if mod != nil {
		mod(&cfg)
	}
	ck, err := clerk.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := ck.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ck.Close)
	return ck
}

func waitGen(t *testing.T, ck *clerk.Clerk, gen uint64) {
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
		t.Fatalf("clerk never reached generation %d", gen)
	}
}

func TestRouteBeforeReady(t *testing.T) {
	srv := rangertest.New(t) // nothing published
	ck := newClerk(t, srv, nil)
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

func TestRouteAcrossSlices(t *testing.T) {
	srv := rangertest.New(t)
	// Four slices over four tasks; the boundaries are the quarter points.
	q := keyspace.Size / 4
	srv.Publish(rangertest.Assignment(7,
		rangertest.Slice(0, rangertest.Rep("a", 7)),
		rangertest.Slice(q, rangertest.Rep("b", 7)),
		rangertest.Slice(2*q, rangertest.Rep("c", 7)),
		rangertest.Slice(3*q, rangertest.Rep("d", 7)),
	))
	ck := newClerk(t, srv, nil)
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
	ck := newClerk(t, srv, nil)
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
	srv.Publish(rangertest.Assignment(1, rangertest.Slice(0,
		rangertest.Rep("a", 1), rangertest.Rep("b", 1), rangertest.Rep("c", 1))))
	ck := newClerk(t, srv, nil)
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
	srv.Publish(rangertest.Assignment(1, rangertest.Slice(0,
		rangertest.Rep("a", 1), rangertest.Rep("b", 1), rangertest.Rep("c", 1))))
	var calls int
	ck := newClerk(t, srv, func(c *clerk.Config) {
		c.Picker = func(k keyspace.Key, reps []clerk.Replica) int { calls++; return len(reps) - 1 }
	})
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if r, _ := ck.RouteString("x"); r.TaskID != "c" || calls != 1 {
		t.Fatalf("picker ignored: %+v calls=%d", r, calls)
	}

	// A nonsensical pick falls back to some replica rather than panicking.
	srv.Publish(rangertest.Assignment(2, rangertest.Slice(0, rangertest.Rep("a", 1), rangertest.Rep("b", 1))))
	waitGen(t, ck, 2)
	ck2 := newClerk(t, srv, func(c *clerk.Config) {
		c.Picker = func(keyspace.Key, []clerk.Replica) int { return 99 }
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
	ck := newClerk(t, srv, func(c *clerk.Config) {
		c.Picker = func(keyspace.Key, []clerk.Replica) int { panic("must not be called") }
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
	ck := newClerk(t, srv, func(c *clerk.Config) { c.Prehashed = true })
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if r, ok := ck.RouteKey(keyspace.FromUint64(^uint64(0))); !ok || r.TaskID != "b" {
		t.Fatalf("RouteKey on prehashed clerk: %+v %v", r, ok)
	}
	for name, f := range map[string]func(){
		"Route":       func() { ck.Route([]byte("k")) },
		"RouteString": func() { ck.RouteString("k") },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s on a prehashed clerk must panic", name)
				}
			}()
			f()
		}()
	}
}

func TestFailStaticRouting(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(rangertest.Even(1, 1, "a", "b"))
	ck := newClerk(t, srv, nil)
	if err := ck.Ready(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	before, _ := ck.RouteString("k")
	srv.Stop()
	// forge:lint-disable-next-line forge-test-fixed-sleep: negative assertion — nothing is observable while the server is down, so we give the clerk several backoff cycles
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
	ck := newClerk(t, srv, nil)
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
	if _, err := clerk.New(clerk.Config{}); err == nil {
		t.Fatal("empty config must be rejected")
	}
}

func BenchmarkRoute(b *testing.B) {
	srv := rangertest.New(b)
	const slices = 4096
	step := keyspace.Size / slices
	ss := make([]keyspace.Slice, slices)
	for i := range ss {
		ss[i] = rangertest.Slice(uint64(i)*step, rangertest.Rep("t"+string(rune('a'+i%26)), 1))
	}
	srv.Publish(rangertest.Assignment(1, ss...))
	ck, err := clerk.New(clerk.Config{Config: srv.Config()})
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
	ck := newClerk(t, srv, nil)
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
