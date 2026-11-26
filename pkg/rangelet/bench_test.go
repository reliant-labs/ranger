package rangelet_test

import (
	"context"
	"testing"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

func benchRangelet(b *testing.B) *rangelet.Rangelet {
	b.Helper()
	srv := rangertest.New(b)
	// 4096 ranges round-robin over 8 tasks: the rangelet owns 512.
	const ranges, tasks = 4096, 8
	step := keyspace.Size / ranges
	ss := make([]keyspace.RangeAssignment, ranges)
	for i := range ss {
		ss[i] = rangertest.RangeAssignment(uint64(i)*step, rangertest.Rep(string(rune('a'+i%tasks)), 1))
	}
	srv.Publish(rangertest.Assignment(1, ss...))
	sl, err := rangelet.New(rangelet.Config{Config: srv.Config(), TaskID: "a", Address: "a:80"})
	if err != nil {
		b.Fatal(err)
	}
	if err := sl.Start(context.Background()); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = sl.Close(context.Background()) })
	if err := sl.Ready(testCtx(b)); err != nil {
		b.Fatal(err)
	}
	return sl
}

// ownedKeys returns keys the rangelet owns, so benchmarks measure the hit path.
func ownedKeys(sl *rangelet.Rangelet, n int) []keyspace.Key {
	var ks []keyspace.Key
	for k := uint64(1); len(ks) < n; k = k*6364136223846793005 + 1442695040888963407 {
		if key := keyspace.FromUint64(k); sl.OwnsKey(key) {
			ks = append(ks, key)
		}
	}
	return ks
}

func BenchmarkOwnsKey(b *testing.B) {
	sl := benchRangelet(b)
	ks := ownedKeys(sl, 1024)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			sl.OwnsKey(ks[i&1023])
			i++
		}
	})
}

func BenchmarkOwnsString(b *testing.B) {
	sl := benchRangelet(b)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			sl.OwnsString("user:1234567")
		}
	})
}

func BenchmarkHandleContinuous(b *testing.B) {
	sl := benchRangelet(b)
	ks := ownedKeys(sl, 1024)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			sl.HandleKey(ks[i&1023]).Continuous()
			i++
		}
	})
}

func BenchmarkRecordLoadKey(b *testing.B) {
	sl := benchRangelet(b)
	ks := ownedKeys(sl, 1024)
	b.Run("serial", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			sl.RecordLoadKey(ks[i&1023], 1)
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				sl.RecordLoadKey(ks[i&1023], 1)
				i++
			}
		})
	})
	b.Run("parallel-one-hot-key", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				sl.RecordLoadKey(ks[0], 1)
			}
		})
	})
}
