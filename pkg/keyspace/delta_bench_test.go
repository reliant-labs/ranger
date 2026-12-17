package keyspace

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/reliant-labs/forge/pkg/testkit"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// The delta-watch measurements (docs/design/delta-watch.md, "Measured"): a
// 1,000-task × 150-range job (150,000 ranges) and one generation of churn
// later, by the mix of range operations evolve makes — replica moves,
// splits, merges, replicas added and removed, Since restarts.

const (
	benchTasks   = 1000
	benchPerTask = 150
)

var benchChurns = []float64{0.01, 0.03, 0.09}

// benchPair is a large assignment and its next generation at churn.
func benchPair(tb testing.TB, churn float64) (prev, next *Assignment) {
	tb.Helper()
	prev = realisticAssignment(benchTasks, benchPerTask, 1, 1)
	next = evolve(rand.New(rand.NewSource(2)), prev, churn, false)
	return prev, next
}

func gzipSize(tb testing.TB, m proto.Message) int {
	tb.Helper()
	raw, err := proto.Marshal(m)
	if err != nil {
		tb.Fatal(err)
	}
	var buf bytes.Buffer
	// Connect's gzip compressor uses the default level.
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		tb.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		tb.Fatal(err)
	}
	return buf.Len()
}

// TestDeltaSavings logs what one generation costs a watcher on the wire,
// full and as a delta, raw and gzip-compressed, and fails if a delta at
// typical churn is not a small fraction of the full assignment.
func TestDeltaSavings(t *testing.T) {
	testkit.Slow(t, "encodes, compresses and diffs a 150,000-range assignment at three churn levels")
	for _, churn := range benchChurns {
		prev, next := benchPair(t, churn)
		full, err := next.ToProto()
		if err != nil {
			t.Fatal(err)
		}
		d := mustDelta(t, prev, next)
		fullRaw, fullGz := proto.Size(full), gzipSize(t, full)
		deltaRaw, deltaGz := proto.Size(d), gzipSize(t, d)
		edits := len(d.GetRangeEdits().GetKeep())
		t.Logf("churn %4.1f%%: %d ranges, %d edits | full %8d B (gzip %8d) | delta %7d B (gzip %7d) | delta/full %.3f (gzip %.3f)",
			churn*100, len(next.Ranges), edits, fullRaw, fullGz, deltaRaw, deltaGz,
			float64(deltaRaw)/float64(fullRaw), float64(deltaGz)/float64(fullGz))
		// A delta costs roughly bytes per changed range; the full assignment
		// bytes per range. Anything near half would make deltas pointless.
		if limit := 3 * churn; float64(deltaGz)/float64(fullGz) > limit {
			t.Errorf("churn %.2f: gzip delta is %.3f of the full assignment, want under %.2f", churn, float64(deltaGz)/float64(fullGz), limit)
		}
	}
}

// BenchmarkDeltaClient is a watcher's CPU per generation: decoding a full
// assignment (and digesting it, as a delta-accepting watcher does), against
// applying a delta, which includes validating and digesting the result.
func BenchmarkDeltaClient(b *testing.B) {
	for _, churn := range benchChurns {
		prev, next := benchPair(b, churn)
		full, err := next.ToProto()
		if err != nil {
			b.Fatal(err)
		}
		fullRaw, _ := proto.Marshal(full)
		prevDigest := prev.Digest()
		d := mustDelta(b, prev, next)
		deltaRaw, _ := proto.Marshal(d)
		b.Run(fmt.Sprintf("churn=%g/full", churn), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var p sharedv1.Assignment
				if err := proto.Unmarshal(fullRaw, &p); err != nil {
					b.Fatal(err)
				}
				a, err := FromProto(&p)
				if err != nil {
					b.Fatal(err)
				}
				_ = a.Digest()
			}
		})
		b.Run(fmt.Sprintf("churn=%g/delta", churn), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var p sharedv1.AssignmentDelta
				if err := proto.Unmarshal(deltaRaw, &p); err != nil {
					b.Fatal(err)
				}
				if _, _, err := ApplyDelta(prev, prevDigest, &p); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkDeltaServer is the distributor's CPU per publish, once per
// replica whatever the number of watchers: decode, digest and diff.
func BenchmarkDeltaServer(b *testing.B) {
	prev, next := benchPair(b, 0.03)
	full, err := next.ToProto()
	if err != nil {
		b.Fatal(err)
	}
	prevDigest := prev.Digest()
	b.ReportAllocs()
	for b.Loop() {
		a, err := FromProto(full)
		if err != nil {
			b.Fatal(err)
		}
		dg := a.Digest()
		if _, err := NewDelta(prev, a, prevDigest, dg); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDigest is the digest alone over 150,000 ranges.
func BenchmarkDigest(b *testing.B) {
	a := realisticAssignment(benchTasks, benchPerTask, 1, 1)
	b.ReportAllocs()
	for b.Loop() {
		_ = a.Digest()
	}
}

// timeIt runs f n times and returns the mean duration.
func timeIt(n int, f func()) time.Duration {
	start := time.Now()
	for range n {
		f()
	}
	return time.Since(start) / time.Duration(n)
}

// TestDeltaClientCPU logs a watcher's CPU per generation, full against delta,
// for the design doc (the benchmarks above give the precise numbers).
func TestDeltaClientCPU(t *testing.T) {
	testkit.Slow(t, "decodes a 150,000-range assignment and applies deltas to it repeatedly")
	for _, churn := range benchChurns {
		prev, next := benchPair(t, churn)
		full, err := next.ToProto()
		if err != nil {
			t.Fatal(err)
		}
		prevDigest := prev.Digest()
		d := mustDelta(t, prev, next)
		fullCost := timeIt(5, func() {
			a, err := FromProto(full)
			if err != nil {
				t.Fatal(err)
			}
			_ = a.Digest()
		})
		deltaCost := timeIt(5, func() {
			if _, _, err := ApplyDelta(prev, prevDigest, d); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("churn %4.1f%%: full decode+digest %v, delta apply+verify %v (%.2fx)", churn*100, fullCost, deltaCost, float64(fullCost)/float64(deltaCost))
	}
}
