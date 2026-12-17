package adapter_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	"google.golang.org/protobuf/encoding/protojson"

	adapterv1 "github.com/reliant-labs/ranger/gen/ranger/adapter/v1"
	"github.com/reliant-labs/ranger/internal/adapter"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
	"github.com/reliant-labs/ranger/pkg/routing"
)

// conformancePath is the vectors file the Python client's
// test_conformance.py replays. Regenerate it with
//
//	RANGER_UPDATE_CONFORMANCE=1 go test -run TestConformance ./internal/adapter/
const conformancePath = "../../clients/python/tests/testdata/conformance.json"

// specRoute routes a key from a RoutingTable by the written spec alone
// (docs/design/adapter.md, Decision 5), independently of pkg/routing: the
// last start <= key, then the replica with the highest splitmix64(XXH64(task
// id) ^ key), the earliest on a tie.
func specRoute(t *adapterv1.RoutingTable, k uint64) string {
	i := 0
	for j, s := range t.GetStarts() {
		if s <= k {
			i = j
		}
	}
	best, bestScore := "", uint64(0)
	for j := t.GetReplicaOffsets()[i]; j < t.GetReplicaOffsets()[i+1]; j++ {
		id := t.GetTasks()[t.GetReplicaTasks()[j]].GetTaskId()
		x2 := xxhash.Sum64String(id) ^ k // the full 64-bit XXH64, unmasked
		x2 ^= x2 >> 30
		x2 *= 0xbf58476d1ce4e5b9
		x2 ^= x2 >> 27
		x2 *= 0x94d049bb133111eb
		x2 ^= x2 >> 31
		if best == "" || x2 > bestScore {
			best, bestScore = id, x2
		}
	}
	return best
}

// specLoadReplicated says whether range i of a RoutingTable is
// load-replicated by the written spec alone (docs/design/hot-range-replication.md,
// Decision 6): min_replicas is known (> 0) and the range lists more replicas.
func specLoadReplicated(t *adapterv1.RoutingTable, k uint64) bool {
	i := 0
	for j, s := range t.GetStarts() {
		if s <= k {
			i = j
		}
	}
	return t.GetMinReplicas() > 0 && t.GetReplicaOffsets()[i+1]-t.GetReplicaOffsets()[i] > t.GetMinReplicas()
}

// conformanceAssignments covers one-replica ranges, multi-replica ranges, a
// LEASED handoff (PENDING-only ranges, REVOKING replicas filtered out), and
// the same shapes published with a min_replicas, which makes the ranges
// above it load-replicated: min_replicas 0 (unknown) marks none, 1 marks every
// multi-replica range, 2 marks only the three-replica one, and in the LEASED
// handoff only a range whose routable (not listed) replicas exceed it counts.
func conformanceAssignments() []*keyspace.Assignment {
	q := keyspace.Size / 4
	multi := rangertest.Assignment(7,
		rangertest.RangeAssignment(0, rangertest.Rep("a", 1), rangertest.Rep("b", 2), rangertest.Rep("c", 3)),
		rangertest.RangeAssignment(q, rangertest.Rep("b", 1)),
		rangertest.RangeAssignment(2*q, rangertest.Rep("c", 4), rangertest.Rep("d", 5)),
		rangertest.RangeAssignment(3*q+12345, rangertest.Rep("d", 1), rangertest.Rep("a", 6)))
	leased := rangertest.Assignment(9,
		rangertest.RangeAssignment(0, rangertest.RepState("a", 9, keyspace.StatePending), rangertest.RepState("b", 1, keyspace.StateRevoking)),
		rangertest.RangeAssignment(q, rangertest.RepState("b", 2, keyspace.StateActive), rangertest.RepState("c", 9, keyspace.StatePending)),
		rangertest.RangeAssignment(2*q, rangertest.RepState("c", 3, keyspace.StateActive), rangertest.RepState("d", 4, keyspace.StateActive)))
	leased.Leased = true
	withMin := func(a *keyspace.Assignment, gen uint64, min int) *keyspace.Assignment {
		c := a.Clone()
		c.Generation, c.MinReplicas = gen, min
		return c
	}
	return []*keyspace.Assignment{
		rangertest.Even(3, 1, "a", "b", "c"), multi, leased,
		withMin(multi, 11, 1), withMin(multi, 12, 2), withMin(leased, 13, 1), withMin(multi, 14, 3),
	}
}

// conformanceKeys covers the hash vectors, every length from 0 to 100 bytes
// (XXH64 processes 32-byte stripes, then 8-, 4- and 1-byte tails, so each
// length takes a different path), multibyte UTF-8 (a client must hash the
// UTF-8 bytes, not code points or UTF-16 units) and random keys.
func conformanceKeys() []string {
	keys := []string{"", "a", "hello", "user:42", "The quick brown fox jumps over the lazy dog"}
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789:-_/"
	for n := 1; n <= 100; n++ {
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[(i*7+n)%len(alphabet)]
		}
		keys = append(keys, string(b))
	}
	keys = append(keys, "é", "naïve café", "ключ:42", "鍵", "日本語のキー", "🔑", "user:🔑:42", "😀😀😀😀😀", "a\u00e9\u4e2d\U0001f600z",
		strings.Repeat("ü", 50), strings.Repeat("中", 33), strings.Repeat("🙂", 25))
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 200; i++ {
		keys = append(keys, fmt.Sprintf("user:%d:%d", i, rng.Uint32()))
	}
	return keys
}

// TestConformanceTableRouting: for every assignment and key, the Go Router's
// own choice (routing.RoutableReplicas + routing.Rendezvous, what Route
// answers) equals routing from the streamed table by the written spec. It
// also writes (RANGER_UPDATE_CONFORMANCE=1) or checks the vectors file the
// Python client replays, so a change on either side fails a test.
func TestConformanceTableRouting(t *testing.T) {
	type tcase struct {
		KeyText  string `json:"text"`
		SliceKey string `json:"slice_key"`
		// TaskID is the rendezvous winner among the key's range's replicas:
		// what an ordinary range (or one routed with hot_picker rendezvous)
		// answers. LoadReplicated says the range is load-replicated, whose
		// default random hot picker may answer any of its replicas.
		TaskID         string `json:"task_id"`
		LoadReplicated bool   `json:"load_replicated"`
	}
	type vector struct {
		JobID      string          `json:"job_id"`
		Generation uint64          `json:"generation"`
		Table      json.RawMessage `json:"table"`
		Cases      []tcase         `json:"cases"`
	}
	var vectors []vector
	for _, a := range conformanceAssignments() {
		table := adapter.RoutingTable(a)
		v := vector{JobID: a.JobID, Generation: a.Generation}
		for _, key := range conformanceKeys() {
			k := keyspace.HashString(key)
			reps := routing.RoutableReplicas(a, a.Find(k))
			want := string(reps[routing.Rendezvous(k, reps)].TaskID)
			if got := specRoute(table, uint64(k)); got != want {
				t.Fatalf("generation %d key %q: table routes to %s, the Router to %s", a.Generation, key, got, want)
			}
			hot := routing.LoadReplicated(a, a.Find(k))
			if got := specLoadReplicated(table, uint64(k)); got != hot {
				t.Fatalf("generation %d key %q: table says load-replicated=%v, routing.LoadReplicated %v", a.Generation, key, got, hot)
			}
			v.Cases = append(v.Cases, tcase{KeyText: key, SliceKey: fmt.Sprint(uint64(k)), TaskID: want, LoadReplicated: hot})
		}
		b, err := protojson.MarshalOptions{UseProtoNames: false}.Marshal(table)
		if err != nil {
			t.Fatal(err)
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, b); err != nil {
			t.Fatal(err)
		}
		v.Table = compact.Bytes()
		vectors = append(vectors, v)
	}
	out, err := json.MarshalIndent(vectors, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	out = append(out, '\n')
	if os.Getenv("RANGER_UPDATE_CONFORMANCE") != "" {
		if err := os.MkdirAll(filepath.Dir(conformancePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(conformancePath, out, 0o644); err != nil { //nolint:gosec // a test vectors file
			t.Fatal(err)
		}
		return
	}
	have, err := os.ReadFile(conformancePath)
	if err != nil {
		t.Fatalf("%v; regenerate with RANGER_UPDATE_CONFORMANCE=1", err)
	}
	if !bytes.Equal(have, out) {
		t.Fatalf("%s is stale; regenerate with RANGER_UPDATE_CONFORMANCE=1 go test -run TestConformance ./internal/adapter/", conformancePath)
	}
}

// TestConformanceRouteMatchesStreamedTable: end to end through the adapter,
// Route answers what a client routing locally from WatchAssignment would.
func TestConformanceRouteMatchesStreamedTable(t *testing.T) {
	// A rendezvous hot picker makes load-replicated ranges deterministic too.
	h := newHarness(t, harnessOpts{mode: adapter.ModeRouter, tweak: func(c *adapter.Config) { c.HotPicker = adapter.PickerRendezvous }})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	stream, err := h.router.WatchAssignment(ctx, &adapterv1.WatchAssignmentRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range conformanceAssignments() {
		h.fake.Publish(a)
		var msg *adapterv1.WatchAssignmentResponse
		for msg == nil || msg.GetGeneration() != a.Generation {
			if msg, err = stream.Receive(); err != nil {
				t.Fatal(err)
			}
		}
		if msg.GetLeased() != a.Leased || msg.GetJobId() != a.JobID || msg.GetPrehashed() {
			t.Fatalf("stream header %v", msg)
		}
		keys := conformanceKeys()
		batch := make([]*adapterv1.Key, len(keys))
		for i, k := range keys {
			batch[i] = text(k)
		}
		routes, err := h.router.RouteBatch(ctx, &adapterv1.RouteBatchRequest{Keys: batch})
		if err != nil {
			t.Fatal(err)
		}
		for i, r := range routes.GetRoutes() {
			if r.GetGeneration() != a.Generation {
				t.Fatalf("route at generation %d, want %d", r.GetGeneration(), a.Generation)
			}
			if want := specRoute(msg.GetTable(), r.GetSliceKey()); r.GetTaskId() != want {
				t.Fatalf("generation %d key %q: Route says %s, the streamed table %s", a.Generation, keys[i], r.GetTaskId(), want)
			}
			// The table's replica list for the range equals the route's.
			tbl := msg.GetTable()
			ri := slices.IndexFunc(tbl.GetStarts(), func(s uint64) bool { return s > r.GetSliceKey() })
			if ri < 0 {
				ri = len(tbl.GetStarts())
			}
			ri--
			var ids []string
			for j := tbl.GetReplicaOffsets()[ri]; j < tbl.GetReplicaOffsets()[ri+1]; j++ {
				ids = append(ids, tbl.GetTasks()[tbl.GetReplicaTasks()[j]].GetTaskId())
				if rep := r.GetReplicas()[len(ids)-1]; rep.GetSince() != tbl.GetReplicaSince()[j] || rep.GetState() != tbl.GetRangeStates()[ri] {
					t.Fatalf("replica %v disagrees with the table (since %d, state %v)", rep, tbl.GetReplicaSince()[j], tbl.GetRangeStates()[ri])
				}
			}
			if len(ids) != len(r.GetReplicas()) {
				t.Fatalf("route lists %d replicas, the table %d", len(r.GetReplicas()), len(ids))
			}
		}
	}
}
