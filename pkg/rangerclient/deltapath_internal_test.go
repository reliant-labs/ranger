package rangerclient

import (
	"testing"

	"google.golang.org/protobuf/proto"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// TestDeltaPathBounds (re-review nit 1): a buffered path is bounded in count
// and in total encoded size, whatever the server keeps sending.
func TestDeltaPathBounds(t *testing.T) {
	small := &sharedv1.AssignmentDelta{JobId: "j", Generation: 2, Digest: make([]byte, 32)}
	size := proto.Size(small)

	count := deltaPath{limit: DefaultReadMaxBytes}
	for i := range keyspace.MaxDeltaPath {
		if !count.add(small) {
			t.Fatalf("delta %d of %d refused", i+1, keyspace.MaxDeltaPath)
		}
	}
	if count.add(small) {
		t.Errorf("a path of %d deltas accepted, over the bound of %d", count.len(), keyspace.MaxDeltaPath)
	}

	bytes := deltaPath{limit: 3 * size}
	for range 3 {
		if !bytes.add(small) {
			t.Fatalf("a path of %d bytes refused under a limit of %d", bytes.bytes, bytes.limit)
		}
	}
	if bytes.add(small) {
		t.Errorf("a path of %d bytes accepted over a limit of %d", bytes.bytes, bytes.limit)
	}
	if got := bytes.take(); len(got) != 4 || bytes.len() != 0 || bytes.bytes != 0 {
		t.Errorf("take returned %d deltas and left %d (%d bytes)", len(got), bytes.len(), bytes.bytes)
	}
}

// TestPathLimitFollowsReadLimit: the path limit is the read limit, and the
// default when reads are unlimited.
func TestPathLimitFollowsReadLimit(t *testing.T) {
	for _, tc := range []struct{ read, want int }{{0, DefaultReadMaxBytes}, {1 << 20, 1 << 20}, {-1, DefaultReadMaxBytes}} {
		w, err := NewWatcher(Config{Target: "http://localhost:1", Job: Job{Name: "j"}, ReadMaxBytes: tc.read})
		if err != nil {
			t.Fatal(err)
		}
		if w.pathLimit != tc.want {
			t.Errorf("ReadMaxBytes %d: path limit %d, want %d", tc.read, w.pathLimit, tc.want)
		}
	}
}
