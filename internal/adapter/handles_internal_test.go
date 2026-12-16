package adapter

import (
	"testing"
	"time"

	"github.com/reliant-labs/ranger/pkg/rangelet"
)

// TestHandleTableExpiryAndEviction drives the table with a fake clock: the
// oldest handle goes first when full, every handle goes at its ttl, ids are
// never 0 and never reused while held.
func TestHandleTableExpiryAndEviction(t *testing.T) {
	now := time.Unix(1000, 0)
	tb := newHandleTable(time.Minute, 3)
	tb.now = func() time.Time { return now }
	var ids []uint64
	seen := map[uint64]bool{}
	for range 4 {
		id, exp := tb.put(rangelet.Handle{})
		if id == 0 || seen[id] || !exp.Equal(now.Add(time.Minute)) {
			t.Fatalf("put = %d, %v", id, exp)
		}
		seen[id] = true
		ids = append(ids, id)
		now = now.Add(time.Second)
	}
	if _, ok := tb.get(ids[0], false); ok {
		t.Fatal("the oldest handle survived a full table")
	}
	if tb.len() != 3 {
		t.Fatalf("len = %d, want 3", tb.len())
	}
	if _, ok := tb.get(ids[1], true); !ok {
		t.Fatal("held handle not found")
	}
	if _, ok := tb.get(ids[1], false); ok {
		t.Fatal("released handle still found")
	}
	now = now.Add(time.Minute - 2*time.Second) // ids[2] taken at +2s expires at +62s
	if _, ok := tb.get(ids[2], false); ok {
		t.Fatal("expired handle still found")
	}
	if _, ok := tb.get(ids[3], false); !ok {
		t.Fatal("unexpired handle forgotten")
	}
	tb.release([]uint64{ids[3], 42})
	if tb.len() != 0 {
		t.Fatalf("len = %d after releasing everything", tb.len())
	}
}
