// ListGenerations tests.
package assignments_test

import (
	"context"
	"encoding/base64"
	"errors"
	"slices"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"

	pb "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/internal/distributor"
	"github.com/reliant-labs/ranger/internal/store"
)

func TestListGenerations_Auth(t *testing.T) {
	t.Parallel()
	for _, p := range principals {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			st.ListGenerationsFunc = func(context.Context, string, int, uint64) ([]store.AssignmentMeta, error) { return nil, nil }
			_, err := newClient(t, st, &distributor.MockService{}, p.opts...).ListGenerations(t.Context(), &pb.ListGenerationsRequest{Job: ref()})
			assertCode(t, err, p.wantRead)
			if p.wantRead != 0 && st.CallCount("ListGenerations") != 0 {
				t.Errorf("a refused caller reached Store.ListGenerations")
			}
		})
	}
}

func TestListGenerations_Limit(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		limit uint32
		want  int // page size; the store is asked for one more
	}{
		{"zero defaults to 20", 0, 20},
		{"explicit", 5, 5},
		{"max", 100, 100},
		{"over max clamps to 100", 101, 100},
		{"huge clamps to 100", 1 << 31, 100},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			got := -1
			st.ListGenerationsFunc = func(_ context.Context, job string, limit int, _ uint64) ([]store.AssignmentMeta, error) {
				if job != testJobID {
					t.Errorf("job = %q, want %q", job, testJobID)
				}
				got = limit
				return nil, nil
			}
			if _, err := newClient(t, st, &distributor.MockService{}).ListGenerations(t.Context(), &pb.ListGenerationsRequest{Job: ref(), Limit: tc.limit}); err != nil {
				t.Fatal(err)
			}
			if got != tc.want+1 {
				t.Errorf("store limit = %d, want %d (page size + 1 to detect a next page)", got, tc.want+1)
			}
		})
	}
}

func TestListGenerations_Summaries(t *testing.T) {
	t.Parallel()
	created := time.UnixMilli(1_700_000_000_123)
	st := jobStore()
	st.ListGenerationsFunc = func(context.Context, string, int, uint64) ([]store.AssignmentMeta, error) {
		return []store.AssignmentMeta{
			{Generation: 3, Leader: "replica-a", CreatedAt: created, Imbalance: 1.25, KeyChurn: 0.5, TotalLoad: 640, Balancer: "weighted-move", RangeCount: 8, TaskCount: 4, Reason: "rebalance"},
			{Generation: 2, Leader: "replica-b", Imbalance: 1, RangeCount: 4, TaskCount: 2, Reason: "membership"},
		}, nil
	}
	resp, err := newClient(t, st, &distributor.MockService{}).ListGenerations(t.Context(), &pb.ListGenerationsRequest{Job: ref()})
	if err != nil {
		t.Fatal(err)
	}
	gens := resp.GetGenerations()
	if len(gens) != 2 || gens[0].GetGeneration() != 3 || gens[1].GetGeneration() != 2 {
		t.Fatalf("generations = %v, want [3 2] in store order", gens)
	}
	g := gens[0]
	s := g.GetStats()
	if g.GetLeader() != "replica-a" || !g.GetCreatedAt().AsTime().Equal(created) ||
		s.GetImbalance() != 1.25 || s.GetKeyChurn() != 0.5 || s.GetRangeCount() != 8 || s.GetTaskCount() != 4 || s.GetReason() != "rebalance" ||
		s.GetTotalLoad() != 640 || s.GetBalancer() != "weighted-move" {
		t.Errorf("summary = %v", g)
	}
	if gens[1].GetCreatedAt() != nil {
		t.Errorf("a generation without a creation time got created_at %v", gens[1].GetCreatedAt())
	}
}

func TestListGenerations_Errors(t *testing.T) {
	t.Parallel()
	st := jobStore()
	st.ListGenerationsFunc = func(context.Context, string, int, uint64) ([]store.AssignmentMeta, error) {
		return nil, errors.New("boom")
	}
	_, err := newClient(t, st, &distributor.MockService{}).ListGenerations(t.Context(), &pb.ListGenerationsRequest{Job: ref()})
	assertCode(t, err, connect.CodeInternal)
}

// history is generations n..1, newest first, behind the fake store's
// ListGenerations.
func history(n uint64) func(context.Context, string, int, uint64) ([]store.AssignmentMeta, error) {
	return func(_ context.Context, _ string, limit int, before uint64) ([]store.AssignmentMeta, error) {
		var out []store.AssignmentMeta
		for g := n; g >= 1 && (limit <= 0 || len(out) < limit); g-- {
			if before == 0 || g < before {
				out = append(out, store.AssignmentMeta{Generation: g})
			}
		}
		return out, nil
	}
}

func TestListGenerations_Pagination(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		total     uint64
		limit     uint32
		wantPages [][]uint64
	}{
		{"three pages, last one short", 12, 5, [][]uint64{{12, 11, 10, 9, 8}, {7, 6, 5, 4, 3}, {2, 1}}},
		{"exact fit ends without an empty page", 10, 5, [][]uint64{{10, 9, 8, 7, 6}, {5, 4, 3, 2, 1}}},
		{"one page", 3, 5, [][]uint64{{3, 2, 1}}},
		{"empty history", 0, 5, [][]uint64{nil}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			st.ListGenerationsFunc = history(tc.total)
			c := newClient(t, st, &distributor.MockService{})
			token := ""
			for i, want := range tc.wantPages {
				resp, err := c.ListGenerations(t.Context(), &pb.ListGenerationsRequest{Job: ref(), Limit: tc.limit, PageToken: token})
				if err != nil {
					t.Fatalf("page %d: %v", i, err)
				}
				var got []uint64
				for _, g := range resp.GetGenerations() {
					got = append(got, g.GetGeneration())
				}
				if !slices.Equal(got, want) {
					t.Fatalf("page %d = %v, want %v", i, got, want)
				}
				token = resp.GetNextPageToken()
				if last := i == len(tc.wantPages)-1; last != (token == "") {
					t.Fatalf("page %d next_page_token = %q, want empty only on the last page", i, token)
				}
			}
		})
	}
}

func TestListGenerations_PageTokens(t *testing.T) {
	t.Parallel()
	enc := base64.RawURLEncoding.EncodeToString
	tests := []struct {
		name       string
		token      string
		wantBefore uint64
		wantCode   connect.Code
	}{
		{"none starts from the newest", "", 0, 0},
		{"valid", enc([]byte("7")), 7, 0},
		{"not base64", "!!!", 0, connect.CodeInvalidArgument},
		{"not a number", enc([]byte("seven")), 0, connect.CodeInvalidArgument},
		{"negative", enc([]byte("-1")), 0, connect.CodeInvalidArgument},
		{"zero names no page", enc([]byte("0")), 0, connect.CodeInvalidArgument},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := jobStore()
			var before uint64
			called := false
			st.ListGenerationsFunc = func(_ context.Context, _ string, _ int, b uint64) ([]store.AssignmentMeta, error) {
				before, called = b, true
				return nil, nil
			}
			_, err := newClient(t, st, &distributor.MockService{}).ListGenerations(t.Context(), &pb.ListGenerationsRequest{Job: ref(), PageToken: tc.token})
			assertCode(t, err, tc.wantCode)
			if tc.wantCode != 0 {
				if called {
					t.Error("a malformed token reached the store")
				}
				return
			}
			if before != tc.wantBefore {
				t.Errorf("store before = %d, want %d", before, tc.wantBefore)
			}
		})
	}
}
