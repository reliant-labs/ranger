package api_keys_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

func TestRevokeAPIKey_Auth(t *testing.T) {
	t.Parallel()
	for _, tc := range callers {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := &store.MockService{}
			st.RevokeAPIKeyFunc = func(context.Context, string, time.Time) error { return nil }
			_, err := newClient(t, st, tc.opts...).RevokeAPIKey(t.Context(), &pb.RevokeAPIKeyRequest{Prefix: "abcd1234"})
			assertCode(t, err, tc.want)
			if tc.want != 0 && st.CallCount("RevokeAPIKey") != 0 {
				t.Errorf("a refused caller revoked a key")
			}
		})
	}
}

func TestRevokeAPIKey(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		prefix string
		err    error
		want   connect.Code
	}{
		{"revokes", "abcd1234", nil, 0},
		{"idempotent: the store treats a revoked key as success", "abcd1234", nil, 0},
		{"unknown prefix", "nosuchpx", store.ErrNotFound, connect.CodeNotFound},
		{"empty prefix", "", nil, connect.CodeInvalidArgument},
		{"prefix too long", strings.Repeat("a", 65), nil, connect.CodeInvalidArgument},
		{"storage failure", "abcd1234", errors.New("boom"), connect.CodeInternal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var got string
			st := &store.MockService{}
			st.RevokeAPIKeyFunc = func(_ context.Context, prefix string, _ time.Time) error { got = prefix; return tc.err }
			_, err := newClient(t, st).RevokeAPIKey(t.Context(), &pb.RevokeAPIKeyRequest{Prefix: tc.prefix})
			assertCode(t, err, tc.want)
			if tc.want == 0 && got != tc.prefix {
				t.Errorf("revoked %q, want %q", got, tc.prefix)
			}
		})
	}
}

// TestRevokeAPIKey_At: `at` is passed to the store (a time in the past is
// refused by the store's ErrInvalid), and unset means now.
func TestRevokeAPIKey_At(t *testing.T) {
	t.Parallel()
	at := time.Now().Add(time.Hour).Truncate(time.Second)
	var got time.Time
	st := &store.MockService{}
	st.RevokeAPIKeyFunc = func(_ context.Context, _ string, a time.Time) error { got = a; return nil }
	if _, err := newClient(t, st).RevokeAPIKey(t.Context(), &pb.RevokeAPIKeyRequest{Prefix: "abcd1234", At: timestamppb.New(at)}); err != nil {
		t.Fatal(err)
	}
	if !got.Equal(at) {
		t.Errorf("store got at = %v, want %v", got, at)
	}
	if _, err := newClient(t, st).RevokeAPIKey(t.Context(), &pb.RevokeAPIKeyRequest{Prefix: "abcd1234"}); err != nil || !got.IsZero() {
		t.Errorf("unset at: store got %v, %v", got, err)
	}
	st.RevokeAPIKeyFunc = func(context.Context, string, time.Time) error { return store.ErrInvalid }
	_, err := newClient(t, st).RevokeAPIKey(t.Context(), &pb.RevokeAPIKeyRequest{Prefix: "abcd1234", At: timestamppb.New(time.Now().Add(-time.Hour))})
	assertCode(t, err, connect.CodeInvalidArgument)
}
