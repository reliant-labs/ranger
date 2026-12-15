package api_keys_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	connect "connectrpc.com/connect/v2"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

func TestRevokeAPIKey_Auth(t *testing.T) {
	t.Parallel()
	for _, tc := range callers {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := &store.MockService{}
			st.RevokeAPIKeyFunc = func(context.Context, string) error { return nil }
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
			st.RevokeAPIKeyFunc = func(_ context.Context, prefix string) error { got = prefix; return tc.err }
			_, err := newClient(t, st).RevokeAPIKey(t.Context(), &pb.RevokeAPIKeyRequest{Prefix: tc.prefix})
			assertCode(t, err, tc.want)
			if tc.want == 0 && got != tc.prefix {
				t.Errorf("revoked %q, want %q", got, tc.prefix)
			}
		})
	}
}
