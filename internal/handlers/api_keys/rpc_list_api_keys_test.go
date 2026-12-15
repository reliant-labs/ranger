package api_keys_test

import (
	"context"
	"errors"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

func TestListAPIKeys_Auth(t *testing.T) {
	t.Parallel()
	for _, tc := range callers {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := &store.MockService{}
			st.ListAPIKeysFunc = func(context.Context, store.ListAPIKeysFilter) ([]store.APIKey, error) { return nil, nil }
			_, err := newClient(t, st, tc.opts...).ListAPIKeys(t.Context(), &pb.ListAPIKeysRequest{})
			assertCode(t, err, tc.want)
			if tc.want != 0 && st.CallCount("ListAPIKeys") != 0 {
				t.Errorf("a refused caller listed keys")
			}
		})
	}
}

func TestListAPIKeys_FilterAndMapping(t *testing.T) {
	t.Parallel()
	created := time.Unix(1700000000, 0)
	used := created.Add(time.Hour)
	var gotFilter store.ListAPIKeysFilter
	st := &store.MockService{}
	st.ListAPIKeysFunc = func(_ context.Context, f store.ListAPIKeysFilter) ([]store.APIKey, error) {
		gotFilter = f
		return []store.APIKey{
			{Prefix: "aaaaaaaa", Name: "admin", Role: store.RoleAdmin, CreatedAt: created, CreatedBy: "cli"},
			{Prefix: "bbbbbbbb", Name: "router", Role: store.RoleRouter, JobID: "j1", JobNamespace: "prod", JobName: "kv", CreatedAt: created, LastUsedAt: used, ExpiresAt: used, CreatedBy: "jwt:alice"},
			{Prefix: "cccccccc", Name: "orphan", Role: store.RoleProxy, JobID: "j-gone", CreatedAt: created, RevokedAt: used},
			{Prefix: "dddddddd", Name: "dp", Role: store.RoleDataplane, CreatedAt: created},
		}, nil
	}
	prefix := "rangerjob/"
	include := true
	resp, err := newClient(t, st).ListAPIKeys(t.Context(), &pb.ListAPIKeysRequest{NamePrefix: &prefix, IncludeRevoked: &include})
	if err != nil {
		t.Fatal(err)
	}
	if gotFilter != (store.ListAPIKeysFilter{NamePrefix: prefix, IncludeRevoked: true}) {
		t.Errorf("filter = %+v", gotFilter)
	}
	keys := resp.GetApiKeys()
	if len(keys) != 4 {
		t.Fatalf("got %d keys", len(keys))
	}
	// Order is the store's (oldest first), kept as returned.
	if keys[0].GetPrefix() != "aaaaaaaa" || keys[3].GetPrefix() != "dddddddd" {
		t.Errorf("order = %v", keys)
	}
	wantRoles := []pb.APIKeyRole{pb.APIKeyRole_API_KEY_ROLE_ADMIN, pb.APIKeyRole_API_KEY_ROLE_ROUTING, pb.APIKeyRole_API_KEY_ROLE_PROXY, pb.APIKeyRole_API_KEY_ROLE_DATAPLANE}
	for i, k := range keys {
		if k.GetRole() != wantRoles[i] {
			t.Errorf("key %d role = %v, want %v", i, k.GetRole(), wantRoles[i])
		}
		if !k.GetCreatedAt().AsTime().Equal(created) {
			t.Errorf("key %d created_at = %v", i, k.GetCreatedAt())
		}
	}
	if k := keys[0]; k.GetJobId() != "" || k.GetJob() != nil || k.GetExpiresAt() != nil || k.GetRevokedAt() != nil || k.GetLastUsedAt() != nil || k.GetCreatedBy() != "cli" {
		t.Errorf("admin key = %v: zero timestamps must stay unset", k)
	}
	if k := keys[1]; k.GetJobId() != "j1" || k.GetJob().GetNamespace() != "prod" || k.GetJob().GetName() != "kv" ||
		!k.GetLastUsedAt().AsTime().Equal(used) || !k.GetExpiresAt().AsTime().Equal(used) || k.GetCreatedBy() != "jwt:alice" {
		t.Errorf("scoped key = %v", k)
	}
	if k := keys[2]; k.GetJobId() != "j-gone" || k.GetJob() != nil || !k.GetRevokedAt().AsTime().Equal(used) {
		t.Errorf("orphaned revoked key = %v: job_id is kept, job unset", k)
	}
}

func TestListAPIKeys_DefaultsExcludeRevoked(t *testing.T) {
	t.Parallel()
	var gotFilter store.ListAPIKeysFilter
	st := &store.MockService{}
	st.ListAPIKeysFunc = func(_ context.Context, f store.ListAPIKeysFilter) ([]store.APIKey, error) {
		gotFilter = f
		return nil, nil
	}
	resp, err := newClient(t, st).ListAPIKeys(t.Context(), &pb.ListAPIKeysRequest{})
	if err != nil || len(resp.GetApiKeys()) != 0 {
		t.Fatalf("resp = %v, %v", resp, err)
	}
	if gotFilter != (store.ListAPIKeysFilter{}) {
		t.Errorf("filter = %+v, want the zero filter (revoked excluded)", gotFilter)
	}
}

func TestListAPIKeys_Errors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		err  error
		want connect.Code
	}{
		{"over the bound", store.ErrResourceExhausted, connect.CodeResourceExhausted},
		{"storage failure", errors.New("boom"), connect.CodeInternal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := &store.MockService{}
			st.ListAPIKeysFunc = func(context.Context, store.ListAPIKeysFilter) ([]store.APIKey, error) { return nil, tc.err }
			_, err := newClient(t, st).ListAPIKeys(t.Context(), &pb.ListAPIKeysRequest{})
			assertCode(t, err, tc.want)
		})
	}
}

func TestListAPIKeys_PrefixTooLong(t *testing.T) {
	t.Parallel()
	long := make([]byte, 254)
	for i := range long {
		long[i] = 'a'
	}
	p := string(long)
	st := &store.MockService{}
	_, err := newClient(t, st).ListAPIKeys(t.Context(), &pb.ListAPIKeysRequest{NamePrefix: &p})
	assertCode(t, err, connect.CodeInvalidArgument)
	if st.CallCount("ListAPIKeys") != 0 {
		t.Error("an invalid request reached the store")
	}
}
