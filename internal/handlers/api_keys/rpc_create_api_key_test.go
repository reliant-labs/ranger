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
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

// createStore records the input CreateAPIKey received and answers as the
// real store would for a job named prod/kv.
func createStore(got *store.CreateAPIKeyInput) *store.MockService {
	m := &store.MockService{}
	m.ResolveJobFunc = func(_ context.Context, ns, name string) (store.Job, error) {
		if ns == "prod" && name == "kv" {
			return store.Job{ID: "job-1", Namespace: "prod", Name: "kv"}, nil
		}
		return store.Job{}, store.ErrNotFound
	}
	m.CreateAPIKeyFunc = func(_ context.Context, in store.CreateAPIKeyInput) (store.CreatedAPIKey, error) {
		*got = in
		k := store.APIKey{Prefix: "abcd1234", Name: in.Name, Role: in.Role, JobID: in.JobID, CreatedAt: time.Unix(1700000000, 0), ExpiresAt: in.ExpiresAt, CreatedBy: in.CreatedBy}
		if in.JobID != "" {
			k.JobNamespace, k.JobName = "prod", "kv"
		}
		return store.CreatedAPIKey{Key: "fk_secret-value", APIKey: k}, nil
	}
	return m
}

func TestCreateAPIKey_Auth(t *testing.T) {
	t.Parallel()
	for _, tc := range callers {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var in store.CreateAPIKeyInput
			st := createStore(&in)
			_, err := newClient(t, st, tc.opts...).CreateAPIKey(t.Context(), &pb.CreateAPIKeyRequest{Name: "k", Role: pb.APIKeyRole_API_KEY_ROLE_PROXY})
			assertCode(t, err, tc.want)
			if tc.want != 0 && st.CallCount("CreateAPIKey") != 0 {
				t.Errorf("a refused caller minted a key")
			}
		})
	}
}

func TestCreateAPIKey_Roles(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		role     pb.APIKeyRole
		want     connect.Code
		wantRole store.Role
		wantMsg  string
	}{
		{"dataplane", pb.APIKeyRole_API_KEY_ROLE_DATAPLANE, 0, store.RoleDataplane, ""},
		{"routing", pb.APIKeyRole_API_KEY_ROLE_ROUTING, 0, store.RoleRouter, ""},
		{"proxy", pb.APIKeyRole_API_KEY_ROLE_PROXY, 0, store.RoleProxy, ""},
		{"admin is refused", pb.APIKeyRole_API_KEY_ROLE_ADMIN, connect.CodePermissionDenied, "", "ranger apikey create --role admin"},
		{"unspecified is refused", pb.APIKeyRole_API_KEY_ROLE_UNSPECIFIED, connect.CodeInvalidArgument, "", ""},
		{"unknown value is refused", pb.APIKeyRole(99), connect.CodeInvalidArgument, "", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var in store.CreateAPIKeyInput
			st := createStore(&in)
			resp, err := newClient(t, st).CreateAPIKey(t.Context(), &pb.CreateAPIKeyRequest{Name: "k", Role: tc.role})
			assertCode(t, err, tc.want)
			if tc.want != 0 {
				if tc.wantMsg != "" && !strings.Contains(err.Error(), tc.wantMsg) {
					t.Errorf("error %q does not say how to mint an admin key (%q)", err, tc.wantMsg)
				}
				if st.CallCount("CreateAPIKey") != 0 {
					t.Error("a refused role reached the store")
				}
				return
			}
			if in.Role != tc.wantRole || resp.GetApiKey().GetRole() != tc.role {
				t.Errorf("stored role %q, response role %v; want %q, %v", in.Role, resp.GetApiKey().GetRole(), tc.wantRole, tc.role)
			}
		})
	}
}

func TestCreateAPIKey_Validation(t *testing.T) {
	t.Parallel()
	proxy := pb.APIKeyRole_API_KEY_ROLE_PROXY
	tests := []struct {
		name string
		req  *pb.CreateAPIKeyRequest
		want connect.Code
	}{
		{"empty name", &pb.CreateAPIKeyRequest{Role: proxy}, connect.CodeInvalidArgument},
		{"name too long", &pb.CreateAPIKeyRequest{Name: strings.Repeat("n", 513), Role: proxy}, connect.CodeInvalidArgument},
		{"name at the limit", &pb.CreateAPIKeyRequest{Name: strings.Repeat("n", 512), Role: proxy}, 0},
		{"expiry in the past", &pb.CreateAPIKeyRequest{Name: "k", Role: proxy, ExpiresAt: timestamppb.New(time.Now().Add(-time.Minute))}, connect.CodeInvalidArgument},
		{"expiry now", &pb.CreateAPIKeyRequest{Name: "k", Role: proxy, ExpiresAt: timestamppb.Now()}, connect.CodeInvalidArgument},
		{"expiry in the future", &pb.CreateAPIKeyRequest{Name: "k", Role: proxy, ExpiresAt: timestamppb.New(time.Now().Add(time.Hour))}, 0},
		{"job without a name", &pb.CreateAPIKeyRequest{Name: "k", Role: proxy, Scope: &pb.CreateAPIKeyRequest_Job{Job: &sharedv1.JobRef{Namespace: "prod"}}}, connect.CodeInvalidArgument},
		{"unknown job", &pb.CreateAPIKeyRequest{Name: "k", Role: proxy, Scope: &pb.CreateAPIKeyRequest_Job{Job: &sharedv1.JobRef{Namespace: "prod", Name: "nope"}}}, connect.CodeNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var in store.CreateAPIKeyInput
			st := createStore(&in)
			_, err := newClient(t, st).CreateAPIKey(t.Context(), tc.req)
			assertCode(t, err, tc.want)
			if tc.want != 0 && st.CallCount("CreateAPIKey") != 0 {
				t.Error("an invalid request reached CreateAPIKey")
			}
		})
	}
}

func TestCreateAPIKey_Mints(t *testing.T) {
	t.Parallel()
	expires := time.Now().Add(24 * time.Hour).Truncate(time.Second)
	var in store.CreateAPIKeyInput
	st := createStore(&in)
	resp, err := newClient(t, st).CreateAPIKey(t.Context(), &pb.CreateAPIKeyRequest{
		Name: "rangerjob/uid/proxy", Role: pb.APIKeyRole_API_KEY_ROLE_PROXY,
		Scope: &pb.CreateAPIKeyRequest_Job{Job: &sharedv1.JobRef{Namespace: "prod", Name: "kv"}}, ExpiresAt: timestamppb.New(expires),
	})
	if err != nil {
		t.Fatal(err)
	}
	if in.JobID != "job-1" || in.Name != "rangerjob/uid/proxy" || !in.ExpiresAt.Equal(expires) {
		t.Errorf("store input = %+v", in)
	}
	// The default test principal is a token whose subject is test-user.
	if in.CreatedBy != "jwt:test-user" {
		t.Errorf("CreatedBy = %q, want jwt:test-user", in.CreatedBy)
	}
	k := resp.GetApiKey()
	if resp.GetKey() != "fk_secret-value" || k.GetPrefix() != "abcd1234" || k.GetJobId() != "job-1" ||
		k.GetJob().GetNamespace() != "prod" || k.GetJob().GetName() != "kv" ||
		!k.GetExpiresAt().AsTime().Equal(expires) || k.GetCreatedBy() != "jwt:test-user" || k.GetRevokedAt() != nil {
		t.Errorf("response = %v", resp)
	}
}

func TestCreateAPIKey_CreatedByAPIKey(t *testing.T) {
	t.Parallel()
	var in store.CreateAPIKeyInput
	_, err := newClient(t, createStore(&in), withAdminKey("operator", "abcd1234")).CreateAPIKey(t.Context(),
		&pb.CreateAPIKeyRequest{Name: "k", Role: pb.APIKeyRole_API_KEY_ROLE_ROUTING})
	if err != nil {
		t.Fatal(err)
	}
	if in.CreatedBy != "apikey:operator/abcd1234" {
		t.Errorf("CreatedBy = %q, want apikey:operator/abcd1234", in.CreatedBy)
	}
}

func TestCreateAPIKey_StoreErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		err  error
		want connect.Code
	}{
		{"job vanished", store.ErrNotFound, connect.CodeNotFound},
		{"invalid", store.ErrInvalid, connect.CodeInvalidArgument},
		{"storage failure", errors.New("connection refused"), connect.CodeInternal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var in store.CreateAPIKeyInput
			st := createStore(&in)
			st.CreateAPIKeyFunc = func(context.Context, store.CreateAPIKeyInput) (store.CreatedAPIKey, error) {
				return store.CreatedAPIKey{}, tc.err
			}
			_, err := newClient(t, st).CreateAPIKey(t.Context(), &pb.CreateAPIKeyRequest{Name: "k", Role: pb.APIKeyRole_API_KEY_ROLE_PROXY})
			assertCode(t, err, tc.want)
			if strings.Contains(err.Error(), "connection refused") {
				t.Errorf("a storage error leaked to the client: %v", err)
			}
		})
	}
}

// TestCreateAPIKey_ByJobID (M3): a key is scoped by the job's id, which must
// exist: a job deleted and recreated under its name has a new id.
func TestCreateAPIKey_ByJobID(t *testing.T) {
	t.Parallel()
	proxy := pb.APIKeyRole_API_KEY_ROLE_PROXY
	t.Run("existing id", func(t *testing.T) {
		t.Parallel()
		var in store.CreateAPIKeyInput
		st := createStore(&in)
		resp, err := newClient(t, st).CreateAPIKey(t.Context(), &pb.CreateAPIKeyRequest{
			Name: "k", Role: proxy, Scope: &pb.CreateAPIKeyRequest_JobId{JobId: "job-1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if in.JobID != "job-1" || resp.GetApiKey().GetJobId() != "job-1" {
			t.Errorf("store input = %+v, response %v", in, resp.GetApiKey())
		}
		if st.CallCount("ResolveJob") != 0 {
			t.Error("a job_id was resolved by name")
		}
	})
	t.Run("unknown id is NotFound", func(t *testing.T) {
		t.Parallel()
		var in store.CreateAPIKeyInput
		st := createStore(&in)
		st.CreateAPIKeyFunc = func(_ context.Context, in store.CreateAPIKeyInput) (store.CreatedAPIKey, error) {
			if in.JobID == "job-1" {
				return store.CreatedAPIKey{APIKey: store.APIKey{JobID: "job-1"}, Key: "fk_x"}, nil
			}
			return store.CreatedAPIKey{}, store.ErrNotFound
		}
		_, err := newClient(t, st).CreateAPIKey(t.Context(), &pb.CreateAPIKeyRequest{
			Name: "k", Role: proxy, Scope: &pb.CreateAPIKeyRequest_JobId{JobId: "job-gone"},
		})
		assertCode(t, err, connect.CodeNotFound)
	})
	t.Run("an empty id is refused by validation", func(t *testing.T) {
		t.Parallel()
		var in store.CreateAPIKeyInput
		st := createStore(&in)
		_, err := newClient(t, st).CreateAPIKey(t.Context(), &pb.CreateAPIKeyRequest{
			Name: "k", Role: proxy, Scope: &pb.CreateAPIKeyRequest_JobId{JobId: ""},
		})
		assertCode(t, err, connect.CodeInvalidArgument)
	})
}
