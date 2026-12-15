package api_keys_test

import (
	"context"
	"testing"

	connect "connectrpc.com/connect/v2"

	"github.com/reliant-labs/forge/pkg/auth"
	"github.com/reliant-labs/forge/pkg/svcerr"
	"github.com/reliant-labs/forge/pkg/testkit"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	api_keys "github.com/reliant-labs/ranger/internal/handlers/api_keys"
)

// keyPrincipal is a caller authenticated by an API key of the given role.
func keyPrincipal(role, name, prefix string) testkit.ClaimsOption {
	return testkit.WithClaims(auth.Claims{
		Role: role, Roles: []string{role}, UserID: "apikey:" + prefix,
		Raw:        map[string]any{"key_name": name},
		Credential: auth.APIKeyCredential(prefix),
	})
}

// callers are every caller the admin-only matrix runs; want is the code each
// gets from every RPC of the service.
var callers = []struct {
	name string
	opts []api_keys.TestOption
	want connect.Code
}{
	{"admin key", []api_keys.TestOption{api_keys.WithPrincipal(keyPrincipal("admin", "operator", "abcd1234"))}, 0},
	{"token with admin role", nil, 0},
	{"dataplane key", []api_keys.TestOption{api_keys.WithPrincipal(keyPrincipal("dataplane", "d", "dddd1111"))}, connect.CodePermissionDenied},
	{"routing key", []api_keys.TestOption{api_keys.WithPrincipal(keyPrincipal("routing", "r", "rrrr1111"))}, connect.CodePermissionDenied},
	{"proxy key", []api_keys.TestOption{api_keys.WithPrincipal(keyPrincipal("proxy", "p", "pppp1111"))}, connect.CodePermissionDenied},
	{"token without admin role", []api_keys.TestOption{api_keys.WithPrincipal(testkit.WithRoles("viewer"))}, connect.CodePermissionDenied},
	{"anonymous", []api_keys.TestOption{api_keys.WithoutPrincipal()}, connect.CodeUnauthenticated},
}

func assertCode(t *testing.T, err error, want connect.Code) {
	t.Helper()
	if want == 0 {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}
	if err == nil {
		t.Fatalf("got nil error, want %v", want)
	}
	if got := svcerr.CodeV2(err); got != want {
		t.Fatalf("code = %v, want %v (err: %v)", got, want, err)
	}
}

type client interface {
	CreateAPIKey(context.Context, *pb.CreateAPIKeyRequest) (*pb.CreateAPIKeyResponse, error)
	ListAPIKeys(context.Context, *pb.ListAPIKeysRequest) (*pb.ListAPIKeysResponse, error)
	RevokeAPIKey(context.Context, *pb.RevokeAPIKeyRequest) (*pb.RevokeAPIKeyResponse, error)
}

// newClient serves the service over HTTP with st behind it and request
// validation on, as production has it.
func newClient(t *testing.T, st api_keys.KeyStore, opts ...api_keys.TestOption) client {
	t.Helper()
	opts = append([]api_keys.TestOption{
		api_keys.WithAPIKeysDeps(api_keys.Deps{Store: st}),
		api_keys.WithRequestValidation(),
	}, opts...)
	_, c := api_keys.NewTestAPIKeysServer(t, opts...)
	return c
}

// withAdminKey makes the caller an admin API key with the given name and
// lookup prefix.
func withAdminKey(name, prefix string) api_keys.TestOption {
	return api_keys.WithPrincipal(keyPrincipal("admin", name, prefix))
}
