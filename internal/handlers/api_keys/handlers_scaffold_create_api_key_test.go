// yours: scaffolded once, never touched again — forge will not overwrite this file.
// Rename it freely once it holds real tests (e.g. to rpc_create_api_key_test.go, beside the handler), or delete it:
// .forge/scaffolded/ records that forge wrote it, so forge never writes it again, even if CreateAPIKey is re-stubbed.
// ONE RPC PER FILE, no package-level identifiers, so two RPCs' owners never collide; CRUD RPCs are
// tested in handlers_crud_test.go.
// TestCreateAPIKey_Generated: rows for `tdd.RunRPCCasesV2`. The scaffold row is SELF-DESTRUCTING: it matches only
// forge's stub sentinel (not a bare CodeUnimplemented), so it fails once you implement CreateAPIKey —
// replace it then with Check / WantErr rows. Depth: `forge skill load testing/patterns`.
package api_keys_test

import (
	"testing"

	"github.com/reliant-labs/forge/pkg/tdd"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"

	api_keys "github.com/reliant-labs/ranger/internal/handlers/api_keys"
)

// TestCreateAPIKey_Generated runs the canonical scaffold rows for CreateAPIKey.
// Add more rows by appending tdd.RPCCaseV2 entries — never write a new
// Test<X> function for what is really a new row in this table.
func TestCreateAPIKey_Generated(t *testing.T) {
	t.Parallel()

	// api_keys.NewTestAPIKeys (helpers_gen_test.go) returns the
	// api_keys *Service wired with stubbed dependencies. Override one
	// with api_keys.WithAPIKeysDeps(...), or per-row via Case.Setup.
	svc := api_keys.NewTestAPIKeys(t)

	tdd.RunRPCCasesV2(t, []tdd.RPCCaseV2[pb.CreateAPIKeyRequest, pb.CreateAPIKeyResponse]{
		{
			Name: "unimplemented_scaffold", // delete this row once you implement CreateAPIKey; it only asserts nobody has
			Req:  &pb.CreateAPIKeyRequest{},
			Ctx:  api_keys.AuthedContext(t), // authenticated test claims (UserID "test-user", role "admin")
			// replace with Check: func(t *testing.T, resp *pb.CreateAPIKeyResponse) {...}, or WantErr: connect.CodeInvalidArgument
			WantScaffoldStub: true,
		},
	}, svc.CreateAPIKey)
}
