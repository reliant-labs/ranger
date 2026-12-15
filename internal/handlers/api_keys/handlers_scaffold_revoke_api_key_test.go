// yours: scaffolded once, never touched again — forge will not overwrite this file.
// Rename it freely once it holds real tests (e.g. to rpc_revoke_api_key_test.go, beside the handler), or delete it:
// .forge/scaffolded/ records that forge wrote it, so forge never writes it again, even if RevokeAPIKey is re-stubbed.
// ONE RPC PER FILE, no package-level identifiers, so two RPCs' owners never collide; CRUD RPCs are
// tested in handlers_crud_test.go.
// TestRevokeAPIKey_Generated: rows for `tdd.RunRPCCasesV2`. The scaffold row is SELF-DESTRUCTING: it matches only
// forge's stub sentinel (not a bare CodeUnimplemented), so it fails once you implement RevokeAPIKey —
// replace it then with Check / WantErr rows. Depth: `forge skill load testing/patterns`.
package api_keys_test

import (
	"testing"

	"github.com/reliant-labs/forge/pkg/tdd"

	pb "github.com/reliant-labs/ranger/gen/services/apikeys/v1"

	api_keys "github.com/reliant-labs/ranger/internal/handlers/api_keys"
)

// TestRevokeAPIKey_Generated runs the canonical scaffold rows for RevokeAPIKey.
// Add more rows by appending tdd.RPCCaseV2 entries — never write a new
// Test<X> function for what is really a new row in this table.
func TestRevokeAPIKey_Generated(t *testing.T) {
	t.Parallel()

	// api_keys.NewTestAPIKeys (helpers_gen_test.go) returns the
	// api_keys *Service wired with stubbed dependencies. Override one
	// with api_keys.WithAPIKeysDeps(...), or per-row via Case.Setup.
	svc := api_keys.NewTestAPIKeys(t)

	tdd.RunRPCCasesV2(t, []tdd.RPCCaseV2[pb.RevokeAPIKeyRequest, pb.RevokeAPIKeyResponse]{
		{
			Name: "unimplemented_scaffold", // delete this row once you implement RevokeAPIKey; it only asserts nobody has
			Req:  &pb.RevokeAPIKeyRequest{},
			Ctx:  api_keys.AuthedContext(t), // authenticated test claims (UserID "test-user", role "admin")
			// replace with Check: func(t *testing.T, resp *pb.RevokeAPIKeyResponse) {...}, or WantErr: connect.CodeInvalidArgument
			WantScaffoldStub: true,
		},
	}, svc.RevokeAPIKey)
}
