package keyspace_test

import (
	"encoding/hex"
	"testing"

	"google.golang.org/protobuf/proto"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// These payloads were encoded against the pre-rename protobuf definitions.
// Assignments and load reports are stored as protobuf bytes in Postgres.
func TestPreRenameRangeWirePayloads(t *testing.T) {
	decode := func(encoded string, msg proto.Message) {
		t.Helper()
		payload, err := hex.DecodeString(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if err := proto.Unmarshal(payload, msg); err != nil {
			t.Fatal(err)
		}
	}

	var wire sharedv1.Assignment
	decode("0a066c6567616379120a0a0470726f6412026b7618032a030a01612a030a01623a042002280242100a020064120201011a02000122020002", &wire)
	a, err := keyspace.FromProto(&wire)
	if err != nil {
		t.Fatal(err)
	}
	if a.JobID != "legacy" || a.Generation != 3 || a.Stats.RangeCount != 2 || len(a.Ranges) != 2 {
		t.Fatalf("assignment did not decode from old schema: %+v", a)
	}
	if interval := a.Range(1); interval != (keyspace.Range{Start: 100, End: keyspace.Size}) {
		t.Fatalf("range bounds = %v", interval)
	}
	if replicas := a.Lookup(100); len(replicas) != 1 || replicas[0] != (keyspace.Replica{Task: "b", Since: 1}) {
		t.Fatalf("replicas = %+v", replicas)
	}

	var report sharedv1.LoadReport
	decode("080312060880c2aff0051a0608bcc2aff005221808641080808080808080808001190000000000c04140205a", &report)
	ranges := report.GetRanges()
	if report.GetGeneration() != 3 || len(ranges) != 1 || ranges[0].GetStart() != 100 ||
		ranges[0].GetEnd() != keyspace.Size || ranges[0].GetLoad() != 35.5 || ranges[0].GetSamples() != 90 {
		t.Fatalf("load report did not decode from old schema: %v", &report)
	}
}
