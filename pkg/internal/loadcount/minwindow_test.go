package loadcount_test

import (
	"testing"

	"github.com/reliant-labs/ranger/internal/loadreport"
	"github.com/reliant-labs/ranger/pkg/internal/loadcount"
)

// The client's floor must not be below the one the server enforces, or its
// reports would be refused.
func TestMinWindowMatchesTheServersFloor(t *testing.T) {
	if loadcount.MinWindow < loadreport.MinWindow {
		t.Errorf("client MinWindow %v is below the server's %v", loadcount.MinWindow, loadreport.MinWindow)
	}
}
