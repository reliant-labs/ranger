package k8s

import (
	"os/exec"
	"strings"
	"testing"
)

// TestPublicPackagesStayFreeOfClientGo enforces design Decision 7: client-go
// is linked into the server binary only. The public SDK packages (pkg/...)
// must never depend on any k8s.io module, and this package must not pull in
// client-go's typed clients (their scheme links all of k8s.io/api), the
// Clientset or the generated informers.
func TestPublicPackagesStayFreeOfClientGo(t *testing.T) {
	if testing.Short() {
		t.Skip("runs go list over the module")
	}
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain not on PATH")
	}
	list := func(args ...string) []string {
		t.Helper()
		out, err := exec.CommandContext(t.Context(), "go", append([]string{"list", "-deps"}, args...)...).Output()
		if err != nil {
			t.Fatalf("go list -deps %v: %v", args, err)
		}
		return strings.Fields(string(out))
	}
	for _, dep := range list("github.com/reliant-labs/ranger/pkg/...") {
		if strings.HasPrefix(dep, "k8s.io/") {
			t.Errorf("pkg/... depends on %s; the public SDK must not link client-go", dep)
		}
	}
	for _, dep := range list(".") {
		if strings.HasPrefix(dep, "k8s.io/client-go/kubernetes") || strings.HasPrefix(dep, "k8s.io/client-go/informers") {
			t.Errorf("internal/membership/k8s links %s, whose scheme carries every built-in API group; read EndpointSlices through client.go's narrow client", dep)
		}
	}
}
