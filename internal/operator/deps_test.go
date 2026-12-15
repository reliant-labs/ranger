package operator

import (
	"os/exec"
	"strings"
	"testing"
)

// forbiddenDeps are the client-go and controller-runtime packages that link
// the whole built-in API scheme (every k8s.io/api group, tens of megabytes)
// into the binary, and what to use instead. A prefix match, so subpackages
// are caught too.
var forbiddenDeps = []struct{ prefix, instead string }{
	{"k8s.io/client-go/kubernetes", "the dynamic client (client.go)"},
	{"k8s.io/client-go/informers", "cache.SharedIndexInformer over cache.ListWatch (controller.go)"},
	{"k8s.io/client-go/dynamic/dynamicinformer", "cache.SharedIndexInformer over cache.ListWatch (controller.go): the factory imports the typed informers"},
	{"k8s.io/client-go/tools/leaderelection", "the dynamic-client Lease elector (leader.go)"},
	{"k8s.io/client-go/tools/events", "tools/record with the dynamic event sink (events.go)"},
	{"sigs.k8s.io/controller-runtime", "client-go's rest, dynamic, tools/cache and util/workqueue"},
}

// TestOperatorDepsStayNarrow enforces design Decision 8: client-go enters the
// binary through internal/operator and cmd/ranger only, never the public SDK
// (pkg/...), and the operator links none of the packages that register the
// built-in scheme. Without this a single convenient import (a typed
// Clientset, controller-runtime) adds ~20 MB to every `ranger` image and
// nothing fails.
func TestOperatorDepsStayNarrow(t *testing.T) {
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
		if strings.HasPrefix(dep, "k8s.io/") || strings.HasPrefix(dep, "sigs.k8s.io/") {
			t.Errorf("pkg/... depends on %s; the public SDK must not link Kubernetes client libraries", dep)
		}
	}
	// The binary itself is checked too: the operator's own packages could be
	// clean while another command in cmd/ranger imports the typed clientset,
	// and the image carries every command (design L8).
	for _, pkg := range []string{"internal/operator/...", "cmd/ranger"} {
		for _, dep := range list("github.com/reliant-labs/ranger/" + pkg) {
			for _, f := range forbiddenDeps {
				if dep == f.prefix || strings.HasPrefix(dep, f.prefix+"/") {
					t.Errorf("%s links %s, which registers the built-in API scheme; use %s", pkg, dep, f.instead)
				}
			}
		}
	}
}
