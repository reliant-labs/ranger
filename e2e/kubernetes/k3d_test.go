//go:build e2e

// Package kubernetes_test runs the kubernetes membership source end to end on
// a disposable k3d cluster: scripts/test-k8s-membership-k3d.sh installs Ranger
// from the Helm chart with kubernetesMembership enabled, runs the unmodified
// examples/envoy backend as a Deployment behind a Service, and asserts that
// pods become tasks, a deleted pod drains and leaves in seconds, and a
// scale-up joins. TestOperatorOnK3d does the same for the RangerJob operator
// (scripts/test-operator-k3d.sh).
//
// It needs Docker, k3d, kubectl and Helm, and takes several minutes (it
// builds two images), so it runs only when asked:
//
//	RANGER_E2E_K3D=1 go test -tags e2e -timeout 20m ./e2e/kubernetes/...
package kubernetes_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestKubernetesMembershipOnK3d(t *testing.T) {
	runK3dScript(t, "test-k8s-membership-k3d.sh")
}

// TestOperatorOnK3d runs scripts/test-operator-k3d.sh: the chart with the
// operator enabled, a RangerJob over the examples/envoy backend, and
// assertions on the job, its credential Secrets, drift reverts, admission,
// rotation and deletion (docs/design/operator.md).
func TestOperatorOnK3d(t *testing.T) {
	runK3dScript(t, "test-operator-k3d.sh")
}

// TestIstioOnK3d runs scripts/test-istio-k3d.sh: Istio 1.32 with an
// unmodified backend in the mesh, and Ranger routing by key in the clients'
// sidecars, the ingress gateway and an InferencePool (docs/design/istio.md).
func TestIstioOnK3d(t *testing.T) {
	runK3dScript(t, "test-istio-k3d.sh")
}

func runK3dScript(t *testing.T, name string) {
	t.Helper()
	if os.Getenv("RANGER_E2E_K3D") == "" {
		t.Skip("set RANGER_E2E_K3D=1 to run the k3d end-to-end test (needs docker, k3d, kubectl, helm)")
	}
	for _, tool := range []string{"docker", "k3d", "kubectl", "helm"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Fatalf("RANGER_E2E_K3D is set but %s is not on PATH", tool)
		}
	}
	script, err := filepath.Abs(filepath.Join("..", "..", "scripts", name))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", script)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	// SIGTERM, not SIGKILL, on timeout: the script deletes its cluster.
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = time.Minute
	if err := cmd.Run(); err != nil {
		t.Fatalf("%s: %v", script, err)
	}
}
