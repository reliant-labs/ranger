package k8s_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/reliant-labs/forge/pkg/testkit"

	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/membership/k8s"
)

// TestNew covers the constructor the server composes: off unless
// ranger.kubernetes_namespaces is set, and loud when it is set but no
// Kubernetes API is configured.
func TestNew(t *testing.T) {
	cfg := func(namespaces, kubeconfig string) *config.RangerConfig {
		c := config.DefaultsRangerConfig()
		c.KubernetesNamespaces, c.Kubeconfig = namespaces, kubeconfig
		return c
	}
	svc, err := k8s.New(k8s.Deps{Logger: testkit.DiscardLogger(), Config: cfg("", "")})
	if err != nil || svc != nil {
		t.Fatalf("disabled: %v, %v; want no source and no error", svc, err)
	}
	if _, err := k8s.New(k8s.Deps{Logger: testkit.DiscardLogger(), Config: cfg("Not_A_Namespace", "")}); err == nil {
		t.Fatal("an invalid allowlist was accepted")
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "") // not in a cluster
	t.Setenv("KUBECONFIG", "")
	if _, err := k8s.New(k8s.Deps{Logger: testkit.DiscardLogger(), Config: cfg("shop", "")}); err == nil {
		t.Fatal("enabled with no Kubernetes API configuration: want an error at startup")
	}
	if _, err := k8s.New(k8s.Deps{Logger: testkit.DiscardLogger(), Config: cfg("shop", filepath.Join(t.TempDir(), "missing"))}); err == nil {
		t.Fatal("a missing kubeconfig was accepted")
	}

	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kubeconfig, []byte(`apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "https://127.0.0.1:1"}}]
users: [{name: u, user: {token: t}}]
contexts: [{name: c, context: {cluster: c, user: u}}]
current-context: c
`), 0o600); err != nil {
		t.Fatal(err)
	}
	svc, err = k8s.New(k8s.Deps{Logger: testkit.DiscardLogger(), Config: cfg("shop", kubeconfig)})
	if err != nil || svc == nil {
		t.Fatalf("enabled: %v, %v", svc, err)
	}
	if n := svc.Watching(); n != 0 {
		t.Fatalf("a new source watches %d Services, want none until a job subscribes", n)
	}
}
