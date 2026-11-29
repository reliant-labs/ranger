// Package tests renders the Helm chart with `helm template` and checks what
// it produces. Skipped when helm is not installed.
package tests

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	"github.com/reliant-labs/ranger/internal/extproc"
)

const routesYAML = `jobs:
  - name: default/kv
routes:
  - name: kv
    job: default/kv
    key:
      - header: x-session-id
      - path_segment: 1
`

func helmTemplate(t *testing.T, args ...string) []byte {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	base := []string{"template", "t", "..", "--set", "database.existingSecret=db",
		"--set", "extproc.enabled=true", "--set", "extproc.apiKey.existingSecret=key"}
	out, err := exec.CommandContext(context.Background(), "helm", append(base, args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template %v: %v\n%s", args, err, out)
	}
	return out
}

// docs splits a rendered stream into documents of the given kind.
func docs(t *testing.T, rendered []byte, kind string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, d := range bytes.Split(rendered, []byte("\n---")) {
		var m map[string]any
		if err := yaml.Unmarshal(d, &m); err != nil {
			t.Fatalf("rendered YAML does not parse: %v\n%s", err, d)
		}
		if m["kind"] == kind {
			out = append(out, m)
		}
	}
	return out
}

func extprocObject(t *testing.T, rendered []byte, kind string) map[string]any {
	t.Helper()
	for _, d := range docs(t, rendered, kind) {
		if md, _ := d["metadata"].(map[string]any); md["name"] == "t-ranger-extproc" {
			return d
		}
	}
	t.Fatalf("no extproc %s rendered", kind)
	return nil
}

func checksum(t *testing.T, rendered []byte) string {
	t.Helper()
	dep := extprocObject(t, rendered, "Deployment")
	tmpl := dep["spec"].(map[string]any)["template"].(map[string]any)
	return tmpl["metadata"].(map[string]any)["annotations"].(map[string]any)["checksum/routes"].(string)
}

// TestRoutesForms renders extproc.routes given as a file (--set-file, a
// string) and as a map (--set-json), and requires both ConfigMaps to hold a
// route table ranger extproc accepts.
func TestRoutesForms(t *testing.T) {
	file := filepath.Join(t.TempDir(), "routes.yaml")
	if err := os.WriteFile(file, []byte(routesYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	forms := map[string][]string{
		"set-file": {"--set-file", "extproc.routes=" + file},
		"set-json": {"--set-json", `extproc.routes={"jobs":[{"name":"default/kv"}],"routes":[{"name":"kv","job":"default/kv","key":[{"header":"x-session-id"},{"path_segment":1}]}]}`},
	}
	sums := map[string]string{}
	for name, args := range forms {
		t.Run(name, func(t *testing.T) {
			out := helmTemplate(t, args...)
			cm := extprocObject(t, out, "ConfigMap")
			routes, _ := cm["data"].(map[string]any)["routes.yaml"].(string)
			if strings.HasPrefix(strings.TrimSpace(routes), "|") {
				t.Fatalf("routes.yaml is a literal block scalar, not a route table:\n%s", routes)
			}
			f, err := extproc.ParseFile([]byte(routes))
			if err != nil {
				t.Fatalf("rendered routes.yaml is not a valid route table: %v\n%s", err, routes)
			}
			if len(f.Routes) != 1 || f.Routes[0].Name != "kv" || len(f.Routes[0].Key) != 2 {
				t.Fatalf("rendered route table = %+v", f)
			}
			sums[name] = checksum(t, out)
		})
	}
	if sums["set-file"] == "" || sums["set-json"] == "" {
		t.Fatalf("missing checksum annotation: %v", sums)
	}
}

func TestChecksumFollowsRoutes(t *testing.T) {
	a := helmTemplate(t, "--set-json", `extproc.routes={"jobs":[{"name":"a"}],"routes":[{"name":"r","job":"a","key":[{"query":"k"}]}]}`)
	b := helmTemplate(t, "--set-json", `extproc.routes={"jobs":[{"name":"b"}],"routes":[{"name":"r","job":"b","key":[{"query":"k"}]}]}`)
	if checksum(t, a) == checksum(t, b) {
		t.Fatal("the checksum annotation does not change with the route table, so pods would not roll")
	}
}

func TestNetworkPolicyAndTLS(t *testing.T) {
	out := helmTemplate(t, "--set-json", `extproc.routes={"jobs":[{"name":"a"}],"routes":[{"name":"r","job":"a","key":[{"query":"k"}]}]}`,
		"--set", "extproc.networkPolicy.enabled=true",
		"--set-json", `extproc.networkPolicy.grpcFrom=[{"podSelector":{"matchLabels":{"app":"envoy"}}}]`,
		"--set", "extproc.tls.existingSecret=extproc-tls", "--set", "extproc.tls.clientCASecret=envoy-ca")
	np := extprocObject(t, out, "NetworkPolicy")
	ingress := np["spec"].(map[string]any)["ingress"].([]any)
	if len(ingress) != 1 {
		t.Fatalf("ingress rules = %v, want only the gRPC rule", ingress)
	}
	dep := extprocObject(t, out, "Deployment")
	env := dep["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["env"].([]any)
	have := map[string]string{}
	for _, e := range env {
		m := e.(map[string]any)
		v, _ := m["value"].(string)
		have[m["name"].(string)] = v
	}
	if have["RANGER_EXTPROC_TLS_CERT"] == "" || have["RANGER_EXTPROC_TLS_CLIENT_CA"] != "/etc/ranger/client-ca/ca.crt" {
		t.Fatalf("TLS env not rendered: %v", have)
	}

	if _, err := exec.CommandContext(context.Background(), "helm", "template", "t", "..",
		"--set", "database.existingSecret=db", "--set", "extproc.enabled=true", "--set", "extproc.apiKey.existingSecret=key",
		"--set-json", `extproc.routes={"jobs":[{"name":"a"}],"routes":[{"name":"r","job":"a","key":[{"query":"k"}]}]}`,
		"--set", "extproc.networkPolicy.enabled=true").CombinedOutput(); err == nil {
		t.Fatal("a NetworkPolicy without grpcFrom rendered; it would admit no Envoy")
	}
}
