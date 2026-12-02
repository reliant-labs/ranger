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

// helmServer renders the chart without extproc and returns helm's combined
// output and error.
func helmServer(t *testing.T, args ...string) ([]byte, error) {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	base := []string{"template", "t", "..", "--namespace", "prod", "--set", "database.existingSecret=db"}
	return exec.CommandContext(context.Background(), "helm", append(base, args...)...).CombinedOutput()
}

func mustHelmServer(t *testing.T, args ...string) []byte {
	t.Helper()
	out, err := helmServer(t, args...)
	if err != nil {
		t.Fatalf("helm template %v: %v\n%s", args, err, out)
	}
	return out
}

func serverPodSpec(t *testing.T, rendered []byte) map[string]any {
	t.Helper()
	for _, d := range docs(t, rendered, "Deployment") {
		if md, _ := d["metadata"].(map[string]any); md["name"] == "t-ranger" {
			return d["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		}
	}
	t.Fatal("no server Deployment rendered")
	return nil
}

func serverEnv(t *testing.T, rendered []byte) map[string]string {
	t.Helper()
	env := serverPodSpec(t, rendered)["containers"].([]any)[0].(map[string]any)["env"].([]any)
	have := map[string]string{}
	for _, e := range env {
		m := e.(map[string]any)
		v, _ := m["value"].(string)
		have[m["name"].(string)] = v
	}
	return have
}

// namespaced returns the names of the documents of kind, keyed by namespace.
func namespaced(t *testing.T, rendered []byte, kind string) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	for _, d := range docs(t, rendered, kind) {
		md := d["metadata"].(map[string]any)
		out[md["namespace"].(string)] = d
	}
	return out
}

func checkEndpointSlicesRule(t *testing.T, doc map[string]any) {
	t.Helper()
	rules := doc["rules"].([]any)
	if len(rules) != 1 {
		t.Fatalf("rules = %v, want only the EndpointSlices rule", rules)
	}
	r := rules[0].(map[string]any)
	if got := toStrings(r["apiGroups"]); strings.Join(got, ",") != "discovery.k8s.io" {
		t.Fatalf("apiGroups = %v", got)
	}
	if got := toStrings(r["resources"]); strings.Join(got, ",") != "endpointslices" {
		t.Fatalf("resources = %v", got)
	}
	if got := toStrings(r["verbs"]); strings.Join(got, ",") != "get,list,watch" {
		t.Fatalf("verbs = %v", got)
	}
}

func toStrings(v any) []string {
	var out []string
	for _, e := range v.([]any) {
		out = append(out, e.(string))
	}
	return out
}

func TestKubernetesMembershipDisabled(t *testing.T) {
	out := mustHelmServer(t)
	for _, kind := range []string{"ServiceAccount", "Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding"} {
		if got := docs(t, out, kind); len(got) != 0 {
			t.Errorf("%d %s rendered with kubernetesMembership disabled", len(got), kind)
		}
	}
	spec := serverPodSpec(t, out)
	if spec["automountServiceAccountToken"] != false {
		t.Errorf("automountServiceAccountToken = %v, want false", spec["automountServiceAccountToken"])
	}
	if _, ok := spec["serviceAccountName"]; ok {
		t.Errorf("serviceAccountName = %v, want unset", spec["serviceAccountName"])
	}
	if _, ok := serverEnv(t, out)["RANGER_KUBERNETES_NAMESPACES"]; ok {
		t.Error("RANGER_KUBERNETES_NAMESPACES is set with kubernetesMembership disabled")
	}
}

func checkMembershipPod(t *testing.T, out []byte, wantNamespaces string) {
	t.Helper()
	spec := serverPodSpec(t, out)
	if spec["serviceAccountName"] != "t-ranger" || spec["automountServiceAccountToken"] != true {
		t.Errorf("serviceAccountName=%v automount=%v, want t-ranger and true",
			spec["serviceAccountName"], spec["automountServiceAccountToken"])
	}
	if got := serverEnv(t, out)["RANGER_KUBERNETES_NAMESPACES"]; got != wantNamespaces {
		t.Errorf("RANGER_KUBERNETES_NAMESPACES = %q, want %q", got, wantNamespaces)
	}
	sas := docs(t, out, "ServiceAccount")
	if len(sas) != 1 || sas[0]["metadata"].(map[string]any)["name"] != "t-ranger" {
		t.Errorf("ServiceAccounts = %v, want one named t-ranger", sas)
	}
}

func TestKubernetesMembershipDefaultNamespace(t *testing.T) {
	out := mustHelmServer(t, "--set", "kubernetesMembership.enabled=true")
	checkMembershipPod(t, out, "prod")
	roles := namespaced(t, out, "Role")
	if len(roles) != 1 || roles["prod"] == nil {
		t.Fatalf("Roles = %v, want one in the release namespace", roles)
	}
	checkEndpointSlicesRule(t, roles["prod"])
	if b := namespaced(t, out, "RoleBinding"); len(b) != 1 || b["prod"] == nil {
		t.Fatalf("RoleBindings = %v, want one in the release namespace", b)
	}
	if len(docs(t, out, "ClusterRole"))+len(docs(t, out, "ClusterRoleBinding")) != 0 {
		t.Error("cluster-scoped RBAC rendered without clusterWide")
	}
}

func TestKubernetesMembershipNamespaces(t *testing.T) {
	out := mustHelmServer(t, "--set", "kubernetesMembership.enabled=true",
		"--set", "kubernetesMembership.namespaces={shop,payments}")
	checkMembershipPod(t, out, "shop,payments")
	roles, bindings := namespaced(t, out, "Role"), namespaced(t, out, "RoleBinding")
	if len(roles) != 2 || len(bindings) != 2 {
		t.Fatalf("Roles = %d, RoleBindings = %d, want 2 each", len(roles), len(bindings))
	}
	for _, ns := range []string{"shop", "payments"} {
		if roles[ns] == nil || bindings[ns] == nil {
			t.Fatalf("no Role/RoleBinding in %s", ns)
		}
		checkEndpointSlicesRule(t, roles[ns])
		subjects := bindings[ns]["subjects"].([]any)
		sub := subjects[0].(map[string]any)
		if len(subjects) != 1 || sub["kind"] != "ServiceAccount" || sub["name"] != "t-ranger" || sub["namespace"] != "prod" {
			t.Errorf("RoleBinding in %s subjects = %v, want the release's ServiceAccount in prod", ns, subjects)
		}
		if ref := bindings[ns]["roleRef"].(map[string]any); ref["kind"] != "Role" || ref["name"] != "t-ranger" {
			t.Errorf("RoleBinding in %s roleRef = %v", ns, ref)
		}
	}
}

func TestKubernetesMembershipClusterWide(t *testing.T) {
	out := mustHelmServer(t, "--set", "kubernetesMembership.enabled=true", "--set", "kubernetesMembership.clusterWide=true")
	checkMembershipPod(t, out, "*")
	if len(docs(t, out, "Role"))+len(docs(t, out, "RoleBinding")) != 0 {
		t.Error("namespaced RBAC rendered with clusterWide")
	}
	roles, bindings := docs(t, out, "ClusterRole"), docs(t, out, "ClusterRoleBinding")
	if len(roles) != 1 || len(bindings) != 1 {
		t.Fatalf("ClusterRoles = %d, ClusterRoleBindings = %d, want 1 each", len(roles), len(bindings))
	}
	checkEndpointSlicesRule(t, roles[0])
	name := roles[0]["metadata"].(map[string]any)["name"]
	if name != "prod:t-ranger" || bindings[0]["metadata"].(map[string]any)["name"] != name {
		t.Errorf("cluster-scoped names = %v / %v, want prod:t-ranger for both", name, bindings[0]["metadata"].(map[string]any)["name"])
	}
	if ref := bindings[0]["roleRef"].(map[string]any); ref["kind"] != "ClusterRole" || ref["name"] != name {
		t.Errorf("ClusterRoleBinding roleRef = %v", ref)
	}
	sub := bindings[0]["subjects"].([]any)[0].(map[string]any)
	if sub["name"] != "t-ranger" || sub["namespace"] != "prod" {
		t.Errorf("ClusterRoleBinding subject = %v", sub)
	}
}

func TestKubernetesMembershipRejections(t *testing.T) {
	enable := []string{"--set", "kubernetesMembership.enabled=true"}
	cases := map[string]struct {
		args []string
		want string
	}{
		"extraEnv override": {
			[]string{"--set-json", `extraEnv=[{"name":"RANGER_KUBERNETES_NAMESPACES","value":"*"}]`},
			"extraEnv must not override RANGER_KUBERNETES_NAMESPACES",
		},
		"invalid namespace": {
			[]string{"--set", "kubernetesMembership.namespaces={Not_Valid}"},
			"not a valid namespace name",
		},
		"namespaces with clusterWide": {
			[]string{"--set", "kubernetesMembership.namespaces={shop}", "--set", "kubernetesMembership.clusterWide=true"},
			"mutually exclusive",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			out, err := helmServer(t, append(append([]string{}, enable...), tc.args...)...)
			if err == nil {
				t.Fatalf("rendered, want an error containing %q", tc.want)
			}
			if !strings.Contains(string(out), tc.want) {
				t.Fatalf("error = %s, want it to contain %q", out, tc.want)
			}
		})
	}

	// Disabled, the setting is inert: an extraEnv of the same name is the operator's.
	mustHelmServer(t, "--set-json", `extraEnv=[{"name":"RANGER_KUBERNETES_NAMESPACES","value":"*"}]`)
}
