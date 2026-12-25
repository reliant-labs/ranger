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
	if got := toStrings(r["verbs"]); strings.Join(got, ",") != "list,watch" {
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

// helmOperator renders the chart with the operator enabled (and without
// extproc) and returns helm's combined output and error.
func helmOperator(t *testing.T, args ...string) ([]byte, error) {
	t.Helper()
	return helmServer(t, append([]string{"--set", "operator.enabled=true",
		"--set", "operator.apiKey.existingSecret=op-key"}, args...)...)
}

func mustHelmOperator(t *testing.T, args ...string) []byte {
	t.Helper()
	out, err := helmOperator(t, args...)
	if err != nil {
		t.Fatalf("helm template %v: %v\n%s", args, err, out)
	}
	return out
}

// named returns the documents of kind whose metadata.name is name, keyed by
// namespace ("" when the manifest names none: cluster-scoped kinds and the
// objects of the release namespace, which helm template leaves implicit).
func named(t *testing.T, rendered []byte, kind, name string) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	for _, d := range docs(t, rendered, kind) {
		md := d["metadata"].(map[string]any)
		if md["name"] != name {
			continue
		}
		ns, _ := md["namespace"].(string)
		out[ns] = d
	}
	return out
}

type rule struct{ groups, resources, names, verbs string }

func rulesOf(t *testing.T, doc map[string]any) []rule {
	t.Helper()
	var out []rule
	for _, r := range doc["rules"].([]any) {
		m := r.(map[string]any)
		rl := rule{
			groups:    strings.Join(toStrings(m["apiGroups"]), ","),
			resources: strings.Join(toStrings(m["resources"]), ","),
			verbs:     strings.Join(toStrings(m["verbs"]), ","),
		}
		if m["resourceNames"] != nil {
			rl.names = strings.Join(toStrings(m["resourceNames"]), ",")
		}
		out = append(out, rl)
	}
	return out
}

// operatorRules is exactly docs/design/operator.md Decision 7 for the watched
// namespaces; a verb added here needs a design change.
var operatorRules = []rule{
	{groups: "ranger.reliantlabs.io", resources: "rangerjobs", verbs: "get,list,watch,update,patch"},
	{groups: "ranger.reliantlabs.io", resources: "rangerjobs/status", verbs: "get,update,patch"},
	{groups: "ranger.reliantlabs.io", resources: "rangerjobs/finalizers", verbs: "update"},
	{groups: "", resources: "secrets", verbs: "get,list,watch,create,update,delete"},
	{groups: "", resources: "events", verbs: "create,patch"},
}

func checkRules(t *testing.T, where string, got, want []rule) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: rules = %+v, want %+v", where, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s: rule %d = %+v, want %+v", where, i, got[i], want[i])
		}
	}
}

func checkLeaseRBAC(t *testing.T, out []byte, leaseName string) {
	t.Helper()
	roles := named(t, out, "Role", "t-ranger-operator-lease")
	if len(roles) != 1 || roles["prod"] == nil {
		t.Fatalf("lease Roles = %v, want one in the release namespace", roles)
	}
	checkRules(t, "lease Role", rulesOf(t, roles["prod"]), []rule{
		{groups: "coordination.k8s.io", resources: "leases", verbs: "create"},
		{groups: "coordination.k8s.io", resources: "leases", names: leaseName, verbs: "get,update"},
	})
	b := named(t, out, "RoleBinding", "t-ranger-operator-lease")["prod"]
	if b == nil {
		t.Fatal("no lease RoleBinding in the release namespace")
	}
	if ref := b["roleRef"].(map[string]any); ref["kind"] != "Role" || ref["name"] != "t-ranger-operator-lease" {
		t.Errorf("lease RoleBinding roleRef = %v", ref)
	}
}

func operatorDeployment(t *testing.T, rendered []byte) map[string]any {
	t.Helper()
	d := named(t, rendered, "Deployment", "t-ranger-operator")["prod"]
	if d == nil {
		t.Fatal("no operator Deployment rendered")
	}
	return d
}

func operatorContainer(t *testing.T, rendered []byte) map[string]any {
	t.Helper()
	spec := operatorDeployment(t, rendered)["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	return spec["containers"].([]any)[0].(map[string]any)
}

// operatorEnv returns the container env: literal values by name, and the
// valueFrom of the others.
func operatorEnv(t *testing.T, rendered []byte) (map[string]string, map[string]map[string]any) {
	t.Helper()
	vals, from := map[string]string{}, map[string]map[string]any{}
	for _, e := range operatorContainer(t, rendered)["env"].([]any) {
		m := e.(map[string]any)
		name := m["name"].(string)
		if vf, ok := m["valueFrom"].(map[string]any); ok {
			from[name] = vf
			continue
		}
		vals[name], _ = m["value"].(string)
	}
	return vals, from
}

func TestOperatorDisabledRendersNothing(t *testing.T) {
	out := mustHelmServer(t)
	if strings.Contains(string(out), "ranger-operator") || strings.Contains(string(out), "ranger.reliantlabs.io") {
		t.Fatalf("operator objects rendered while operator.enabled is false:\n%s", out)
	}
	// Inert when disabled: no required value is demanded.
	mustHelmServer(t, "--set", "operator.replicaCount=3", "--set", "operator.namespaces={Not_Valid}")
}

func TestOperatorDefault(t *testing.T) {
	out := mustHelmOperator(t)

	sa := named(t, out, "ServiceAccount", "t-ranger-operator")["prod"]
	if sa == nil {
		t.Fatal("no operator ServiceAccount")
	}
	if got := operatorDeployment(t, out)["spec"].(map[string]any)["replicas"]; got != float64(2) {
		t.Errorf("replicas = %v, want 2 (leader election makes it highly available)", got)
	}
	podSpec := operatorDeployment(t, out)["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	if podSpec["serviceAccountName"] != "t-ranger-operator" || podSpec["automountServiceAccountToken"] != true {
		t.Errorf("pod does not run as the operator ServiceAccount with its token: %v", podSpec)
	}
	if sc := podSpec["securityContext"].(map[string]any); sc["runAsNonRoot"] != true {
		t.Errorf("pod securityContext = %v", sc)
	}
	c := operatorContainer(t, out)
	if sc := c["securityContext"].(map[string]any); sc["allowPrivilegeEscalation"] != false || sc["readOnlyRootFilesystem"] != true {
		t.Errorf("container securityContext = %v", sc)
	}
	if args := toStrings(c["args"]); strings.Join(args, " ") != "operator" {
		t.Errorf("args = %v, want [operator]", args)
	}
	if p := c["readinessProbe"].(map[string]any)["httpGet"].(map[string]any); p["path"] != "/readyz" || p["port"] != "admin" {
		t.Errorf("readinessProbe = %v", p)
	}
	if p := c["livenessProbe"].(map[string]any)["httpGet"].(map[string]any); p["path"] != "/healthz" || p["port"] != "admin" {
		t.Errorf("livenessProbe = %v", p)
	}

	vals, from := operatorEnv(t, out)
	want := map[string]string{
		"RANGER_URL":                                   "http://t-ranger:8080",
		"RANGER_OPERATOR_NAMESPACES":                   "prod",
		"RANGER_OPERATOR_LEADER_ELECT":                 "true",
		"RANGER_OPERATOR_LEASE_NAME":                   "t-ranger-operator",
		"RANGER_OPERATOR_RESYNC_INTERVAL":              "30s",
		"RANGER_OPERATOR_WORKERS":                      "4",
		"RANGER_OPERATOR_ADMIN_ADDR":                   ":9005",
		"RANGER_OPERATOR_ALLOW_JOB_NAMESPACE_OVERRIDE": "false",
	}
	for k, v := range want {
		if vals[k] != v {
			t.Errorf("env %s = %q, want %q", k, vals[k], v)
		}
	}
	for _, k := range []string{"RANGER_OPERATOR_ADVERTISE_URL", "RANGER_OPERATOR_OTLP_ENDPOINT"} {
		if _, ok := vals[k]; ok {
			t.Errorf("env %s set although its value is empty", k)
		}
	}
	key := from["RANGER_API_KEY"]["secretKeyRef"].(map[string]any)
	if key["name"] != "op-key" || key["key"] != "RANGER_API_KEY" {
		t.Errorf("RANGER_API_KEY secretKeyRef = %v", key)
	}
	for name, path := range map[string]string{"POD_NAMESPACE": "metadata.namespace", "POD_NAME": "metadata.name"} {
		if got := from[name]["fieldRef"].(map[string]any)["fieldPath"]; got != path {
			t.Errorf("%s fieldPath = %v, want %s", name, got, path)
		}
	}

	roles := named(t, out, "Role", "t-ranger-operator")
	if len(roles) != 1 || roles["prod"] == nil {
		t.Fatalf("Roles = %v, want one in the release namespace", roles)
	}
	checkRules(t, "Role", rulesOf(t, roles["prod"]), operatorRules)
	b := named(t, out, "RoleBinding", "t-ranger-operator")
	if len(b) != 1 || b["prod"] == nil {
		t.Fatalf("RoleBindings = %v, want one in the release namespace", b)
	}
	sub := b["prod"]["subjects"].([]any)[0].(map[string]any)
	if sub["kind"] != "ServiceAccount" || sub["name"] != "t-ranger-operator" || sub["namespace"] != "prod" {
		t.Errorf("RoleBinding subject = %v", sub)
	}
	checkLeaseRBAC(t, out, "t-ranger-operator")
	if len(docs(t, out, "ClusterRole"))+len(docs(t, out, "ClusterRoleBinding")) != 0 {
		t.Error("cluster-scoped RBAC rendered without clusterWide")
	}
	if pdb := named(t, out, "PodDisruptionBudget", "t-ranger-operator")["prod"]; pdb == nil {
		t.Error("no PodDisruptionBudget with two replicas")
	}
	// The server keeps its read-only footprint: nothing the operator needs leaks into it.
	if got := serverPodSpec(t, out)["automountServiceAccountToken"]; got == true {
		t.Errorf("server mounts a ServiceAccount token because the operator is enabled")
	}
}

func TestOperatorValues(t *testing.T) {
	out := mustHelmOperator(t,
		"--set", "operator.rangerURL=https://ranger.example.com",
		"--set", "operator.advertiseURL=http://ranger.ranger.svc:8080",
		"--set", "operator.apiKey.secretKey=KEY",
		"--set", "operator.leaseName=custom-lease",
		"--set", "operator.resyncInterval=5s",
		"--set", "operator.workers=8",
		"--set", "operator.allowJobNamespaceOverride=true",
		"--set", "operator.logLevel=debug",
		"--set", "operator.otlpEndpoint=otel:4317",
		"--set", "operator.replicaCount=1",
		"--set-json", `operator.extraEnv=[{"name":"GOMAXPROCS","value":"2"}]`)
	vals, from := operatorEnv(t, out)
	want := map[string]string{
		"RANGER_URL":                                   "https://ranger.example.com",
		"RANGER_OPERATOR_ADVERTISE_URL":                "http://ranger.ranger.svc:8080",
		"RANGER_OPERATOR_LEASE_NAME":                   "custom-lease",
		"RANGER_OPERATOR_RESYNC_INTERVAL":              "5s",
		"RANGER_OPERATOR_WORKERS":                      "8",
		"RANGER_OPERATOR_ALLOW_JOB_NAMESPACE_OVERRIDE": "true",
		"RANGER_OPERATOR_LOG_LEVEL":                    "debug",
		"RANGER_OPERATOR_OTLP_ENDPOINT":                "otel:4317",
		"GOMAXPROCS":                                   "2",
	}
	for k, v := range want {
		if vals[k] != v {
			t.Errorf("env %s = %q, want %q", k, vals[k], v)
		}
	}
	if key := from["RANGER_API_KEY"]["secretKeyRef"].(map[string]any); key["key"] != "KEY" {
		t.Errorf("RANGER_API_KEY secretKeyRef = %v", key)
	}
	checkLeaseRBAC(t, out, "custom-lease")
	if pdb := named(t, out, "PodDisruptionBudget", "t-ranger-operator"); len(pdb) != 0 {
		t.Error("a PodDisruptionBudget with one replica would block every drain")
	}
}

func TestOperatorNamespaces(t *testing.T) {
	out := mustHelmOperator(t, "--set", "operator.namespaces={shop,payments,shop}")
	vals, _ := operatorEnv(t, out)
	if vals["RANGER_OPERATOR_NAMESPACES"] != "shop,payments" {
		t.Fatalf("RANGER_OPERATOR_NAMESPACES = %q", vals["RANGER_OPERATOR_NAMESPACES"])
	}
	roles, bindings := named(t, out, "Role", "t-ranger-operator"), named(t, out, "RoleBinding", "t-ranger-operator")
	if len(roles) != 2 || len(bindings) != 2 {
		t.Fatalf("Roles = %d, RoleBindings = %d, want 2 each", len(roles), len(bindings))
	}
	for _, ns := range []string{"shop", "payments"} {
		if roles[ns] == nil || bindings[ns] == nil {
			t.Fatalf("no Role/RoleBinding in %s", ns)
		}
		checkRules(t, "Role in "+ns, rulesOf(t, roles[ns]), operatorRules)
		sub := bindings[ns]["subjects"].([]any)[0].(map[string]any)
		if sub["name"] != "t-ranger-operator" || sub["namespace"] != "prod" {
			t.Errorf("RoleBinding in %s subject = %v, want the operator's ServiceAccount in prod", ns, sub)
		}
		if ref := bindings[ns]["roleRef"].(map[string]any); ref["kind"] != "Role" || ref["name"] != "t-ranger-operator" {
			t.Errorf("RoleBinding in %s roleRef = %v", ns, ref)
		}
	}
	// The Lease stays in the release namespace however many are watched.
	checkLeaseRBAC(t, out, "t-ranger-operator")
}

func TestOperatorClusterWide(t *testing.T) {
	out := mustHelmOperator(t, "--set", "operator.clusterWide=true")
	vals, _ := operatorEnv(t, out)
	if vals["RANGER_OPERATOR_NAMESPACES"] != "*" {
		t.Fatalf("RANGER_OPERATOR_NAMESPACES = %q, want *", vals["RANGER_OPERATOR_NAMESPACES"])
	}
	if got := named(t, out, "Role", "t-ranger-operator"); len(got) != 0 {
		t.Errorf("namespaced Role rendered with clusterWide: %v", got)
	}
	roles := named(t, out, "ClusterRole", "prod:t-ranger-operator")
	bindings := named(t, out, "ClusterRoleBinding", "prod:t-ranger-operator")
	if len(roles) != 1 || len(bindings) != 1 {
		t.Fatalf("ClusterRoles = %d, ClusterRoleBindings = %d, want 1 each", len(roles), len(bindings))
	}
	checkRules(t, "ClusterRole", rulesOf(t, roles[""]), operatorRules)
	if ref := bindings[""]["roleRef"].(map[string]any); ref["kind"] != "ClusterRole" || ref["name"] != "prod:t-ranger-operator" {
		t.Errorf("ClusterRoleBinding roleRef = %v", ref)
	}
	sub := bindings[""]["subjects"].([]any)[0].(map[string]any)
	if sub["name"] != "t-ranger-operator" || sub["namespace"] != "prod" {
		t.Errorf("ClusterRoleBinding subject = %v", sub)
	}
	// Leases are still namespaced: never cluster-wide.
	checkLeaseRBAC(t, out, "t-ranger-operator")
}

func TestOperatorNoLeaderElection(t *testing.T) {
	out := mustHelmOperator(t, "--set", "operator.leaderElect=false", "--set", "operator.replicaCount=1")
	vals, _ := operatorEnv(t, out)
	if vals["RANGER_OPERATOR_LEADER_ELECT"] != "false" {
		t.Errorf("RANGER_OPERATOR_LEADER_ELECT = %q", vals["RANGER_OPERATOR_LEADER_ELECT"])
	}
	if got := named(t, out, "Role", "t-ranger-operator-lease"); len(got) != 0 {
		t.Errorf("lease Role rendered without leader election: %v", got)
	}
}

func TestOperatorRejections(t *testing.T) {
	cases := map[string]struct {
		args []string
		want string
	}{
		"no api key": {
			[]string{"--set", "operator.apiKey.existingSecret="},
			"operator.apiKey.existingSecret is required",
		},
		"namespaces with clusterWide": {
			[]string{"--set", "operator.namespaces={shop}", "--set", "operator.clusterWide=true"},
			"mutually exclusive",
		},
		"invalid namespace": {
			[]string{"--set", "operator.namespaces={Not_Valid}"},
			"not a valid namespace name",
		},
		"extraEnv override": {
			[]string{"--set-json", `operator.extraEnv=[{"name":"RANGER_OPERATOR_NAMESPACES","value":"*"}]`},
			"operator.extraEnv must not override RANGER_OPERATOR_NAMESPACES",
		},
		"replicas without leader election": {
			[]string{"--set", "operator.leaderElect=false"},
			"requires operator.leaderElect",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			// Not helmOperator: the "no api key" case must clear the secret it sets.
			args := append([]string{"--set", "operator.enabled=true", "--set", "operator.apiKey.existingSecret=op-key"}, tc.args...)
			out, err := helmServer(t, args...)
			if err == nil {
				t.Fatalf("rendered, want an error containing %q", tc.want)
			}
			if !strings.Contains(string(out), tc.want) {
				t.Fatalf("error = %s, want it to contain %q", out, tc.want)
			}
		})
	}
}

// TestRangerJobCRD checks the CRD that ships in crds/: it must parse, name the
// resource the operator's RBAC grants, and be a namespaced v1alpha1 resource
// with a status subresource (the operator writes status through it).
func TestRangerJobCRD(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "crds", "rangerjobs.ranger.reliantlabs.io.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var crd map[string]any
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatalf("the CRD does not parse: %v", err)
	}
	if crd["kind"] != "CustomResourceDefinition" || crd["apiVersion"] != "apiextensions.k8s.io/v1" {
		t.Fatalf("kind/apiVersion = %v/%v", crd["kind"], crd["apiVersion"])
	}
	if name := crd["metadata"].(map[string]any)["name"]; name != "rangerjobs.ranger.reliantlabs.io" {
		t.Fatalf("name = %v, want rangerjobs.ranger.reliantlabs.io (plural.group)", name)
	}
	spec := crd["spec"].(map[string]any)
	if spec["group"] != "ranger.reliantlabs.io" || spec["scope"] != "Namespaced" {
		t.Errorf("group/scope = %v/%v", spec["group"], spec["scope"])
	}
	if plural := spec["names"].(map[string]any)["plural"]; plural != "rangerjobs" {
		t.Errorf("plural = %v, but the operator's Role grants rangerjobs", plural)
	}
	versions := spec["versions"].([]any)
	if len(versions) != 1 {
		t.Fatalf("versions = %d, want 1", len(versions))
	}
	v := versions[0].(map[string]any)
	if v["name"] != "v1alpha1" || v["served"] != true || v["storage"] != true {
		t.Errorf("version = %v", v)
	}
	if _, ok := v["subresources"].(map[string]any)["status"]; !ok {
		t.Error("no status subresource: the operator's rangerjobs/status rule would be useless")
	}
	// helm treats crds/ specially: it is never rendered, so templates must not carry it.
	if strings.Contains(string(mustHelmServer(t, "--set", "operator.enabled=true", "--set", "operator.apiKey.existingSecret=k")), "CustomResourceDefinition") {
		t.Error("the CRD is rendered from templates/: helm would delete it on uninstall")
	}
}

func operatorStrategy(t *testing.T, rendered []byte) map[string]any {
	t.Helper()
	return operatorDeployment(t, rendered)["spec"].(map[string]any)["strategy"].(map[string]any)
}

// TestOperatorInstance is M4: the instance defaults to the release name (so
// two releases never share a finalizer by accident), can be set, and claims
// unassigned RangerJobs unless told not to.
func TestOperatorInstance(t *testing.T) {
	vals, _ := operatorEnv(t, mustHelmOperator(t))
	if vals["RANGER_OPERATOR_INSTANCE"] != "t" {
		t.Errorf("RANGER_OPERATOR_INSTANCE = %q, want the release name t", vals["RANGER_OPERATOR_INSTANCE"])
	}
	if vals["RANGER_OPERATOR_CLAIM_UNASSIGNED"] != "true" {
		t.Errorf("RANGER_OPERATOR_CLAIM_UNASSIGNED = %q, want true", vals["RANGER_OPERATOR_CLAIM_UNASSIGNED"])
	}
	vals, _ = operatorEnv(t, mustHelmOperator(t, "--set", "operator.instance=team-a", "--set", "operator.claimUnassigned=false"))
	if vals["RANGER_OPERATOR_INSTANCE"] != "team-a" || vals["RANGER_OPERATOR_CLAIM_UNASSIGNED"] != "false" {
		t.Errorf("instance = %q claim = %q", vals["RANGER_OPERATOR_INSTANCE"], vals["RANGER_OPERATOR_CLAIM_UNASSIGNED"])
	}
}

func TestOperatorInstanceRejections(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"not a DNS label": {[]string{"--set", "operator.instance=Team_A"}, "operator.instance"},
		"too long":        {[]string{"--set", "operator.instance=" + strings.Repeat("a", 41)}, "40 characters"},
	} {
		t.Run(name, func(t *testing.T) {
			args := append([]string{"--set", "operator.enabled=true", "--set", "operator.apiKey.existingSecret=op-key"}, tc.args...)
			out, err := helmServer(t, args...)
			if err == nil || !strings.Contains(string(out), tc.want) {
				t.Fatalf("err = %v, out = %s; want a failure mentioning %q", err, out, tc.want)
			}
		})
	}
}

// TestOperatorPolicy is L9: the policy defaults reach the operator as env, and
// every knob is settable.
func TestOperatorPolicy(t *testing.T) {
	vals, _ := operatorEnv(t, mustHelmOperator(t))
	for k, v := range map[string]string{
		"RANGER_OPERATOR_POLICY_LOAD_SOURCES":           "rangelet,router,none",
		"RANGER_OPERATOR_POLICY_MAX_REPLICAS":           "4",
		"RANGER_OPERATOR_POLICY_MIN_REBALANCE_INTERVAL": "10s",
		"RANGER_OPERATOR_POLICY_MIN_TASK_TTL":           "5s",
	} {
		if vals[k] != v {
			t.Errorf("default %s = %q, want %q", k, vals[k], v)
		}
	}
	vals, _ = operatorEnv(t, mustHelmOperator(t,
		"--set", "operator.policy.loadSources={none,prometheus}",
		"--set", "operator.policy.maxReplicas=8",
		"--set", "operator.policy.minRebalanceInterval=1m",
		"--set", "operator.policy.minTaskTTL=30s"))
	for k, v := range map[string]string{
		"RANGER_OPERATOR_POLICY_LOAD_SOURCES":           "none,prometheus",
		"RANGER_OPERATOR_POLICY_MAX_REPLICAS":           "8",
		"RANGER_OPERATOR_POLICY_MIN_REBALANCE_INTERVAL": "1m",
		"RANGER_OPERATOR_POLICY_MIN_TASK_TTL":           "30s",
	} {
		if vals[k] != v {
			t.Errorf("%s = %q, want %q", k, vals[k], v)
		}
	}
	for name, args := range map[string][]string{
		"no load sources":   {"--set", "operator.policy.loadSources={}"},
		"zero max replicas": {"--set", "operator.policy.maxReplicas=0"},
	} {
		out, err := helmServer(t, append([]string{"--set", "operator.enabled=true", "--set", "operator.apiKey.existingSecret=op-key"}, args...)...)
		if err == nil || !strings.Contains(string(out), "operator.policy") {
			t.Errorf("%s: err = %v, out = %s; want a failure mentioning operator.policy", name, err, out)
		}
	}
}

// TestOperatorStrategy is L6: Recreate without leader election, so a rollout
// never runs two operators; RollingUpdate (surge, never unavailable) with it.
func TestOperatorStrategy(t *testing.T) {
	st := operatorStrategy(t, mustHelmOperator(t))
	if st["type"] != "RollingUpdate" {
		t.Errorf("strategy with leader election = %v, want RollingUpdate", st)
	}
	st = operatorStrategy(t, mustHelmOperator(t, "--set", "operator.leaderElect=false", "--set", "operator.replicaCount=1"))
	if st["type"] != "Recreate" {
		t.Errorf("strategy without leader election = %v, want Recreate", st)
	}
	if _, ok := st["rollingUpdate"]; ok {
		t.Errorf("Recreate must not carry rollingUpdate parameters: %v", st)
	}
}

// The bootstrap admin key reaches the server only as a reference to the Secret,
// and only when one is named.
func TestBootstrapAdminKey(t *testing.T) {
	base := []string{"template", "t", "..", "--set", "database.existingSecret=db"}
	render := func(args ...string) string {
		t.Helper()
		if _, err := exec.LookPath("helm"); err != nil {
			t.Skip("helm is not installed")
		}
		out, err := exec.CommandContext(context.Background(), "helm", append(base, args...)...).CombinedOutput()
		if err != nil {
			return "ERROR " + string(out)
		}
		return string(out)
	}

	if out := render(); strings.Contains(out, "BOOTSTRAP") {
		t.Errorf("off by default, rendered:\n%s", out)
	}
	// Values kept from a chart without the setting.
	if out := render("--set", "bootstrapAdminKey=null"); strings.HasPrefix(out, "ERROR") || strings.Contains(out, "BOOTSTRAP") {
		t.Errorf("without the map:\n%s", out)
	}

	var env []any
	for _, d := range docs(t, []byte(render("--set", "bootstrapAdminKey.existingSecret=boot", "--set", "bootstrapAdminKey.secretKey=admin")), "Deployment") {
		spec := d["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		env = spec["containers"].([]any)[0].(map[string]any)["env"].([]any)
	}
	got := map[string]string{}
	for _, e := range env {
		b, err := yaml.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		got[e.(map[string]any)["name"].(string)] = string(b)
	}
	for name, want := range map[string]string{
		"RANGER_BOOTSTRAP_ADMIN_KEY":        "secretKeyRef:\n    key: admin\n    name: boot",
		"RANGER_BOOTSTRAP_ADMIN_KEY_SOURCE": "value: Secret boot, key admin",
	} {
		if !strings.Contains(got[name], want) {
			t.Errorf("%s = %q, want %q", name, got[name], want)
		}
	}

	out := render("--set", "bootstrapAdminKey.existingSecret=boot",
		"--set", "extraEnv[0].name=RANGER_BOOTSTRAP_ADMIN_KEY", "--set", "extraEnv[0].value=x")
	if !strings.Contains(out, "extraEnv must not override RANGER_BOOTSTRAP_ADMIN_KEY") {
		t.Errorf("extraEnv overrode the Secret reference:\n%s", out)
	}
}
