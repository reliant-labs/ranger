package tests

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	extprocfilterv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/ext_proc/v3"
	hcmv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/network/http_connection_manager/v3"
	overridehostv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/load_balancing_policies/override_host/v3"
	_ "github.com/envoyproxy/go-control-plane/envoy/extensions/load_balancing_policies/round_robin/v3" // the fallback policy's type, for protojson
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/reliant-labs/ranger/internal/extproc"
)

// istioValues is a release with extproc, kubernetes membership and one Istio
// target routed by its clients in two namespaces and by the ingress gateway.
const istioValues = `
database: {existingSecret: db}
extproc:
  enabled: true
  apiKey: {existingSecret: key}
  routes:
    jobs: [{name: default/cart}]
    routes: [{name: cart, job: default/cart, key: [{header: x-cart-key}]}]
istio:
  enabled: true
  targets:
    - name: cart
      service: cart
      namespace: shop
      port: 80
      sidecars: {namespaces: [shop, web]}
      gateways:
        - namespace: istio-system
          selector: {istio: ingressgateway}
          virtualHosts: ["cart.example.com:80", "cart.example.org:80"]
`

// helmIstio renders the chart from istioValues plus args, returning helm's
// output and error.
func helmIstio(t *testing.T, values string, args ...string) ([]byte, error) {
	t.Helper()
	return helmIstioRelease(t, "t", values, args...)
}

func helmIstioRelease(t *testing.T, release, values string, args ...string) ([]byte, error) {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	f := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(f, []byte(values), 0o600); err != nil {
		t.Fatal(err)
	}
	return exec.CommandContext(context.Background(), "helm", append([]string{"template", release, "..", "-f", f}, args...)...).CombinedOutput()
}

func mustHelmIstio(t *testing.T, values string, args ...string) []byte {
	t.Helper()
	out, err := helmIstio(t, values, args...)
	if err != nil {
		t.Fatalf("helm template %v: %v\n%s", args, err, out)
	}
	return out
}

// envoyFilters returns the rendered EnvoyFilters by "<namespace>/<name>".
func envoyFilters(t *testing.T, rendered []byte) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	for _, d := range docs(t, rendered, "EnvoyFilter") {
		md := d["metadata"].(map[string]any)
		out[md["namespace"].(string)+"/"+md["name"].(string)] = d
	}
	return out
}

// patches returns an EnvoyFilter's config patches by applyTo (VIRTUAL_HOST
// may repeat).
func patches(t *testing.T, ef map[string]any) map[string][]map[string]any {
	t.Helper()
	out := map[string][]map[string]any{}
	for _, p := range ef["spec"].(map[string]any)["configPatches"].([]any) {
		m := p.(map[string]any)
		out[m["applyTo"].(string)] = append(out[m["applyTo"].(string)], m)
	}
	return out
}

func at(m map[string]any, path ...string) any {
	var v any = m
	for _, k := range path {
		mm, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		v = mm[k]
	}
	return v
}

// decode reads a patch value as the Envoy proto Istio will build from it, so
// a misspelled field or a wrong type fails here and not at apply time. A
// complete message (not a MERGE fragment) is also held to the proto's
// validation rules.
func decode(t *testing.T, value any, msg proto.Message, complete bool) {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := protojson.Unmarshal(b, msg); err != nil {
		t.Fatalf("patch value is not a valid %T: %v\n%s", msg, err, b)
	}
	if v, ok := msg.(interface{ ValidateAll() error }); ok && complete {
		if err := v.ValidateAll(); err != nil {
			t.Fatalf("%T fails validation: %v", msg, err)
		}
	}
}

// checkPatches verifies one EnvoyFilter's three patches as Envoy protos.
func checkPatches(t *testing.T, ef map[string]any, context string, listenerPort any, vhosts []string, wantCluster, wantAuthority string) {
	t.Helper()
	ps := patches(t, ef)
	if len(ps["HTTP_FILTER"]) != 1 || len(ps["CLUSTER"]) != 1 || len(ps["VIRTUAL_HOST"]) != len(vhosts) {
		t.Fatalf("patches = %v, want one HTTP_FILTER, one CLUSTER and a VIRTUAL_HOST per %v", ps, vhosts)
	}
	for _, list := range ps {
		for _, p := range list {
			if got := at(p, "match", "context"); got != context {
				t.Errorf("%s patch context = %v, want %s", p["applyTo"], got, context)
			}
		}
	}

	// 1. The ext_proc filter: disabled, before the router, on Istio's
	// mTLS cluster for extproc's Service, failing open, keeping envoy.lb.
	hf := ps["HTTP_FILTER"][0]
	if got := at(hf, "match", "listener", "portNumber"); got != listenerPort {
		t.Errorf("listener portNumber = %v, want %v", got, listenerPort)
	}
	if at(hf, "match", "listener", "filterChain", "filter", "subFilter", "name") != "envoy.filters.http.router" || at(hf, "patch", "operation") != "INSERT_BEFORE" {
		t.Errorf("the filter is not inserted before the router: %v", hf)
	}
	var filter hcmv3.HttpFilter
	decode(t, at(hf, "patch", "value"), &filter, true)
	if filter.GetName() != "ranger.ext_proc.t.cart" || !filter.GetDisabled() {
		t.Errorf("filter %q disabled=%v, want ranger.ext_proc.t.cart disabled by default", filter.GetName(), filter.GetDisabled())
	}
	var ep extprocfilterv3.ExternalProcessor
	if err := filter.GetTypedConfig().UnmarshalTo(&ep); err != nil {
		t.Fatal(err)
	}
	if g := ep.GetGrpcService().GetEnvoyGrpc(); g.GetClusterName() != wantCluster || g.GetAuthority() != wantAuthority {
		t.Errorf("grpc_service = %v, want cluster %s, authority %s", g, wantCluster, wantAuthority)
	}
	if !ep.GetFailureModeAllow() || ep.GetMessageTimeout().AsDuration().Milliseconds() != 200 {
		t.Errorf("failure_mode_allow=%v message_timeout=%v, want fail open in 200ms", ep.GetFailureModeAllow(), ep.GetMessageTimeout())
	}
	pm := ep.GetProcessingMode()
	if pm.GetRequestHeaderMode() != extprocfilterv3.ProcessingMode_SEND || pm.GetResponseHeaderMode() != extprocfilterv3.ProcessingMode_SKIP || pm.GetRequestBodyMode() != extprocfilterv3.ProcessingMode_NONE {
		t.Errorf("processing_mode = %v, want request headers only", pm)
	}
	if !slices.Equal(ep.GetMetadataOptions().GetReceivingNamespaces().GetUntyped(), []string{extproc.LBNamespace}) {
		t.Errorf("receiving namespaces = %v, want [%s]: without it Envoy drops the destination", ep.GetMetadataOptions(), extproc.LBNamespace)
	}

	// 2. Each virtual host enables the filter, names the route, and strips
	// a client's destination header.
	var got []string
	for _, p := range ps["VIRTUAL_HOST"] {
		got = append(got, at(p, "match", "routeConfiguration", "vhost", "name").(string))
		if at(p, "patch", "operation") != "MERGE" {
			t.Errorf("virtual host patch operation = %v, want MERGE", at(p, "patch", "operation"))
		}
		var vh routev3.VirtualHost
		decode(t, at(p, "patch", "value"), &vh, false)
		if !slices.Equal(vh.GetRequestHeadersToRemove(), []string{extproc.DestinationHeader}) {
			t.Errorf("request_headers_to_remove = %v, want [%s]", vh.GetRequestHeadersToRemove(), extproc.DestinationHeader)
		}
		var per extprocfilterv3.ExtProcPerRoute
		if err := vh.GetTypedPerFilterConfig()["ranger.ext_proc.t.cart"].UnmarshalTo(&per); err != nil {
			t.Fatalf("no ExtProcPerRoute for the filter: %v", err)
		}
		if err := per.ValidateAll(); err != nil {
			t.Fatal(err)
		}
		md := per.GetOverrides().GetGrpcInitialMetadata()
		if len(md) != 1 || md[0].GetKey() != extproc.RouteMetadata || md[0].GetValue() != "cart" {
			t.Errorf("grpc_initial_metadata = %v, want %s: cart", md, extproc.RouteMetadata)
		}
	}
	if !slices.Equal(got, vhosts) {
		t.Errorf("virtual hosts = %v, want %v", got, vhosts)
	}

	// 3. The target's cluster: OverrideHost on the metadata only.
	cp := ps["CLUSTER"][0]
	if at(cp, "match", "cluster", "service") != "cart.shop.svc.cluster.local" || at(cp, "match", "cluster", "portNumber") != float64(80) {
		t.Errorf("cluster match = %v, want cart.shop.svc.cluster.local:80", at(cp, "match", "cluster"))
	}
	// Replace any list already there: OverrideHost must be the first policy.
	if op := at(cp, "patch", "operation"); op != "MERGE_AND_REPLACE_LIST" {
		t.Errorf("cluster patch operation = %v, want MERGE_AND_REPLACE_LIST", op)
	}
	var c clusterv3.Cluster
	decode(t, at(cp, "patch", "value"), &c, false)
	pols := c.GetLoadBalancingPolicy().GetPolicies()
	if len(pols) != 1 || pols[0].GetTypedExtensionConfig().GetName() != "envoy.load_balancing_policies.override_host" {
		t.Fatalf("load_balancing_policy = %v, want OverrideHost", c.GetLoadBalancingPolicy())
	}
	var oh overridehostv3.OverrideHost
	if err := pols[0].GetTypedExtensionConfig().GetTypedConfig().UnmarshalTo(&oh); err != nil {
		t.Fatal(err)
	}
	if err := c.GetLoadBalancingPolicy().ValidateAll(); err != nil {
		t.Fatal(err)
	}
	if err := oh.ValidateAll(); err != nil {
		t.Fatal(err)
	}
	srcs := oh.GetOverrideHostSources()
	if len(srcs) != 1 || srcs[0].GetHeader() != "" || srcs[0].GetMetadata().GetKey() != extproc.LBNamespace ||
		len(srcs[0].GetMetadata().GetPath()) != 1 || srcs[0].GetMetadata().GetPath()[0].GetKey() != extproc.DestinationHeader {
		t.Errorf("override_host_sources = %v, want only the %s metadata (a header would let clients pick the pod)", srcs, extproc.LBNamespace)
	}
	if oh.GetFallbackPolicy().GetPolicies()[0].GetTypedExtensionConfig().GetName() != "envoy.load_balancing_policies.round_robin" {
		t.Errorf("fallback = %v, want round robin", oh.GetFallbackPolicy())
	}
}

func extprocPodLabels(t *testing.T, rendered []byte) map[string]any {
	t.Helper()
	dep := extprocObject(t, rendered, "Deployment")
	return at(dep, "spec", "template", "metadata", "labels").(map[string]any)
}

func authorizationPolicy(t *testing.T, rendered []byte) map[string]any {
	t.Helper()
	aps := docs(t, rendered, "AuthorizationPolicy")
	if len(aps) != 1 {
		t.Fatalf("%d AuthorizationPolicies rendered, want 1", len(aps))
	}
	return aps[0]
}

// grpcRule returns the AuthorizationPolicy rule on the ext_proc port, and
// whether another rule admits the admin port.
func grpcRule(t *testing.T, ap map[string]any) (from []any, adminRule map[string]any) {
	t.Helper()
	for _, r := range at(ap, "spec", "rules").([]any) {
		rule := r.(map[string]any)
		ports := rule["to"].([]any)[0].(map[string]any)["operation"].(map[string]any)["ports"].([]any)
		switch ports[0] {
		case "9002":
			from, _ = rule["from"].([]any)
		case "9003":
			adminRule = rule
		default:
			t.Fatalf("unexpected rule %v", rule)
		}
	}
	return from, adminRule
}

func TestIstioDisabledRendersNothing(t *testing.T) {
	out := helmTemplate(t, "--set-file", "extproc.routes="+writeRoutes(t))
	for _, kind := range []string{"EnvoyFilter", "AuthorizationPolicy"} {
		if got := docs(t, out, kind); len(got) != 0 {
			t.Errorf("%d %s rendered with istio disabled", len(got), kind)
		}
	}
	if _, ok := extprocPodLabels(t, out)["sidecar.istio.io/inject"]; ok {
		t.Error("extproc pods are labelled for sidecar injection with istio disabled")
	}
}

func writeRoutes(t *testing.T) string {
	t.Helper()
	f := filepath.Join(t.TempDir(), "routes.yaml")
	if err := os.WriteFile(f, []byte(routesYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestIstioTargets(t *testing.T) {
	out := mustHelmIstio(t, istioValues)
	efs := envoyFilters(t, out)
	if len(efs) != 3 {
		t.Fatalf("EnvoyFilters = %v, want one per client namespace and one for the gateway", keys(efs))
	}
	const cluster, authority = "outbound|9002||t-ranger-extproc.default.svc.cluster.local", "t-ranger-extproc.default.svc.cluster.local"
	for _, ns := range []string{"shop", "web"} {
		ef := efs[ns+"/t-ranger-cart"]
		if ef == nil {
			t.Fatalf("no EnvoyFilter t-ranger-cart in %s: %v", ns, keys(efs))
		}
		if _, ok := at(ef, "spec", "workloadSelector").(map[string]any); ok {
			t.Errorf("%s: a workloadSelector without sidecars.workloadSelector", ns)
		}
		checkPatches(t, ef, "SIDECAR_OUTBOUND", float64(80), []string{"cart.shop.svc.cluster.local:80"}, cluster, authority)
	}
	gw := efs["istio-system/t-ranger-cart-gw0"]
	if gw == nil {
		t.Fatalf("no gateway EnvoyFilter: %v", keys(efs))
	}
	if sel := at(gw, "spec", "workloadSelector", "labels", "istio"); sel != "ingressgateway" {
		t.Errorf("gateway workloadSelector = %v", at(gw, "spec", "workloadSelector"))
	}
	// The gateway's listener port is the pod's, not the Service's: no port match.
	checkPatches(t, gw, "GATEWAY", nil, []string{"cart.example.com:80", "cart.example.org:80"}, cluster, authority)

	if extprocPodLabels(t, out)["sidecar.istio.io/inject"] != "true" {
		t.Error("extproc pods are not labelled for Istio sidecar injection")
	}
	ap := authorizationPolicy(t, out)
	from, admin := grpcRule(t, ap)
	got := toStrings(at(from[0].(map[string]any), "source", "namespaces"))
	if len(from) != 1 || !slices.Equal(got, []string{"shop", "web", "istio-system"}) {
		t.Errorf("ext_proc port admits %v, want the clients' and the gateway's namespaces", from)
	}
	if admin == nil || admin["from"] != nil {
		t.Errorf("admin rule = %v, want the admin port open to every source by default", admin)
	}
	if at(ap, "spec", "action") != "ALLOW" || at(ap, "spec", "selector", "matchLabels", "app.kubernetes.io/component") != "extproc" {
		t.Errorf("AuthorizationPolicy spec = %v", ap["spec"])
	}
}

func keys(m map[string]map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// TestIstioExtprocNamespace runs extproc in the app's namespace (the
// InferencePool path): every extproc object moves, the EnvoyFilters call it
// there, and it reaches the server by a namespace-qualified name.
func TestIstioExtprocNamespace(t *testing.T) {
	out := mustHelmIstio(t, istioValues, "--set", "extproc.namespace=shop", "--namespace", "ranger")
	for _, kind := range []string{"ConfigMap", "Deployment", "Service", "PodDisruptionBudget"} {
		if ns := at(extprocObject(t, out, kind), "metadata", "namespace"); ns != "shop" {
			t.Errorf("extproc %s in namespace %v, want shop", kind, ns)
		}
	}
	if ns := at(authorizationPolicy(t, out), "metadata", "namespace"); ns != "shop" {
		t.Errorf("AuthorizationPolicy in %v, want extproc's namespace shop", ns)
	}
	checkPatches(t, envoyFilters(t, out)["shop/t-ranger-cart"], "SIDECAR_OUTBOUND", float64(80), []string{"cart.shop.svc.cluster.local:80"},
		"outbound|9002||t-ranger-extproc.shop.svc.cluster.local", "t-ranger-extproc.shop.svc.cluster.local")
	dep := extprocObject(t, out, "Deployment")
	for _, e := range at(dep, "spec", "template", "spec").(map[string]any)["containers"].([]any)[0].(map[string]any)["env"].([]any) {
		if m := e.(map[string]any); m["name"] == "RANGER_URL" && m["value"] != "http://t-ranger.ranger.svc:8080" {
			t.Errorf("RANGER_URL = %v, want the server qualified with the release namespace", m["value"])
		}
	}
	// In the release namespace the URL stays short (no change for upgrades).
	out = mustHelmIstio(t, istioValues, "--namespace", "ranger")
	if !strings.Contains(string(out), `value: "http://t-ranger:8080"`) {
		t.Error("RANGER_URL changed for extproc in the release namespace")
	}
}

// TestIstioOptions covers the root namespace (every sidecar), a workload
// selector, the route override, fail-closed, and the AuthorizationPolicy's
// additive and explicit sources.
func TestIstioOptions(t *testing.T) {
	out := mustHelmIstio(t, istioValues,
		"--set-json", `istio.targets[0].sidecars={"namespaces":["istio-system"],"workloadSelector":{"app":"web"}}`,
		"--set-json", `istio.targets[0].gateways=[]`,
		"--set", "istio.failOpen=false", "--set", "istio.messageTimeout=0.5s")
	efs := envoyFilters(t, out)
	ef := efs["istio-system/t-ranger-cart"]
	if len(efs) != 1 || ef == nil {
		t.Fatalf("EnvoyFilters = %v, want one in the root namespace", keys(efs))
	}
	if at(ef, "spec", "workloadSelector", "labels", "app") != "web" {
		t.Errorf("workloadSelector = %v", at(ef, "spec", "workloadSelector"))
	}
	var filter hcmv3.HttpFilter
	decode(t, at(patches(t, ef)["HTTP_FILTER"][0], "patch", "value"), &filter, true)
	var ep extprocfilterv3.ExternalProcessor
	if err := filter.GetTypedConfig().UnmarshalTo(&ep); err != nil {
		t.Fatal(err)
	}
	if ep.GetFailureModeAllow() || ep.GetMessageTimeout().AsDuration().Milliseconds() != 500 {
		t.Errorf("failure_mode_allow=%v message_timeout=%v, want fail closed in 500ms", ep.GetFailureModeAllow(), ep.GetMessageTimeout())
	}
	// The root namespace means any mesh client: any authenticated peer.
	from, _ := grpcRule(t, authorizationPolicy(t, out))
	if p := toStrings(at(from[0].(map[string]any), "source", "principals")); !slices.Equal(p, []string{"*"}) {
		t.Errorf("ext_proc port admits %v, want any mesh identity", from)
	}

	out = mustHelmIstio(t, istioValues, "--set", "istio.targets[0].route=cart",
		"--set-json", `istio.authorizationPolicy.namespaces=["gateways","shop"]`,
		"--set-json", `istio.authorizationPolicy.adminFrom=[{"source":{"namespaces":["monitoring"]}}]`)
	from, admin := grpcRule(t, authorizationPolicy(t, out))
	if got := toStrings(at(from[0].(map[string]any), "source", "namespaces")); !slices.Equal(got, []string{"shop", "web", "istio-system", "gateways"}) {
		t.Errorf("ext_proc port admits %v, want the derived namespaces plus gateways", got)
	}
	if admin["from"] == nil {
		t.Error("adminFrom not rendered")
	}

	out = mustHelmIstio(t, istioValues, "--set-json", `istio.authorizationPolicy.from=[{"source":{"principals":["cluster.local/ns/gw/sa/gw"]}}]`)
	from, _ = grpcRule(t, authorizationPolicy(t, out))
	if p := toStrings(at(from[0].(map[string]any), "source", "principals")); len(from) != 1 || !slices.Equal(p, []string{"cluster.local/ns/gw/sa/gw"}) {
		t.Errorf("explicit from = %v", from)
	}

	// Without the sidecar: no injection label, no proxy config, no caller
	// identity, no PeerAuthentication, no AuthorizationPolicy, and routes
	// stay unbound (nothing could tell callers apart).
	out = mustHelmIstio(t, istioValues, "--set", "istio.extprocSidecar=false", "--set", "istio.authorizationPolicy.enabled=false")
	if _, ok := extprocPodLabels(t, out)["sidecar.istio.io/inject"]; ok {
		t.Error("extproc labelled for injection with extprocSidecar=false")
	}
	for _, kind := range []string{"AuthorizationPolicy", "PeerAuthentication"} {
		if got := docs(t, out, kind); len(got) != 0 {
			t.Errorf("%s rendered without the sidecar", kind)
		}
	}
	if _, ok := extprocEnv(t, out)["RANGER_EXTPROC_CALLER_IDENTITY"]; ok {
		t.Error("caller identity configured without the sidecar")
	}
	if rc := renderedRoute(t, out, "cart"); rc.AllowedCallers != nil {
		t.Errorf("route bound without the sidecar: %+v", rc.AllowedCallers)
	}

	// InferencePool only: no targets, the gateway's namespace admitted.
	out = mustHelmIstio(t, istioValues, "--set-json", "istio.targets=[]", "--set-json", `istio.authorizationPolicy.namespaces=["shop"]`)
	if got := docs(t, out, "EnvoyFilter"); len(got) != 0 {
		t.Errorf("%d EnvoyFilters without targets", len(got))
	}
	authorizationPolicy(t, out)
}

func TestIstioRejections(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"no extproc", []string{"--set", "extproc.enabled=false"}, "istio.enabled needs extproc.enabled"},
		{"missing port", []string{"--set-json", `istio.targets=[{"name":"cart","service":"cart","namespace":"shop"}]`}, "needs service, namespace and port"},
		{"bad name", []string{"--set", "istio.targets[0].name=Cart_1", "--set", "istio.targets[0].route=cart"}, "must be a DNS label"},
		{"long name", []string{"--set", "istio.targets[0].name=" + strings.Repeat("a", 31), "--set", "istio.targets[0].route=cart"}, "longer than 30"},
		{"unknown route", []string{"--set", "istio.targets[0].route=nope"}, `names route "nope", which extproc.routes does not define`},
		{"sidecar and tls", []string{"--set", "extproc.tls.existingSecret=tls"}, "mutually exclusive"},
		// The filters call extproc through Istio's cluster, opaque TCP for
		// a TLS port: refused with targets even without the sidecar.
		{"targets and tls", []string{"--set", "extproc.tls.existingSecret=tls", "--set", "istio.extprocSidecar=false", "--set", "istio.authorizationPolicy.enabled=false"}, "istio.targets and extproc.tls are mutually exclusive"},
		{"wildcard virtual host", []string{"--set-json", `istio.targets[0].gateways[0].virtualHosts=["*:80"]`}, `virtual host "*:80" is a wildcard`},
		{"wildcard authority", []string{"--set-json", `istio.targets[0].gateways[0].virtualHosts=["*:80"]`,
			"--set-json", `extproc.routes.routes[0].match={"authority":"*.example.com"}`}, "is a wildcard"},
		{"cluster patch operation", []string{"--set", "istio.clusterPatchOperation=REPLACE"}, "must be MERGE_AND_REPLACE_LIST"},

		{"policy without sidecar", []string{"--set", "istio.extprocSidecar=false"}, "needs istio.extprocSidecar"},
		{"policy admits no one", []string{"--set-json", "istio.targets=[]"}, "admits no one"},
		{"gateway without virtual hosts", []string{"--set-json", `istio.targets[0].gateways=[{"namespace":"istio-system","selector":{"istio":"ingressgateway"}}]`}, "needs namespace, selector and virtualHosts"},
		{"bad extproc namespace", []string{"--set", "extproc.namespace=Shop"}, "not a valid namespace name"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := helmIstio(t, istioValues, tc.args...)
			if err == nil || !strings.Contains(string(out), tc.want) {
				t.Fatalf("rendered (err %v), want a failure containing %q:\n%s", err, tc.want, out)
			}
		})
	}
}

// extprocEnv returns the extproc container's literal environment.
func extprocEnv(t *testing.T, rendered []byte) map[string]string {
	t.Helper()
	out := map[string]string{}
	c := at(extprocObject(t, rendered, "Deployment"), "spec", "template", "spec").(map[string]any)["containers"].([]any)[0].(map[string]any)
	for _, e := range c["env"].([]any) {
		m := e.(map[string]any)
		v, _ := m["value"].(string)
		out[m["name"].(string)] = v
	}
	return out
}

// renderedRoute parses the route table extproc will load, as extproc does,
// and returns one route.
func renderedRoute(t *testing.T, rendered []byte, name string) extproc.RouteConfig {
	t.Helper()
	cm := extprocObject(t, rendered, "ConfigMap")
	f, err := extproc.ParseFile([]byte(at(cm, "data").(map[string]any)["routes.yaml"].(string)))
	if err != nil {
		t.Fatalf("rendered route table does not load: %v", err)
	}
	for _, r := range f.Routes {
		if r.Name == name {
			return r
		}
	}
	t.Fatalf("no route %q in the rendered table", name)
	return extproc.RouteConfig{}
}

// TestIstioCallerIdentity: with the sidecar, extproc reads callers from the
// sidecar's x-forwarded-client-cert, the sidecar is set to SANITIZE_SET, the
// ext_proc port is mTLS-only, and each target's route is bound to its
// clients (review finding M1).
func TestIstioCallerIdentity(t *testing.T) {
	out := mustHelmIstio(t, istioValues)
	if got := extprocEnv(t, out)["RANGER_EXTPROC_CALLER_IDENTITY"]; got != "forwarded-client-cert" {
		t.Errorf("RANGER_EXTPROC_CALLER_IDENTITY = %q", got)
	}
	ann := at(extprocObject(t, out, "Deployment"), "spec", "template", "metadata", "annotations").(map[string]any)
	var pc struct {
		ProxyHeaders struct {
			ForwardedClientCert string `json:"forwardedClientCert"`
		} `json:"proxyHeaders"`
	}
	if err := json.Unmarshal([]byte(ann["proxy.istio.io/config"].(string)), &pc); err != nil || pc.ProxyHeaders.ForwardedClientCert != "SANITIZE_SET" {
		t.Errorf("proxy.istio.io/config = %v (%v), want forwardedClientCert SANITIZE_SET", ann["proxy.istio.io/config"], err)
	}
	pas := docs(t, out, "PeerAuthentication")
	if len(pas) != 1 || at(pas[0], "spec", "mtls", "mode") != "STRICT" ||
		at(pas[0], "spec", "portLevelMtls").(map[string]any)["9003"].(map[string]any)["mode"] != "PERMISSIVE" ||
		at(pas[0], "spec", "selector", "matchLabels", "app.kubernetes.io/component") != "extproc" {
		t.Fatalf("PeerAuthentication = %v, want STRICT on extproc with the admin port PERMISSIVE", pas)
	}
	rc := renderedRoute(t, out, "cart")
	if rc.AllowedCallers == nil || !slices.Equal(rc.AllowedCallers.Namespaces, []string{"shop", "web", "istio-system"}) || len(rc.AllowedCallers.Principals) != 0 {
		t.Errorf("allowed_callers = %+v, want the clients' and the gateway's namespaces", rc.AllowedCallers)
	}

	// Gateway principals narrow both the policy and the route; a route's own
	// allowed_callers win; the root namespace leaves the route unbound.
	const gw = "cluster.local/ns/istio-system/sa/istio-ingressgateway-service-account"
	out = mustHelmIstio(t, istioValues, "--set-json", `istio.targets[0].gateways[0].principals=["spiffe://`+gw+`"]`)
	rc = renderedRoute(t, out, "cart")
	if !slices.Equal(rc.AllowedCallers.Namespaces, []string{"shop", "web"}) || !slices.Equal(rc.AllowedCallers.Principals, []string{gw}) {
		t.Errorf("allowed_callers = %+v, want the sidecar namespaces and the gateway principal", rc.AllowedCallers)
	}
	from, _ := grpcRule(t, authorizationPolicy(t, out))
	if len(from) != 2 || !slices.Equal(toStrings(at(from[0].(map[string]any), "source", "namespaces")), []string{"shop", "web"}) ||
		!slices.Equal(toStrings(at(from[1].(map[string]any), "source", "principals")), []string{gw}) {
		t.Errorf("ext_proc port admits %v, want shop and web, and the gateway's principal (not istio-system)", from)
	}
	out = mustHelmIstio(t, istioValues, "--set-json", `extproc.routes.routes[0].allowed_callers={"namespaces":["mine"]}`)
	if rc := renderedRoute(t, out, "cart"); !slices.Equal(rc.AllowedCallers.Namespaces, []string{"mine"}) {
		t.Errorf("a route's own allowed_callers were replaced: %+v", rc.AllowedCallers)
	}
	out = mustHelmIstio(t, istioValues, "--set-json", `istio.targets[0].sidecars={"namespaces":["istio-system"]}`)
	if rc := renderedRoute(t, out, "cart"); rc.AllowedCallers != nil {
		t.Errorf("a mesh-wide target's route was bound: %+v", rc.AllowedCallers)
	}

	// A route table given as a file (a string) is bound the same way.
	f := filepath.Join(t.TempDir(), "routes.yaml")
	if err := os.WriteFile(f, []byte("# comment\njobs: [{name: default/cart}]\nroutes:\n  - name: cart\n    job: default/cart\n    key: [{header: x-cart-key}]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out = mustHelmIstio(t, istioValues, "--set-file", "extproc.routes="+f)
	if rc := renderedRoute(t, out, "cart"); rc.AllowedCallers == nil || !slices.Contains(rc.AllowedCallers.Namespaces, "shop") {
		t.Errorf("string route table not bound: %+v", rc.AllowedCallers)
	}
}

// TestIstioWildcardVirtualHost: a wildcard virtual host is accepted only
// with the route's match.authority, which extproc applies to named routes
// (review finding M2).
func TestIstioWildcardVirtualHost(t *testing.T) {
	out := mustHelmIstio(t, istioValues, "--set-json", `istio.targets[0].gateways[0].virtualHosts=["*:80"]`,
		"--set-json", `extproc.routes.routes[0].match={"authority":"cart.example.com"}`)
	if rc := renderedRoute(t, out, "cart"); rc.Match == nil || rc.Match.Authority != "cart.example.com" {
		t.Errorf("route match = %+v", rc.Match)
	}
	checkPatches(t, envoyFilters(t, out)["istio-system/t-ranger-cart-gw0"], "GATEWAY", nil, []string{"*:80"},
		"outbound|9002||t-ranger-extproc.default.svc.cluster.local", "t-ranger-extproc.default.svc.cluster.local")
}

func TestIstioClusterPatchMerge(t *testing.T) {
	out := mustHelmIstio(t, istioValues, "--set", "istio.clusterPatchOperation=MERGE")
	for _, p := range patches(t, envoyFilters(t, out)["shop/t-ranger-cart"])["CLUSTER"] {
		if at(p, "patch", "operation") != "MERGE" {
			t.Errorf("cluster patch operation = %v, want MERGE", at(p, "patch", "operation"))
		}
	}
}

// TestIstioNamesCollide: two targets whose EnvoyFilter names are equal once
// truncated to 63 characters are refused, not silently merged (L6).
func TestIstioNamesCollide(t *testing.T) {
	out, err := helmIstioRelease(t, strings.Repeat("r", 50), istioValues, "--set-json",
		`istio.targets=[{"name":"abcdefgh1","route":"cart","service":"cart","namespace":"shop","port":80},{"name":"abcdefgh2","route":"cart","service":"cart","namespace":"shop","port":80}]`)
	if err == nil || !strings.Contains(string(out), "target names must differ within the first 7 characters") {
		t.Fatalf("rendered (err %v), want a collision failure:\n%s", err, out)
	}
}

// TestExtprocRenderUnchanged: with istio off and extproc.namespace unset,
// extproc's objects are exactly what v0.5.0 rendered (no namespace field:
// `helm template | kubectl apply -n x` keeps working; review finding M6).
// testdata/extproc-v0.5.0.yaml is v0.5.0's chart rendered with
// testdata/extproc-golden-values.yaml.
func TestExtprocRenderUnchanged(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	got, err := exec.CommandContext(context.Background(), "helm", "template", "t", "..",
		"-f", "testdata/extproc-golden-values.yaml", "-s", "templates/extproc.yaml").CombinedOutput()
	if err != nil {
		t.Fatalf("helm template: %v\n%s", err, got)
	}
	want, err := os.ReadFile("testdata/extproc-v0.5.0.yaml")
	if err != nil {
		t.Fatal(err)
	}
	parse := func(b []byte) map[string]map[string]any {
		out := map[string]map[string]any{}
		for _, kind := range []string{"ConfigMap", "Deployment", "Service", "PodDisruptionBudget", "NetworkPolicy"} {
			for _, d := range docs(t, b, kind) {
				out[kind] = d
			}
		}
		return out
	}
	g, w := parse(got), parse(want)
	// Helm 3 and 4 differ on whether a block scalar keeps its final newline,
	// so the route table is compared without it: the golden file may have
	// been rendered by either.
	for _, m := range []map[string]map[string]any{g, w} {
		if data, ok := at(m["ConfigMap"], "data").(map[string]any); ok {
			for k, v := range data {
				data[k] = strings.TrimRight(v.(string), "\n")
			}
		}
	}
	if len(w) != 5 {
		t.Fatalf("golden has %d of the 5 extproc kinds", len(w))
	}
	for kind := range w {
		gj, _ := json.Marshal(g[kind])
		wj, _ := json.Marshal(w[kind])
		if string(gj) != string(wj) {
			t.Errorf("%s differs from v0.5.0:\n got %s\nwant %s", kind, gj, wj)
		}
	}
}
