package membership

import (
	"strings"
	"testing"
)

func TestParseKubernetes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		params  map[string]any
		want    KubernetesParams
		wantErr string
	}{
		{
			name:   "minimal defaults to IPv4 and the only port",
			params: map[string]any{"namespace": "shop", "service": "cart"},
			want:   KubernetesParams{Namespace: "shop", Service: "cart", AddressType: AddressIPv4, ManagedBy: DefaultManagedBy},
		},
		{
			name:   "another controller's slices",
			params: map[string]any{"namespace": "shop", "service": "cart", "managed_by": "mesh.example.com/importer"},
			want:   KubernetesParams{Namespace: "shop", Service: "cart", AddressType: AddressIPv4, ManagedBy: "mesh.example.com/importer"},
		},
		{
			name:   "any controller",
			params: map[string]any{"namespace": "shop", "service": "cart", "managed_by": "*"},
			want:   KubernetesParams{Namespace: "shop", Service: "cart", AddressType: AddressIPv4, ManagedBy: AnyManager},
		},
		{name: "invalid managed_by", params: map[string]any{"namespace": "shop", "service": "cart", "managed_by": "not a label value"}, wantErr: "not a valid label value"},
		{
			name:   "every parameter",
			params: map[string]any{"namespace": "shop", "service": "cart", "port": "http", "address_type": "IPv6"},
			want:   KubernetesParams{Namespace: "shop", Service: "cart", Port: "http", AddressType: AddressIPv6, ManagedBy: DefaultManagedBy},
		},
		{name: "namespace required", params: map[string]any{"service": "cart"}, wantErr: `"namespace" is required`},
		{name: "service required", params: map[string]any{"namespace": "shop"}, wantErr: `"service" is required`},
		{name: "invalid namespace", params: map[string]any{"namespace": "Shop", "service": "cart"}, wantErr: "not a valid namespace"},
		{name: "namespace too long", params: map[string]any{"namespace": strings.Repeat("a", 64), "service": "cart"}, wantErr: "not a valid namespace"},
		{name: "service must start with a letter", params: map[string]any{"namespace": "shop", "service": "1cart"}, wantErr: "not a valid Service name"},
		{name: "invalid port name", params: map[string]any{"namespace": "shop", "service": "cart", "port": "-http"}, wantErr: "not a valid Service port name"},
		{name: "unknown address type", params: map[string]any{"namespace": "shop", "service": "cart", "address_type": "FQDN"}, wantErr: `must be "IPv4" or "IPv6"`},
		{name: "non-string", params: map[string]any{"namespace": "shop", "service": 3.0}, wantErr: `"service" must be a string`},
		{name: "unknown parameter", params: map[string]any{"namespace": "shop", "service": "cart", "selector": "app=x"}, wantErr: "unknown parameter(s) selector"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseKubernetes(tc.params)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want it to contain %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestAllowlist(t *testing.T) {
	a, err := ParseAllowlist("")
	if err != nil || a.Enabled() || a.Allows("default") {
		t.Fatalf("empty: %+v %v", a, err)
	}
	a, err = ParseAllowlist(" shop, ,cart ")
	if err != nil {
		t.Fatal(err)
	}
	if !a.Enabled() || !a.Allows("shop") || !a.Allows("cart") || a.Allows("kube-system") || a.Cluster() {
		t.Fatalf("list: %+v", a)
	}
	if got := strings.Join(a.Namespaces(), ","); got != "cart,shop" {
		t.Fatalf("Namespaces = %q", got)
	}
	a, err = ParseAllowlist("*")
	if err != nil || !a.Allows("anything") || !a.Cluster() || a.Namespaces() != nil {
		t.Fatalf("star: %+v %v", a, err)
	}
	if _, err := ParseAllowlist("shop,Bad_NS"); err == nil {
		t.Fatal("invalid namespace accepted")
	}
}
