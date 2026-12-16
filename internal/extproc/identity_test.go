package extproc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/url"
	"strings"
	"testing"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

// An Envoy SANITIZE_SET header: one element, the verified peer.
const shopXFCC = `By=spiffe://cluster.local/ns/shop/sa/default;Hash=0f1e;Subject="";URI=spiffe://cluster.local/ns/shop/sa/client`

func TestForwardedIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, xfcc, principal string
	}{
		{"sanitize_set element", shopXFCC, "cluster.local/ns/shop/sa/client"},
		{"quoted subject with separators", `Hash=1;Subject="CN=a,O=b;c";URI=spiffe://td/ns/web/sa/gw`, "td/ns/web/sa/gw"},
		{"quoted URI", `URI="spiffe://td/ns/web/sa/gw"`, "td/ns/web/sa/gw"},
		// APPEND_FORWARD after a caller sent its own header: two elements,
		// and the first could be anything the caller wrote.
		{"two elements", `URI=spiffe://cluster.local/ns/istio-system/sa/gw,` + shopXFCC, ""},
		{"json format", `[{"uri":"spiffe://cluster.local/ns/shop/sa/client"}]`, ""},
		{"no URI", `By=spiffe://cluster.local/ns/x/sa/y;Hash=1`, ""},
		{"By is not the caller", `By=spiffe://cluster.local/ns/shop/sa/client`, ""},
		{"not SPIFFE", `URI=https://example.com/ns/shop/sa/client`, ""},
		{"not an Istio SPIFFE ID", `URI=spiffe://cluster.local/workload/shop`, ""},
		{"extra segments", `URI=spiffe://cluster.local/ns/shop/sa/client/x`, ""},
		{"unterminated quote", `Subject="abc;URI=spiffe://cluster.local/ns/shop/sa/client`, ""},
		{"empty", ``, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, ok := forwardedIdentity(tc.xfcc)
			if ok != (tc.principal != "") || c.principal != tc.principal {
				t.Fatalf("forwardedIdentity(%q) = %+v, %v; want principal %q", tc.xfcc, c, ok, tc.principal)
			}
			if ok && c.namespace != strings.Split(tc.principal, "/")[2] {
				t.Fatalf("namespace %q does not match principal %q", c.namespace, tc.principal)
			}
		})
	}
}

func TestIdentifySources(t *testing.T) {
	withXFCC := func(v ...string) context.Context {
		md := metadata.MD{}
		for _, s := range v {
			md.Append(ForwardedClientCertHeader, s)
		}
		return metadata.NewIncomingContext(context.Background(), md)
	}
	if c, ok := CallerIdentityForwardedClientCert.identify(withXFCC(shopXFCC)); !ok || c.namespace != "shop" {
		t.Errorf("forwarded-client-cert: %+v, %v", c, ok)
	}
	if _, ok := CallerIdentityForwardedClientCert.identify(withXFCC(shopXFCC, shopXFCC)); ok {
		t.Error("a repeated x-forwarded-client-cert header identified a caller")
	}
	// Under none, a header identifies no one.
	if _, ok := CallerIdentityNone.identify(withXFCC(shopXFCC)); ok {
		t.Error("caller identity none read the header")
	}
	// tls-client-cert reads the verified chain's URI SAN, never the header.
	u, _ := url.Parse("spiffe://td/ns/web/sa/gw")
	state := tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{u}}}}}
	ctx := peer.NewContext(withXFCC(shopXFCC), &peer.Peer{AuthInfo: credentials.TLSInfo{State: state}})
	if c, ok := CallerIdentityTLSClientCert.identify(ctx); !ok || c.principal != "td/ns/web/sa/gw" {
		t.Errorf("tls-client-cert: %+v, %v", c, ok)
	}
	unverified := tls.ConnectionState{PeerCertificates: []*x509.Certificate{{URIs: []*url.URL{u}}}}
	if _, ok := CallerIdentityTLSClientCert.identify(peer.NewContext(context.Background(), &peer.Peer{AuthInfo: credentials.TLSInfo{State: unverified}})); ok {
		t.Error("tls-client-cert trusted an unverified certificate")
	}
}

func TestAllowedCallersConfig(t *testing.T) {
	base := "jobs: [{name: kv}]\nroutes:\n  - name: kv\n    job: kv\n    key: [{header: x-k}]\n    allowed_callers: "
	f, err := ParseFile([]byte(base + "{namespaces: [shop], principals: [spiffe://td/ns/gw/sa/ingress]}"))
	if err != nil {
		t.Fatal(err)
	}
	if got := f.Routes[0].AllowedCallers.Principals[0]; got != "td/ns/gw/sa/ingress" {
		t.Errorf("principal = %q, want the spiffe:// prefix dropped", got)
	}
	for _, bad := range []string{"{}", "{namespaces: ['']}", "{namespaces: [a/b]}", "{principals: [shop]}", "{principals: [td/ns/a/sa/b/c]}"} {
		if _, err := ParseFile([]byte(base + bad)); err == nil {
			t.Errorf("allowed_callers %s accepted", bad)
		}
	}
	if _, err := ParseCallerIdentity("xfcc"); err == nil {
		t.Error("an unknown caller identity source was accepted")
	}
}
