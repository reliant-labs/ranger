package extproc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/netip"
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

// fromPeer is a stream context from addr carrying the given headers.
func fromPeer(addr string, xfcc ...string) context.Context {
	md := metadata.MD{}
	for _, s := range xfcc {
		md.Append(ForwardedClientCertHeader, s)
	}
	ctx := metadata.NewIncomingContext(context.Background(), md)
	ap := netip.MustParseAddrPort(addr)
	return peer.NewContext(ctx, &peer.Peer{Addr: net.TCPAddrFromAddrPort(ap)})
}

func TestIdentifySources(t *testing.T) {
	xfcc := CallerIdentityForwardedClientCert
	// Istio's REDIRECT interception: the sidecar connects from 127.0.0.6.
	if c, ok, why := xfcc.identify(fromPeer("127.0.0.6:40000", shopXFCC)); !ok || c.namespace != "shop" || why != "" {
		t.Errorf("forwarded-client-cert from the sidecar: %+v, %v, %q", c, ok, why)
	}
	if _, ok, _ := xfcc.identify(fromPeer("[::1]:40000", shopXFCC)); !ok {
		t.Error("forwarded-client-cert from IPv6 loopback refused")
	}
	// Review H1: without a sidecar in front, anyone reaches the port and
	// writes the header; a peer that is not loopback identifies no one.
	if _, ok, why := xfcc.identify(fromPeer("10.42.0.17:40000", shopXFCC)); ok || why != refusedNonLoopback {
		t.Errorf("a forwarded-client-cert from a pod address was accepted (%v, %q)", ok, why)
	}
	noPeer := metadata.NewIncomingContext(context.Background(), metadata.Pairs(ForwardedClientCertHeader, shopXFCC))
	if _, ok, why := xfcc.identify(noPeer); ok || why != refusedNonLoopback {
		t.Errorf("a stream without a peer address was identified (%v, %q)", ok, why)
	}
	if _, ok, why := xfcc.identify(fromPeer("127.0.0.6:40000", shopXFCC, shopXFCC)); ok || why != refusedInvalidHeader {
		t.Errorf("a repeated x-forwarded-client-cert header: %v, %q", ok, why)
	}
	if _, ok, why := xfcc.identify(fromPeer("127.0.0.6:40000")); ok || why != refusedNoHeader {
		t.Errorf("no header: %v, %q", ok, why)
	}
	// Under none, a header identifies no one, and nothing is refused.
	if _, ok, why := CallerIdentityNone.identify(fromPeer("127.0.0.6:40000", shopXFCC)); ok || why != "" {
		t.Errorf("caller identity none: %v, %q", ok, why)
	}

	// tls-client-cert reads the verified chain's single URI SAN, never the header.
	u, _ := url.Parse("spiffe://td/ns/web/sa/gw")
	other, _ := url.Parse("spiffe://td/ns/shop/sa/client")
	tlsCtx := func(state tls.ConnectionState) context.Context {
		return peer.NewContext(fromPeer("10.0.0.1:1", shopXFCC), &peer.Peer{AuthInfo: credentials.TLSInfo{State: state}})
	}
	verified := func(uris ...*url.URL) tls.ConnectionState {
		return tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: uris}}}}
	}
	if c, ok, _ := CallerIdentityTLSClientCert.identify(tlsCtx(verified(u))); !ok || c.principal != "td/ns/web/sa/gw" {
		t.Errorf("tls-client-cert: %+v, %v", c, ok)
	}
	// Review L-a: a SPIFFE SVID has exactly one URI SAN.
	if _, ok, why := CallerIdentityTLSClientCert.identify(tlsCtx(verified(u, other))); ok || why != refusedInvalidCertTLS {
		t.Errorf("a certificate with two URI SANs was accepted (%v, %q)", ok, why)
	}
	unverified := tls.ConnectionState{PeerCertificates: []*x509.Certificate{{URIs: []*url.URL{u}}}}
	if _, ok, _ := CallerIdentityTLSClientCert.identify(tlsCtx(unverified)); ok {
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
