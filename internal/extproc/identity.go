package extproc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

// CallerIdentity is where extproc learns who opened an ext_proc stream, so a
// route's allowed_callers can be enforced (docs/design/istio.md, Decision 2).
type CallerIdentity string

const (
	// CallerIdentityNone learns nothing: routes may not restrict callers.
	CallerIdentityNone CallerIdentity = "none"
	// CallerIdentityForwardedClientCert reads the x-forwarded-client-cert
	// header that extproc's own Istio sidecar sets from the mTLS peer it
	// verified, and only on a connection from loopback (the sidecar's; see
	// identify). Sound only behind that sidecar, with the port mTLS-only and
	// the sidecar's forwardedClientCert set to SANITIZE_SET (the chart does
	// all three); see forwardedIdentity for what is accepted.
	CallerIdentityForwardedClientCert CallerIdentity = "forwarded-client-cert"
	// CallerIdentityTLSClientCert reads the URI SAN of the client
	// certificate extproc's own mutual-TLS listener verified.
	CallerIdentityTLSClientCert CallerIdentity = "tls-client-cert"
)

// ParseCallerIdentity reads a --caller-identity value; empty means none.
func ParseCallerIdentity(s string) (CallerIdentity, error) {
	switch c := CallerIdentity(s); c {
	case "":
		return CallerIdentityNone, nil
	case CallerIdentityNone, CallerIdentityForwardedClientCert, CallerIdentityTLSClientCert:
		return c, nil
	default:
		return "", fmt.Errorf("caller identity %q must be %q, %q or %q", s,
			CallerIdentityNone, CallerIdentityForwardedClientCert, CallerIdentityTLSClientCert)
	}
}

// ForwardedClientCertHeader is the header Envoy sets from the mTLS peer.
const ForwardedClientCertHeader = "x-forwarded-client-cert"

// caller is a verified SPIFFE identity, spiffe://<trust domain>/ns/<ns>/sa/<sa>.
type caller struct {
	principal string // "<trust domain>/ns/<ns>/sa/<sa>", Istio's AuthorizationPolicy form
	namespace string
}

// Why a caller identity was not accepted (metrics.ExtprocIdentityRefusals).
const (
	refusedNoHeader       = "no_header"
	refusedInvalidHeader  = "invalid_header"
	refusedNonLoopback    = "non_loopback_peer"
	refusedInvalidCertTLS = "invalid_certificate"
)

// identify returns the stream's caller under source c; ok is false when
// the caller has no identity the source accepts, and refused then says why
// ("" under CallerIdentityNone, which identifies no one by design).
func (c CallerIdentity) identify(ctx context.Context) (who caller, ok bool, refused string) {
	switch c {
	case CallerIdentityForwardedClientCert:
		// Only a connection from extproc's own sidecar carries a header that
		// sidecar set. In Istio's default REDIRECT interception the sidecar
		// connects to the app from 127.0.0.6; a peer elsewhere reached the
		// port directly: no sidecar in the pod (injection disabled, no
		// webhook matched), or interception bypassed. Its header is the
		// caller's own words, so it identifies no one. (Under TPROXY
		// interception the sidecar keeps the client's source address, so no
		// stream passes this check: routes with allowed_callers then refuse
		// every caller, and the proxies fail open to their own balancer.)
		if p, has := peer.FromContext(ctx); !has || !isLoopback(p.Addr) {
			return caller{}, false, refusedNonLoopback
		}
		md, _ := metadata.FromIncomingContext(ctx)
		v := md.Get(ForwardedClientCertHeader)
		switch len(v) {
		case 0:
			return caller{}, false, refusedNoHeader
		case 1:
		default: // a repeated header is as suspect as a repeated element
			return caller{}, false, refusedInvalidHeader
		}
		if who, ok = forwardedIdentity(v[0]); !ok {
			return caller{}, false, refusedInvalidHeader
		}
		return who, true, ""
	case CallerIdentityTLSClientCert:
		p, has := peer.FromContext(ctx)
		if !has {
			return caller{}, false, refusedInvalidCertTLS
		}
		info, isTLS := p.AuthInfo.(credentials.TLSInfo)
		if !isTLS || len(info.State.VerifiedChains) == 0 || len(info.State.VerifiedChains[0]) == 0 {
			return caller{}, false, refusedInvalidCertTLS
		}
		// A SPIFFE X.509-SVID has exactly one URI SAN; a certificate with
		// several is not one, and choosing among them would be a guess.
		uris := info.State.VerifiedChains[0][0].URIs
		if len(uris) != 1 {
			return caller{}, false, refusedInvalidCertTLS
		}
		if who, ok = parseSPIFFE(uris[0].String()); !ok {
			return caller{}, false, refusedInvalidCertTLS
		}
		return who, true, ""
	}
	return caller{}, false, ""
}

// isLoopback reports whether a peer address is a loopback IP.
func isLoopback(a net.Addr) bool {
	switch a := a.(type) {
	case *net.TCPAddr:
		return a.IP.IsLoopback()
	case nil:
		return false
	default:
		host, _, err := net.SplitHostPort(a.String())
		if err != nil {
			return false
		}
		ip := net.ParseIP(host)
		return ip != nil && ip.IsLoopback()
	}
}

// forwardedIdentity reads an x-forwarded-client-cert value set by a sidecar
// with SANITIZE_SET: exactly one element, in Envoy's text format
// (By=…;Hash=…;Subject="…";URI=spiffe://…). Anything else is no identity:
// several elements mean the sidecar appended to a header the caller sent
// (APPEND_FORWARD), and the JSON format is never configured, so neither can
// be told apart from a forgery.
func forwardedIdentity(xfcc string) (caller, bool) {
	elems, err := splitQuoted(xfcc, ',')
	if err != nil || len(elems) != 1 || strings.HasPrefix(strings.TrimSpace(xfcc), "[") {
		return caller{}, false
	}
	pairs, err := splitQuoted(elems[0], ';')
	if err != nil {
		return caller{}, false
	}
	for _, p := range pairs {
		k, v, ok := strings.Cut(p, "=")
		if !ok || !strings.EqualFold(strings.TrimSpace(k), "URI") {
			continue
		}
		return parseSPIFFE(unquote(strings.TrimSpace(v)))
	}
	return caller{}, false
}

// splitQuoted splits s on sep outside double quotes (Envoy quotes values
// that contain separators, escaping quotes with a backslash).
func splitQuoted(s string, sep byte) ([]string, error) {
	var out []string
	start, quoted := 0, false
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\\' && quoted:
			i++
		case c == '"':
			quoted = !quoted
		case c == sep && !quoted:
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	if quoted {
		return nil, errors.New("unterminated quote")
	}
	return append(out, s[start:]), nil
}

func unquote(v string) string {
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		return strings.ReplaceAll(v[1:len(v)-1], `\"`, `"`)
	}
	return v
}

// parseSPIFFE accepts exactly spiffe://<trust domain>/ns/<ns>/sa/<sa>, the
// form Istio issues.
func parseSPIFFE(uri string) (caller, bool) {
	rest, ok := strings.CutPrefix(uri, "spiffe://")
	if !ok {
		return caller{}, false
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 5 || parts[0] == "" || parts[1] != "ns" || parts[2] == "" || parts[3] != "sa" || parts[4] == "" {
		return caller{}, false
	}
	return caller{principal: rest, namespace: parts[2]}, true
}

// allows reports whether the callers config admits c.
func (a *CallersConfig) allows(c caller, known bool) bool {
	if a == nil {
		return true
	}
	if !known {
		return false
	}
	return slices.Contains(a.Namespaces, c.namespace) || slices.Contains(a.Principals, c.principal)
}
