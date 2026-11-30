package extproc

import (
	"testing"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
)

// hdrs builds an Envoy header map from name/value pairs, values in raw_value
// as Envoy sends them.
func hdrs(kv ...string) headers {
	h := make(headers, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		h = append(h, &corev3.HeaderValue{Key: kv[i], RawValue: []byte(kv[i+1])})
	}
	return h
}

func intp(i int) *int { return &i }

func TestExtractors(t *testing.T) {
	cases := []struct {
		name string
		src  KeySource
		h    headers
		want string // "" means no key
	}{
		{"header", KeySource{Header: "x-session-id"}, hdrs(":path", "/", "x-session-id", "s-1"), "s-1"},
		{"header missing", KeySource{Header: "x-session-id"}, hdrs(":path", "/"), ""},
		{"header empty", KeySource{Header: "x-session-id"}, hdrs("x-session-id", ""), ""},
		{"header from value field", KeySource{Header: "x-k"}, headers{{Key: "x-k", Value: "v"}}, "v"},
		{"grpc metadata is a header", KeySource{Header: "tenant-bin"}, hdrs("content-type", "application/grpc", "tenant-bin", "t9"), "t9"},
		{"regex", KeySource{PathRegex: `^/kv/([^/?]+)`}, hdrs(":path", "/kv/user:42?x=1"), "user:42"},
		{"regex unescapes", KeySource{PathRegex: `^/kv/([^/?]+)`}, hdrs(":path", "/kv/user%3A42"), "user:42"},
		{"regex no match", KeySource{PathRegex: `^/kv/([^/?]+)`}, hdrs(":path", "/other"), ""},
		{"regex optional group unmatched", KeySource{PathRegex: `^/kv(/x)?`}, hdrs(":path", "/kv"), ""},
		{"segment 0", KeySource{PathSegment: intp(0)}, hdrs(":path", "/kv/user:42"), "kv"},
		{"segment 1", KeySource{PathSegment: intp(1)}, hdrs(":path", "/kv/user:42"), "user:42"},
		{"segment 1 before query", KeySource{PathSegment: intp(1)}, hdrs(":path", "/kv/abc?k=v"), "abc"},
		{"segment 1 trailing slash", KeySource{PathSegment: intp(1)}, hdrs(":path", "/kv/abc/"), "abc"},
		{"segment beyond path", KeySource{PathSegment: intp(3)}, hdrs(":path", "/kv/abc"), ""},
		{"segment escaped", KeySource{PathSegment: intp(1)}, hdrs(":path", "/kv/a%2Fb"), "a/b"},
		{"segment malformed escape kept raw", KeySource{PathSegment: intp(1)}, hdrs(":path", "/kv/a%zz"), "a%zz"},
		{"query", KeySource{Query: "key"}, hdrs(":path", "/get?a=1&key=k7&b=2"), "k7"},
		{"query first value", KeySource{Query: "key"}, hdrs(":path", "/get?key=one&key=two"), "one"},
		{"query unescapes", KeySource{Query: "key"}, hdrs(":path", "/get?key=a+b%21"), "a b!"},
		{"query fragment", KeySource{Query: "key"}, hdrs(":path", "/get?key=k#frag"), "k"},
		{"query name prefix is not a match", KeySource{Query: "key"}, hdrs(":path", "/get?keys=no"), ""},
		{"query flag without value", KeySource{Query: "key"}, hdrs(":path", "/get?key"), ""},
		{"no query", KeySource{Query: "key"}, hdrs(":path", "/get"), ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.src.validate(); err != nil {
				t.Fatal(err)
			}
			if got := string(newExtractor(tc.src).extract(tc.h)); got != tc.want {
				t.Fatalf("extract = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestMatcher(t *testing.T) {
	m := newMatcher(&MatchConfig{Authority: "kv.example.com", PathPrefix: "/kv/", Header: &HeaderMatch{Name: "x-tenant", Value: "acme"}})
	cases := []struct {
		name string
		h    headers
		want bool
	}{
		{"all hold", hdrs(":authority", "kv.example.com", ":path", "/kv/1", "x-tenant", "acme"), true},
		{"authority case and port", hdrs(":authority", "KV.example.com:8443", ":path", "/kv/1", "x-tenant", "acme"), true},
		{"wrong authority", hdrs(":authority", "other.example.com", ":path", "/kv/1", "x-tenant", "acme"), false},
		{"wrong path", hdrs(":authority", "kv.example.com", ":path", "/other", "x-tenant", "acme"), false},
		{"wrong header", hdrs(":authority", "kv.example.com", ":path", "/kv/1", "x-tenant", "evil"), false},
		{"missing header", hdrs(":authority", "kv.example.com", ":path", "/kv/1"), false},
	}
	for _, tc := range cases {
		if got := m.matches(tc.h); got != tc.want {
			t.Errorf("%s: matches = %v, want %v", tc.name, got, tc.want)
		}
	}
	any := newMatcher(nil)
	if !any.matches(nil) {
		t.Error("a route without match must match every request")
	}
	ipv6 := newMatcher(&MatchConfig{Authority: "[::1]"})
	if !ipv6.matches(hdrs(":authority", "[::1]:80")) || ipv6.matches(hdrs(":authority", "[::2]")) {
		t.Error("IPv6 authority matching is wrong")
	}
}

func TestExtractAllocations(t *testing.T) {
	h := hdrs(":authority", "kv", ":path", "/kv/user:42?key=k7", "x-session-id", "s-1", "user-agent", "test")
	for _, src := range []KeySource{{Header: "x-session-id"}, {PathSegment: intp(1)}, {Query: "key"}} {
		x := newExtractor(src)
		if n := testing.AllocsPerRun(100, func() { _ = x.extract(h) }); n != 0 {
			t.Errorf("%+v: %v allocations per extract, want 0", src, n)
		}
	}
}
