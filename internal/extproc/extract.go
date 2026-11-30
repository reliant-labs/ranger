package extproc

import (
	"bytes"
	"net/url"
	"regexp"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
)

// headers is the request header map Envoy sent, read in place. Envoy sends
// header names lower-cased, pseudo-headers (:path, :authority, :method)
// included, and values in raw_value. A request carries tens of headers, so a
// linear scan beats building a map for every request.
type headers []*corev3.HeaderValue

// get returns the first value of the header name (lower case), and whether
// it is present.
func (h headers) get(name string) ([]byte, bool) {
	for _, hv := range h {
		if hv.GetKey() == name {
			if v := hv.GetRawValue(); len(v) > 0 {
				return v, true
			}
			return []byte(hv.GetValue()), true
		}
	}
	return nil, false
}

// extractor finds a key in a request. It returns nil when its source holds
// no non-empty value.
type extractor interface {
	extract(h headers) []byte
}

func newExtractor(k KeySource) extractor {
	switch {
	case k.Header != "":
		return headerKey(k.Header)
	case k.PathRegex != "":
		return regexKey{re: regexp.MustCompile(k.PathRegex)} // validated by File.Validate
	case k.PathSegment != nil:
		return segmentKey(*k.PathSegment)
	default:
		return queryKey(k.Query)
	}
}

// headerKey is the value of a header (or gRPC metadata entry).
type headerKey string

func (k headerKey) extract(h headers) []byte {
	v, _ := h.get(string(k))
	return v
}

// regexKey is the first capture group of a regular expression over :path.
type regexKey struct{ re *regexp.Regexp }

func (k regexKey) extract(h headers) []byte {
	p, _ := h.get(":path")
	m := k.re.FindSubmatchIndex(p)
	if len(m) < 4 || m[2] < 0 {
		return nil
	}
	return unescapePath(p[m[2]:m[3]])
}

// segmentKey is one "/"-separated segment of the path, query excluded.
type segmentKey int

func (k segmentKey) extract(h headers) []byte {
	p, _ := h.get(":path")
	if i := bytes.IndexAny(p, "?#"); i >= 0 {
		p = p[:i]
	}
	p = bytes.TrimPrefix(p, []byte("/"))
	for n := int(k); ; n-- {
		i := bytes.IndexByte(p, '/')
		if n == 0 {
			if i >= 0 {
				p = p[:i]
			}
			return unescapePath(p)
		}
		if i < 0 {
			return nil
		}
		p = p[i+1:]
	}
}

// queryKey is the first value of a query-string parameter.
type queryKey string

func (k queryKey) extract(h headers) []byte {
	p, _ := h.get(":path")
	i := bytes.IndexByte(p, '?')
	if i < 0 {
		return nil
	}
	q := p[i+1:]
	if j := bytes.IndexByte(q, '#'); j >= 0 {
		q = q[:j]
	}
	for len(q) > 0 {
		var pair []byte
		if j := bytes.IndexByte(q, '&'); j >= 0 {
			pair, q = q[:j], q[j+1:]
		} else {
			pair, q = q, nil
		}
		name, val := pair, []byte(nil)
		if j := bytes.IndexByte(pair, '='); j >= 0 {
			name, val = pair[:j], pair[j+1:]
		}
		if string(name) == string(k) { // no allocation: the compiler compares in place
			return unescapeQuery(val)
		}
	}
	return nil
}

// unescapePath percent-decodes a path piece, so /kv/user%3A42 and the SDK's
// RouteString("user:42") name the same key. It allocates only when there is
// something to decode, and keeps the raw bytes when the escape is malformed.
func unescapePath(b []byte) []byte {
	if bytes.IndexByte(b, '%') < 0 {
		return b
	}
	s, err := url.PathUnescape(string(b))
	if err != nil {
		return b
	}
	return []byte(s)
}

// unescapeQuery is unescapePath for a query value, where '+' is a space.
func unescapeQuery(b []byte) []byte {
	if bytes.IndexByte(b, '%') < 0 && bytes.IndexByte(b, '+') < 0 {
		return b
	}
	s, err := url.QueryUnescape(string(b))
	if err != nil {
		return b
	}
	return []byte(s)
}

// matcher is a compiled MatchConfig; the zero value matches everything.
type matcher struct {
	authority  []byte
	pathPrefix []byte
	header     string
	value      []byte
	any        bool
}

func newMatcher(m *MatchConfig) matcher {
	if m == nil {
		return matcher{any: true}
	}
	c := matcher{authority: []byte(m.Authority), pathPrefix: []byte(m.PathPrefix)}
	if m.Header != nil {
		c.header, c.value = m.Header.Name, []byte(m.Header.Value)
	}
	c.any = len(c.authority) == 0 && len(c.pathPrefix) == 0 && c.header == ""
	return c
}

func (m *matcher) matches(h headers) bool {
	if m.any {
		return true
	}
	if len(m.authority) > 0 {
		a, _ := h.get(":authority")
		if !authorityMatches(a, m.authority) {
			return false
		}
	}
	if len(m.pathPrefix) > 0 {
		p, _ := h.get(":path")
		if !bytes.HasPrefix(p, m.pathPrefix) {
			return false
		}
	}
	if m.header != "" {
		v, ok := h.get(m.header)
		if !ok || !bytes.Equal(v, m.value) {
			return false
		}
	}
	return true
}

// authorityMatches compares a request authority with a configured one,
// case-insensitively, ignoring the request's port when the configured one
// names none.
func authorityMatches(got, want []byte) bool {
	if bytes.EqualFold(got, want) {
		return true
	}
	if i := bytes.LastIndexByte(got, ':'); i >= 0 && bytes.IndexByte(got[i:], ']') < 0 {
		return bytes.EqualFold(got[:i], want)
	}
	return false
}
