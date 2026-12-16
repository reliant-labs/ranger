package adapter

import (
	"net"
	"net/http"
	"strings"
)

// LoopbackHostsOnly refuses (403, plain text) a request whose Host (HTTP/2
// :authority) is not "localhost" or a loopback IP, with or without a port.
// A browser page on another origin can make a victim's browser send requests
// to http://127.0.0.1:PORT through DNS rebinding, but it cannot make the
// browser send a loopback Host for a name it does not control, so the check
// closes that path. It guards the TCP listener only: the unix socket is
// reachable by file permissions alone and its Host is arbitrary.
func LoopbackHostsOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !loopbackHost(r.Host) {
			http.Error(w, "forbidden: the Host header must be localhost or a loopback address", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// loopbackHost reports whether a Host header value is localhost or a loopback
// IP, optionally with a port; an IPv6 address is in brackets when it has a
// port.
func loopbackHost(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	} else if strings.HasPrefix(hostport, "[") && strings.HasSuffix(hostport, "]") {
		host = hostport[1 : len(hostport)-1]
	}
	return isLoopback(host) && !strings.ContainsAny(host, "@/%")
}
