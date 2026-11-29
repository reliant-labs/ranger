package extproc

import (
	"context"
	"log/slog"
	"net"
	"net/netip"
	"sync/atomic"
	"time"
)

const (
	// resolveTimeout bounds one host lookup.
	resolveTimeout = 2 * time.Second
	// resolveConcurrency bounds lookups in flight at once.
	resolveConcurrency = 16
	// minResolveInterval floors the periodic re-resolution.
	minResolveInterval = time.Second
)

// lookupFunc resolves a host name to IP addresses.
type lookupFunc func(ctx context.Context, host string) ([]netip.Addr, error)

// resolver maps task addresses ("host:port") to the "IP:port" Envoy's
// clusters match endpoints by. Tasks register whatever address they like
// (kvcache-0.kvcache:9000); Envoy's OverrideHost and ORIGINAL_DST both need
// the resolved IP.
//
// Resolution runs in the background — when an assignment arrives and every
// interval — into an immutable map swapped atomically, so the request path
// only reads. It fails static like the Router: an address whose lookup fails
// keeps its last good IP, so a DNS blip does not unroute a healthy task.
type resolver struct {
	lookup   lookupFunc
	sources  func() []string // every task address of every followed job
	interval time.Duration
	log      *slog.Logger

	m    atomic.Pointer[map[string]string]
	kick chan struct{}
}

func newResolver(lookup lookupFunc, sources func() []string, interval time.Duration, log *slog.Logger) *resolver {
	if lookup == nil {
		lookup = func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		}
	}
	r := &resolver{lookup: lookup, sources: sources, interval: max(interval, minResolveInterval), log: log,
		kick: make(chan struct{}, 1)}
	empty := map[string]string{}
	r.m.Store(&empty)
	return r
}

// resolve returns the IP:port of a task address. An IP literal is its own
// answer, so an address never seen by the background pass (a task that just
// joined) still routes when it is one.
func (r *resolver) resolve(addr string) (string, bool) {
	if ip, ok := (*r.m.Load())[addr]; ok {
		return ip, true
	}
	if ap, err := netip.ParseAddrPort(addr); err == nil && ap.Addr().IsValid() {
		return addr, true
	}
	return "", false
}

// trigger asks for a resolution pass soon; it never blocks.
func (r *resolver) trigger() {
	select {
	case r.kick <- struct{}{}:
	default:
	}
}

// run resolves until ctx ends.
func (r *resolver) run(ctx context.Context) {
	t := time.NewTicker(r.interval)
	defer t.Stop()
	for {
		r.pass(ctx)
		select {
		case <-ctx.Done():
			return
		case <-r.kick:
		case <-t.C:
		}
	}
}

// pass resolves every current task address once and swaps the map in.
func (r *resolver) pass(ctx context.Context) {
	prev := *r.m.Load()
	addrs := r.sources()
	next := make(map[string]string, len(addrs))
	type result struct{ addr, ip string }
	results := make(chan result, len(addrs))
	sem := make(chan struct{}, resolveConcurrency)
	pending := 0
	for _, a := range addrs {
		if _, dup := next[a]; dup {
			continue
		}
		next[a] = ""
		if ap, err := netip.ParseAddrPort(a); err == nil && ap.Addr().IsValid() {
			next[a] = ap.String()
			continue
		}
		host, port, err := net.SplitHostPort(a)
		if err != nil {
			delete(next, a)
			continue
		}
		pending++
		go func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			lctx, cancel := context.WithTimeout(ctx, resolveTimeout)
			defer cancel()
			ips, err := r.lookup(lctx, host)
			ip, ok := pickIP(ips)
			switch {
			case err != nil || !ok:
				if old, had := prev[a]; had {
					results <- result{a, old} // fail static
					return
				}
				r.log.WarnContext(ctx, "cannot resolve task address; requests for its keys use the route's on_unroutable policy",
					"address", a, "error", err)
				results <- result{a, ""}
			default:
				results <- result{a, net.JoinHostPort(ip.String(), port)}
			}
		}()
	}
	for range pending {
		res := <-results
		if res.ip == "" {
			delete(next, res.addr)
		} else {
			next[res.addr] = res.ip
		}
	}
	r.m.Store(&next)
}

// pickIP prefers an IPv4 address, the family Envoy's DNS clusters resolve by
// default (V4_PREFERRED), so the address matches the cluster's endpoint.
func pickIP(ips []netip.Addr) (netip.Addr, bool) {
	for _, ip := range ips {
		if ip.Unmap().Is4() {
			return ip.Unmap(), true
		}
	}
	if len(ips) > 0 {
		return ips[0], true
	}
	return netip.Addr{}, false
}
