package extproc

import (
	"context"
	"errors"
	"log/slog"
	"net/netip"
	"sync"
	"testing"
)

type fakeDNS struct {
	mu      sync.Mutex
	answers map[string][]netip.Addr
	fail    bool
}

func (d *fakeDNS) lookup(_ context.Context, host string) ([]netip.Addr, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.fail {
		return nil, errors.New("dns down")
	}
	a, ok := d.answers[host]
	if !ok {
		return nil, errors.New("no such host")
	}
	return a, nil
}

func TestResolver(t *testing.T) {
	dns := &fakeDNS{answers: map[string][]netip.Addr{
		"kv-0.kv":  {netip.MustParseAddr("10.1.0.1")},
		"dual":     {netip.MustParseAddr("fd00::5"), netip.MustParseAddr("10.1.0.5")},
		"v6only":   {netip.MustParseAddr("fd00::6")},
		"mappedv4": {netip.MustParseAddr("::ffff:10.1.0.7")},
	}}
	sources := []string{"kv-0.kv:9000", "dual:80", "v6only:80", "mappedv4:80", "10.2.0.1:80", "[fd00::9]:80", "gone:80", "no-port"}
	r := newResolver(dns.lookup, func() []string { return sources }, 0, slog.New(slog.DiscardHandler))
	r.pass(context.Background())

	for addr, want := range map[string]string{
		"kv-0.kv:9000": "10.1.0.1:9000",
		"dual:80":      "10.1.0.5:80", // IPv4 preferred, as Envoy's DNS clusters resolve
		"v6only:80":    "[fd00::6]:80",
		"mappedv4:80":  "10.1.0.7:80",
		"10.2.0.1:80":  "10.2.0.1:80",
		"[fd00::9]:80": "[fd00::9]:80",
		"10.9.9.9:1":   "10.9.9.9:1", // an IP literal never seen by a pass still resolves
	} {
		if got, ok := r.resolve(addr); !ok || got != want {
			t.Errorf("resolve(%q) = %q, %v; want %q", addr, got, ok, want)
		}
	}
	for _, addr := range []string{"gone:80", "no-port", "never-seen:80"} {
		if got, ok := r.resolve(addr); ok {
			t.Errorf("resolve(%q) = %q, want unresolvable", addr, got)
		}
	}

	// Fail static: a lookup failure keeps the last good answer.
	dns.mu.Lock()
	dns.fail = true
	dns.mu.Unlock()
	r.pass(context.Background())
	if got, ok := r.resolve("kv-0.kv:9000"); !ok || got != "10.1.0.1:9000" {
		t.Errorf("after a DNS failure resolve = %q, %v; want the last good answer", got, ok)
	}

	// An address no longer in any assignment is forgotten.
	sources = []string{"10.2.0.1:80"}
	r.pass(context.Background())
	if _, ok := r.resolve("kv-0.kv:9000"); ok {
		t.Error("an address that left every assignment still resolves")
	}
}
