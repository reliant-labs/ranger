package adapter_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/reliant-labs/ranger/internal/adapter"
	"github.com/reliant-labs/ranger/internal/jobinfo"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

func TestLoopbackHostsOnly(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	h := adapter.LoopbackHostsOnly(ok)
	for host, want := range map[string]int{
		"127.0.0.1:9006":      http.StatusNoContent,
		"127.0.0.1":           http.StatusNoContent,
		"localhost:9006":      http.StatusNoContent,
		"localhost":           http.StatusNoContent,
		"LocalHost:1":         http.StatusNoContent,
		"[::1]:9006":          http.StatusNoContent,
		"[::1]":               http.StatusNoContent,
		"127.1.2.3:80":        http.StatusNoContent,
		"evil.example:9006":   http.StatusForbidden,
		"evil.example":        http.StatusForbidden,
		"localhost.evil.com":  http.StatusForbidden,
		"127.0.0.1.evil.com":  http.StatusForbidden,
		"10.0.0.1:9006":       http.StatusForbidden,
		"[2001:db8::1]:9006":  http.StatusForbidden,
		"0.0.0.0:9006":        http.StatusForbidden,
		"":                    http.StatusForbidden,
		"127.0.0.1:9006:80":   http.StatusForbidden,
		"user@127.0.0.1:9006": http.StatusForbidden,
	} {
		r := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/ranger.adapter.v1.RangeletService/Drain", nil)
		r.Host = host
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("Host %q: status %d, want %d", host, w.Code, want)
		}
	}
}

// TestRunGuardsLoopbackListenersOnly: a request to the TCP listener with a
// foreign Host (DNS rebinding) is refused; the same request to the unix
// socket, whose Host is arbitrary, is served.
func TestRunGuardsLoopbackListenersOnly(t *testing.T) {
	fake := rangertest.New(t)
	a, err := adapter.New(adapter.Config{
		Mode: adapter.ModeRouter, Ranger: fake.Config(),
		JobInfo: func(context.Context) (jobinfo.Info, error) { return jobinfo.Info{JobID: "job-1"}, nil },
	}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	sock := filepath.Join(shortDir(t), "a.sock")
	unix, err := adapter.ListenUnix(ctx, sock, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tcp, err := adapter.ListenTCP(ctx, "127.0.0.1:0", false)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- a.Run(ctx, adapter.Listeners{API: []net.Listener{unix}, Loopback: []net.Listener{tcp}})
	}()
	t.Cleanup(func() { cancel(); <-done })

	status := func(c *http.Client, url, host string) int {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url+"/ranger.adapter.v1.RouterService/Route", strings.NewReader("{}"))
		req.Host = host
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}
	base := "http://" + tcp.Addr().String()
	if got := status(http.DefaultClient, base, "evil.example:9006"); got != http.StatusForbidden {
		t.Errorf("TCP with a foreign Host: %d, want 403", got)
	}
	if got := status(http.DefaultClient, base, ""); got == http.StatusForbidden {
		t.Errorf("TCP with the dialed Host was refused")
	}
	if got := status(unixClient(sock), "http://adapter", "evil.example"); got == http.StatusForbidden {
		t.Errorf("the unix socket must not be Host-checked")
	}
}
