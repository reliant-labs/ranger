package adapter_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/reliant-labs/ranger/internal/adapter"
)

func TestListenUnixModeAndStaleSocket(t *testing.T) {
	ctx := context.Background()
	sock := filepath.Join(shortDir(t), "s.sock")
	l, err := adapter.ListenUnix(ctx, sock, 0o660)
	if err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(sock)
	if err != nil || fi.Mode().Perm() != 0o660 {
		t.Fatalf("socket mode = %v (%v), want 0660", fi.Mode().Perm(), err)
	}
	// A live socket is not taken over.
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	if _, err := adapter.ListenUnix(ctx, sock, 0o660); err == nil || !strings.Contains(err.Error(), "another process") {
		t.Fatalf("second listener on a live socket: %v", err)
	}
	// A stale socket file (its listener gone without unlinking) is replaced.
	ul := l.(*net.UnixListener)
	ul.SetUnlinkOnClose(false)
	_ = ul.Close()
	if _, err := os.Stat(sock); err != nil {
		t.Fatal("expected the stale socket file to remain")
	}
	l2, err := adapter.ListenUnix(ctx, sock, 0o600)
	if err != nil {
		t.Fatalf("stale socket not replaced: %v", err)
	}
	_ = l2.Close()
	if _, err := os.Stat(sock); !os.IsNotExist(err) {
		t.Fatal("closing the listener must remove the socket file")
	}
}

func TestListenUnixRefusals(t *testing.T) {
	ctx := context.Background()
	dir := shortDir(t)
	regular := filepath.Join(dir, "file")
	if err := os.WriteFile(regular, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := adapter.ListenUnix(ctx, regular, 0o660); err == nil {
		t.Fatal("replaced a regular file")
	}
	long := filepath.Join(dir, strings.Repeat("x", 120))
	if _, err := adapter.ListenUnix(ctx, long, 0o660); err == nil || !strings.Contains(err.Error(), "at most 107") {
		t.Fatalf("long path: %v", err)
	}
}

func TestParseSocketMode(t *testing.T) {
	if m, err := adapter.ParseSocketMode("0660"); err != nil || m != 0o660 {
		t.Fatalf("0660 = %v, %v", m, err)
	}
	for _, bad := range []string{"", "rw", "0999", "1777"} {
		if _, err := adapter.ParseSocketMode(bad); err == nil {
			t.Errorf("ParseSocketMode(%q) accepted", bad)
		}
	}
}

func TestListenTCPLoopbackOnly(t *testing.T) {
	ctx := context.Background()
	for _, addr := range []string{":0", "0.0.0.0:0", "[::]:0"} {
		if l, err := adapter.ListenTCP(ctx, addr, false); err == nil {
			_ = l.Close()
			t.Errorf("ListenTCP(%q) without allow-remote accepted", addr)
		}
	}
	for _, addr := range []string{"127.0.0.1:0", "localhost:0"} {
		l, err := adapter.ListenTCP(ctx, addr, false)
		if err != nil {
			t.Errorf("ListenTCP(%q): %v", addr, err)
			continue
		}
		_ = l.Close()
	}
	l, err := adapter.ListenTCP(ctx, ":0", true)
	if err != nil {
		t.Fatalf("ListenTCP(:0, allow remote): %v", err)
	}
	_ = l.Close()
}
