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
	_ = l.Close()
	var lc net.ListenConfig
	stale, err := lc.Listen(ctx, "unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	stale.(*net.UnixListener).SetUnlinkOnClose(false)
	_ = stale.Close()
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

// TestListenUnixCloseKeepsASuccessorsSocket: Close removes only the socket
// this listener created, never one a later adapter bound at the same path.
func TestListenUnixCloseKeepsASuccessorsSocket(t *testing.T) {
	ctx := context.Background()
	sock := filepath.Join(shortDir(t), "s.sock")
	l1, err := adapter.ListenUnix(ctx, sock, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(sock); err != nil {
		t.Fatal(err)
	}
	l2, err := adapter.ListenUnix(ctx, sock, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	_ = l1.Close()
	if _, err := os.Lstat(sock); err != nil {
		t.Fatalf("closing the first listener removed the second one's socket: %v", err)
	}
	if got := l2.Addr().String(); got != sock {
		t.Fatalf("Addr() = %q, want the final path %q", got, sock)
	}
}

// TestListenUnixParentDir: a parent directory other users could write to
// (so replace the socket in) is refused, unless it is sticky or the caller
// says the directory is shared on purpose.
func TestListenUnixParentDir(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		mode     os.FileMode
		override bool
		refused  bool
	}{
		{"world-writable", 0o777, false, true},
		{"group-writable", 0o775, false, true},
		{"sticky world-writable", 0o777 | os.ModeSticky, false, false},
		{"private", 0o755, false, false},
		{"world-writable with override", 0o777, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := shortDir(t)
			if err := os.Chmod(dir, tc.mode); err != nil {
				t.Fatal(err)
			}
			var opts []adapter.UnixOption
			if tc.override {
				opts = append(opts, adapter.AllowSharedSocketDir())
			}
			l, err := adapter.ListenUnix(ctx, filepath.Join(dir, "s.sock"), 0o660, opts...)
			if l != nil {
				_ = l.Close()
			}
			if tc.refused {
				if err == nil || !strings.Contains(err.Error(), "--allow-shared-socket-dir") || !strings.Contains(err.Error(), "writable") {
					t.Fatalf("err = %v, want a refusal naming the writable directory and --allow-shared-socket-dir", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestListenUnixStagingPathTooLong: the staging directory sits beside the
// socket, so a path just under the limit can still not be staged.
func TestListenUnixStagingPathTooLong(t *testing.T) {
	dir := shortDir(t)
	// 94 bytes of directory: "<dir>/s" fits (96), "<dir>/.ra-NNNN/s" does not.
	dir = filepath.Join(dir, strings.Repeat("d", 93-len(dir)))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "s")
	if len(sock) > 107 {
		t.Fatalf("final path is %d bytes", len(sock))
	}
	_, err := adapter.ListenUnix(context.Background(), sock, 0o600)
	if err == nil || !strings.Contains(err.Error(), "staging") {
		t.Fatalf("err = %v, want a clear staging-path error", err)
	}
}
