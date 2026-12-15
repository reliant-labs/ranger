package adapter

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"strconv"
	"time"
)

// maxSocketPath is the longest unix socket path the kernel accepts (sun_path
// is 108 bytes on Linux, including the terminating NUL).
const maxSocketPath = 107

// ListenUnix listens on a unix socket at path with file mode mode (e.g.
// 0o660). Whoever can open the socket can use the adapter, so the mode and the
// directory it is in are the access control. A socket file left by a crashed
// adapter is removed — but only when nothing answers on it, so a second
// adapter cannot steal a live one's socket. The listener removes the file
// when closed.
func ListenUnix(ctx context.Context, path string, mode fs.FileMode) (net.Listener, error) {
	if len(path) > maxSocketPath {
		return nil, fmt.Errorf("adapter: socket path %q is %d bytes; unix sockets allow at most %d: use a shorter path", path, len(path), maxSocketPath)
	}
	if fi, err := os.Lstat(path); err == nil {
		if fi.Mode().Type() != fs.ModeSocket {
			return nil, fmt.Errorf("adapter: %s exists and is not a socket; refusing to replace it", path)
		}
		d := net.Dialer{Timeout: time.Second}
		if c, err := d.DialContext(ctx, "unix", path); err == nil {
			_ = c.Close()
			return nil, fmt.Errorf("adapter: another process is serving on %s", path)
		}
		if err := os.Remove(path); err != nil {
			return nil, fmt.Errorf("adapter: remove stale socket %s: %w", path, err)
		}
	}
	var lc net.ListenConfig
	l, err := lc.Listen(ctx, "unix", path)
	if err != nil {
		return nil, fmt.Errorf("adapter: listen on %s: %w", path, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		_ = l.Close()
		return nil, fmt.Errorf("adapter: chmod %s: %w", path, err)
	}
	return l, nil
}

// ParseSocketMode parses an octal file mode such as "0660".
func ParseSocketMode(s string) (fs.FileMode, error) {
	m, err := strconv.ParseUint(s, 8, 32)
	if err != nil || m > 0o777 {
		return 0, fmt.Errorf("adapter: socket mode %q: want an octal permission like 0660", s)
	}
	return fs.FileMode(m), nil
}

// ListenTCP listens on addr. The API has no authentication of its own, so an
// address that is not loopback (an empty host, ":9006", binds every
// interface) is refused unless allowRemote.
func ListenTCP(ctx context.Context, addr string, allowRemote bool) (net.Listener, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("adapter: tcp address %q: %w", addr, err)
	}
	if !allowRemote && !isLoopback(host) {
		return nil, errors.New("adapter: --listen-tcp " + addr + " is not a loopback address; anyone who can reach it could use the adapter (and drain the task). " +
			"Use 127.0.0.1 or [::1], or set --listen-tcp-allow-remote and restrict access with a NetworkPolicy")
	}
	var lc net.ListenConfig
	l, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("adapter: listen on %s: %w", addr, err)
	}
	return l, nil
}

func isLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
