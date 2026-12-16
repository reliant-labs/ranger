package adapter

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// maxSocketPath is the longest unix socket path the kernel accepts (sun_path
// is 108 bytes on Linux, including the terminating NUL).
const maxSocketPath = 107

// UnixOption tunes ListenUnix.
type UnixOption func(*unixOpts)

type unixOpts struct{ allowSharedDir bool }

// AllowSharedSocketDir accepts a socket directory that other users can write
// to. ListenUnix refuses one by default, because whoever can write the
// directory can replace the socket. Needed for a Kubernetes emptyDir, which
// is world-writable but mounted only by the pod's own containers.
func AllowSharedSocketDir() UnixOption { return func(o *unixOpts) { o.allowSharedDir = true } }

// ListenUnix listens on a unix socket at path with file mode mode (e.g.
// 0o660). Whoever can open the socket can use the adapter, so the mode and the
// directory it is in are the access control: a directory that group or other
// can write (without the sticky bit) is refused unless AllowSharedSocketDir,
// since anyone there could replace the socket. A socket file left by a
// crashed adapter is removed — but only when nothing answers on it, so a
// second adapter cannot steal a live one's socket.
//
// The socket is bound inside a private 0700 directory beside path, given its
// mode there, and only then renamed to path, so it never exists at path with
// the umask's mode. The listener removes the file when closed, but only if it
// is still the socket this call created.
func ListenUnix(ctx context.Context, path string, mode fs.FileMode, opts ...UnixOption) (net.Listener, error) {
	var o unixOpts
	for _, opt := range opts {
		opt(&o)
	}
	if len(path) > maxSocketPath {
		return nil, fmt.Errorf("adapter: socket path %q is %d bytes; unix sockets allow at most %d: use a shorter path", path, len(path), maxSocketPath)
	}
	parent := filepath.Dir(path)
	pi, err := os.Stat(parent)
	if err != nil {
		return nil, fmt.Errorf("adapter: socket directory: %w", err)
	}
	if !o.allowSharedDir && pi.Mode().Perm()&0o022 != 0 && pi.Mode()&fs.ModeSticky == 0 {
		return nil, fmt.Errorf("adapter: socket directory %s (mode %04o) is writable by group or others, so another user could replace the socket; "+
			"use a directory only this user can write, or set --allow-shared-socket-dir if it is shared on purpose (a Kubernetes emptyDir is)", parent, pi.Mode().Perm())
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

	stage, err := os.MkdirTemp(parent, ".ra-")
	if err != nil {
		return nil, fmt.Errorf("adapter: create a private directory in %s for the socket: %w", parent, err)
	}
	defer func() { _ = os.RemoveAll(stage) }()
	staged := filepath.Join(stage, "s")
	if len(staged) > maxSocketPath {
		return nil, fmt.Errorf("adapter: staging path %q for the socket is %d bytes; unix sockets allow at most %d: use a shorter socket directory", staged, len(staged), maxSocketPath)
	}
	var lc net.ListenConfig
	l, err := lc.Listen(ctx, "unix", staged)
	if err != nil {
		return nil, fmt.Errorf("adapter: listen on %s: %w", path, err)
	}
	ul := l.(*net.UnixListener)
	ul.SetUnlinkOnClose(false)
	if err := os.Chmod(staged, mode); err != nil {
		_ = l.Close()
		return nil, fmt.Errorf("adapter: chmod %s: %w", path, err)
	}
	if err := os.Rename(staged, path); err != nil {
		_ = l.Close()
		return nil, fmt.Errorf("adapter: move the socket to %s: %w", path, err)
	}
	fi, err := os.Lstat(path)
	if err != nil {
		_ = l.Close()
		return nil, fmt.Errorf("adapter: stat %s: %w", path, err)
	}
	return &unixListener{UnixListener: ul, path: path, created: fi}, nil
}

// unixListener removes its socket file on Close, unless the path no longer
// holds the socket it created (a later adapter's socket is not ours to
// delete).
type unixListener struct {
	*net.UnixListener
	path    string
	created fs.FileInfo
}

func (l *unixListener) Addr() net.Addr { return &net.UnixAddr{Name: l.path, Net: "unix"} }

func (l *unixListener) Close() error {
	err := l.UnixListener.Close()
	if fi, serr := os.Lstat(l.path); serr == nil && os.SameFile(fi, l.created) {
		_ = os.Remove(l.path)
	}
	return err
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
	// The name may resolve to something that is not loopback ("localhost"
	// from an odd hosts file): what was bound is what counts.
	if ta, ok := l.Addr().(*net.TCPAddr); !allowRemote && (!ok || !ta.IP.IsLoopback()) {
		_ = l.Close()
		return nil, errors.New("adapter: --listen-tcp " + addr + " bound " + l.Addr().String() + ", which is not a loopback address; " +
			"use 127.0.0.1 or [::1], or set --listen-tcp-allow-remote and restrict access with a NetworkPolicy")
	}
	return l, nil
}

func isLoopback(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
