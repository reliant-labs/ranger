package adapter_test

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"unsafe"

	"github.com/reliant-labs/ranger/internal/adapter"
)

// dirEvents returns "<mask>:<name>" for every inotify event queued on dir
// since fd was created.
func dirEvents(t *testing.T, fd int) map[string]uint32 {
	t.Helper()
	out := map[string]uint32{}
	buf := make([]byte, 16<<10)
	for {
		n, err := syscall.Read(fd, buf)
		if err != nil || n <= 0 {
			return out
		}
		for off := 0; off+syscall.SizeofInotifyEvent <= n; {
			ev := (*syscall.InotifyEvent)(unsafe.Pointer(&buf[off]))
			name := ""
			if ev.Len > 0 {
				b := buf[off+syscall.SizeofInotifyEvent : off+syscall.SizeofInotifyEvent+int(ev.Len)]
				for i, c := range b {
					if c == 0 {
						b = b[:i]
						break
					}
				}
				name = string(b)
			}
			out[name] |= ev.Mask
			off += syscall.SizeofInotifyEvent + int(ev.Len)
		}
	}
}

// TestListenUnixNeverBindsTheFinalPath: the socket is created inside a
// private directory and moved into place, so under a permissive umask it
// never exists at its final path with a mode wider than requested.
func TestListenUnixNeverBindsTheFinalPath(t *testing.T) { //nolint:paralleltest // process-wide umask
	old := syscall.Umask(0)
	defer syscall.Umask(old)

	dir := shortDir(t)
	fd, err := syscall.InotifyInit1(syscall.IN_NONBLOCK | syscall.IN_CLOEXEC)
	if err != nil {
		t.Skipf("inotify: %v", err)
	}
	defer syscall.Close(fd)
	if _, err := syscall.InotifyAddWatch(fd, dir, syscall.IN_CREATE|syscall.IN_MOVED_TO); err != nil {
		t.Skipf("inotify watch: %v", err)
	}

	sock := filepath.Join(dir, "a.sock")
	l, err := adapter.ListenUnix(context.Background(), sock, 0o660)
	if err != nil {
		t.Fatal(err)
	}
	ev := dirEvents(t, fd)
	if ev["a.sock"]&syscall.IN_CREATE != 0 {
		t.Fatalf("the socket was created at its final path (events %v): it exists there with the umask's mode until chmod", ev)
	}
	if ev["a.sock"]&syscall.IN_MOVED_TO == 0 {
		t.Fatalf("the socket was not moved into place (events %v)", ev)
	}
	if fi, err := os.Stat(sock); err != nil || fi.Mode().Perm() != 0o660 {
		t.Fatalf("socket mode = %v (%v), want 0660", fi.Mode().Perm(), err)
	}
	_ = l.Close()
	if es, _ := os.ReadDir(dir); len(es) != 0 {
		t.Fatalf("leftovers after Close: %v", es)
	}
}
