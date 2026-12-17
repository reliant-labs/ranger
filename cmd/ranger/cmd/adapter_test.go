package cmd

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/internal/adapter"
	"github.com/reliant-labs/ranger/internal/config"
)

// loadAdapter parses args against the real command's flags and loads the
// typed config the way RunE does, with env as the process environment.
func loadAdapter(t *testing.T, env map[string]string, args ...string) *config.AdapterConfig {
	t.Helper()
	for _, k := range []string{"RANGER_URL", "RANGER_JOB", "RANGER_NAMESPACE", "RANGER_API_KEY", "RANGER_ADAPTER_MODE", "TASK_ID", "POD_NAME", "ADVERTISE_ADDR", "POD_IP", "RANGER_ZONE"} {
		t.Setenv(k, "")
	}
	for k, v := range env {
		t.Setenv(k, v)
	}
	c := newAdapterCmd(Deps{})
	if err := c.ParseFlags(args); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadAdapterConfig(c)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestAdapterConfigRangeletFromEnv(t *testing.T) {
	cfg := loadAdapter(t, map[string]string{
		"RANGER_URL": "http://r:8080", "RANGER_JOB": "cache", "RANGER_API_KEY": "k", "POD_NAME": "pod-1", "POD_IP": "10.1.2.3",
	}, "--mode", "rangelet", "--app-port", "8000", "--label", "a=b")
	got, err := resolveAdapter(cfg, []string{"a=b"}, host("h", nil))
	if err != nil {
		t.Fatal(err)
	}
	if got.Mode != adapter.ModeRangelet || got.Ranger.Target != "http://r:8080" || got.Ranger.APIKey != "k" ||
		got.Ranger.Job.Namespace != "default" || got.Ranger.Job.Name != "cache" ||
		got.TaskID != "pod-1" || got.Address != "10.1.2.3:8000" || got.Labels["a"] != "b" {
		t.Fatalf("unexpected config: %+v", got)
	}
	if got.Picker != "rendezvous" || got.HotPicker != "random" || got.DrainTimeout != 30*time.Second || got.Linger != 2*time.Second ||
		got.HandleTTL != 10*time.Minute || got.MaxHandles != 65536 || got.MaxWatchers != 64 || got.AutoStart || got.ReportLoad {
		t.Fatalf("unexpected defaults: %+v", got)
	}
	if _, err := adapter.New(got, nil); err != nil {
		t.Fatalf("the resolved config is not valid: %v", err)
	}
}

func TestAdapterConfigRouterNeedsNoIdentity(t *testing.T) {
	cfg := loadAdapter(t, map[string]string{"RANGER_URL": "http://r", "RANGER_JOB": "j", "RANGER_ADAPTER_MODE": "router"}, "--report-load")
	got, err := resolveAdapter(cfg, nil, host("", nil))
	if err != nil || got.TaskID != "" || !got.ReportLoad {
		t.Fatalf("router config = %+v, %v", got, err)
	}
	if _, err := resolveAdapter(cfg, []string{"a=b"}, host("h", nil)); err == nil {
		t.Fatal("--label accepted in router mode")
	}
}

func TestAdapterCommandRegisteredWithDocumentedDefaults(t *testing.T) {
	c := newAdapterCmd(Deps{})
	for flag, want := range map[string]string{"socket": "/run/ranger/adapter.sock", "socket-mode": "0660", "allow-shared-socket-dir": "false", "admin-addr": ":9005", "picker": "rendezvous", "hot-picker": "random"} {
		if f := c.Flags().Lookup(flag); f == nil || f.DefValue != want {
			t.Errorf("--%s default = %v, want %s", flag, f, want)
		}
	}
	if c.Flags().Lookup("api-key") != nil {
		t.Error("the API key must not have a flag")
	}
	found := false
	for _, u := range userCommands(Deps{}) {
		found = found || u.Name() == "adapter"
	}
	if !found {
		t.Error("adapter is not registered in userCommands")
	}
}

// TestAdapterListenersSocketDirAndTCPPlacement: a world-writable socket
// directory is refused without --allow-shared-socket-dir; a loopback TCP
// listener is Host-checked (Loopback) and an allow-remote one is not.
func TestAdapterListenersSocketDirAndTCPPlacement(t *testing.T) {
	env := map[string]string{"RANGER_URL": "http://r", "RANGER_JOB": "j", "RANGER_ADAPTER_MODE": "router"}
	dir, err := os.MkdirTemp("", "rc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "a.sock")

	cfg := loadAdapter(t, env, "--socket", sock, "--admin-addr", "")
	if _, err := adapterListeners(context.Background(), cfg); err == nil || !strings.Contains(err.Error(), "--allow-shared-socket-dir") {
		t.Fatalf("a world-writable socket directory: %v, want a refusal naming the flag", err)
	}

	cfg = loadAdapter(t, env, "--socket", sock, "--allow-shared-socket-dir", "--listen-tcp", "127.0.0.1:0", "--admin-addr", "")
	l, err := adapterListeners(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(l.API) != 1 || len(l.Loopback) != 1 {
		t.Fatalf("listeners = %d API, %d loopback; want the socket in API and the loopback TCP listener in Loopback", len(l.API), len(l.Loopback))
	}
	for _, lis := range append(l.API, l.Loopback...) {
		_ = lis.Close()
	}

	cfg = loadAdapter(t, env, "--socket", "", "--listen-tcp", ":0", "--listen-tcp-allow-remote", "--admin-addr", "")
	l, err = adapterListeners(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(l.API) != 1 || len(l.Loopback) != 0 {
		t.Fatalf("allow-remote listener: %d API, %d loopback; want it in API (a remote client has a remote Host)", len(l.API), len(l.Loopback))
	}
	_ = l.API[0].Close()
}
