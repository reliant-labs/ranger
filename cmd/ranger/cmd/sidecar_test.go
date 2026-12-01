package cmd

import (
	"errors"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/internal/config"
)

func host(h string, err error) func() (string, error) {
	return func() (string, error) { return h, err }
}

// loadSidecar parses args against the real command's flags and loads the
// typed config the way RunE does, with env as the process environment.
func loadSidecar(t *testing.T, env map[string]string, args ...string) *config.SidecarConfig {
	t.Helper()
	for _, k := range []string{"RANGER_URL", "RANGER_JOB", "RANGER_NAMESPACE", "RANGER_API_KEY", "TASK_ID", "POD_NAME", "ADVERTISE_ADDR", "POD_IP", "RANGER_ZONE"} {
		t.Setenv(k, "")
	}
	for k, v := range env {
		t.Setenv(k, v)
	}
	c := newSidecarCmd(Deps{})
	if err := c.ParseFlags(args); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadSidecarConfig(c)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestSidecarConfigDefaultsFromEnv(t *testing.T) {
	cfg := loadSidecar(t, map[string]string{
		"RANGER_URL": "http://r:8080", "RANGER_JOB": "cache", "RANGER_API_KEY": "k", "POD_NAME": "pod-1",
		"POD_IP": "10.1.2.3", "RANGER_ZONE": "z",
	}, "--app-port", "8080")
	got, err := resolveSidecar(cfg, []string{"a=b", "c=d=e"}, host("h", nil))
	if err != nil {
		t.Fatal(err)
	}
	if got.Target != "http://r:8080" || got.APIKey != "k" || got.Namespace != "default" || got.Name != "cache" ||
		got.TaskID != "pod-1" || got.Address != "10.1.2.3:8080" || got.Zone != "z" ||
		got.Labels["a"] != "b" || got.Labels["c"] != "d=e" {
		t.Fatalf("unexpected config: %+v", got)
	}
	if got.DrainTimeout != 30*time.Second || got.Linger != 2*time.Second || got.HealthAddr != ":9004" ||
		got.AppReadyInterval != time.Second || got.AppUnreadyDrain != 0 || got.DrainAllowRemote {
		t.Fatalf("unexpected defaults: %+v", got)
	}
}

func TestSidecarConfigFlagsBeatEnvAndTaskIDOrder(t *testing.T) {
	env := map[string]string{
		"RANGER_URL": "http://env", "RANGER_JOB": "envjob", "RANGER_NAMESPACE": "envns", "TASK_ID": "envtask",
		"POD_NAME": "pod", "ADVERTISE_ADDR": "env:1", "POD_IP": "1.2.3.4",
	}
	got, err := resolveSidecar(loadSidecar(t, env, "--ranger", "http://flag", "--job", "flagjob", "--namespace", "flagns",
		"--task-id", "flagtask", "--address", "flag:2", "--drain-timeout", "5s"), nil, host("h", nil))
	if err != nil {
		t.Fatal(err)
	}
	if got.Target != "http://flag" || got.Name != "flagjob" || got.Namespace != "flagns" || got.TaskID != "flagtask" ||
		got.Address != "flag:2" || got.DrainTimeout != 5*time.Second {
		t.Fatalf("flags must beat the environment: %+v", got)
	}
	got, err = resolveSidecar(loadSidecar(t, env), nil, host("h", nil))
	if err != nil {
		t.Fatal(err)
	}
	if got.TaskID != "envtask" || got.Address != "env:1" || got.Namespace != "envns" {
		t.Fatalf("TASK_ID must beat POD_NAME, ADVERTISE_ADDR and RANGER_NAMESPACE must apply: %+v", got)
	}
}

func TestSidecarTaskIDFallsBackToHostname(t *testing.T) {
	cfg := loadSidecar(t, map[string]string{"RANGER_URL": "http://r", "RANGER_JOB": "j"}, "--address", "a:1")
	got, err := resolveSidecar(cfg, nil, host("myhost", nil))
	if err != nil || got.TaskID != "myhost" {
		t.Fatalf("TaskID = %q, %v; want the hostname", got.TaskID, err)
	}
}

func TestSidecarConfigRequiresRangerAndJob(t *testing.T) {
	for _, env := range []map[string]string{{"RANGER_JOB": "j"}, {"RANGER_URL": "http://r"}} {
		for _, k := range []string{"RANGER_URL", "RANGER_JOB"} {
			t.Setenv(k, env[k])
		}
		c := newSidecarCmd(Deps{})
		if err := c.ParseFlags(nil); err != nil {
			t.Fatal(err)
		}
		if _, err := config.LoadSidecarConfig(c); err == nil {
			t.Fatalf("env %v: want a required-field error", env)
		}
	}
}

func TestResolveSidecarErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg    *config.SidecarConfig
		labels []string
		host   func() (string, error)
	}{
		"pod ip without port":   {cfg: &config.SidecarConfig{TaskId: "t", PodIp: "1.2.3.4"}, host: host("h", nil)},
		"port without pod ip":   {cfg: &config.SidecarConfig{TaskId: "t", AppPort: 80}, host: host("h", nil)},
		"no address at all":     {cfg: &config.SidecarConfig{TaskId: "t"}, host: host("h", nil)},
		"port out of range":     {cfg: &config.SidecarConfig{TaskId: "t", PodIp: "1.2.3.4", AppPort: 70000}, host: host("h", nil)},
		"no task id, no host":   {cfg: &config.SidecarConfig{Address: "a:1"}, host: host("", errors.New("no hostname"))},
		"label without equals":  {cfg: &config.SidecarConfig{TaskId: "t", Address: "a:1"}, labels: []string{"nope"}, host: host("h", nil)},
		"label with empty name": {cfg: &config.SidecarConfig{TaskId: "t", Address: "a:1"}, labels: []string{"=v"}, host: host("h", nil)},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := resolveSidecar(tc.cfg, tc.labels, tc.host); err == nil {
				t.Fatal("want an error")
			}
		})
	}
}

func TestSidecarCommandRegisteredWithDocumentedDefaults(t *testing.T) {
	c := newSidecarCmd(Deps{})
	for flag, want := range map[string]string{"drain-timeout": (30 * time.Second).String(), "linger": (2 * time.Second).String(), "health-addr": ":9004"} {
		f := c.Flags().Lookup(flag)
		if f == nil || f.DefValue != want {
			t.Errorf("--%s default = %v, want %s", flag, f, want)
		}
	}
	if c.Flags().Lookup("api-key") != nil {
		t.Error("the API key must not have a flag")
	}
	found := false
	for _, u := range userCommands(Deps{}) {
		found = found || u.Name() == "sidecar"
	}
	if !found {
		t.Error("sidecar is not registered in userCommands")
	}
}

func TestSidecarDrainAllowRemoteFlagAndEnv(t *testing.T) {
	base := map[string]string{"RANGER_URL": "http://r", "RANGER_JOB": "j", "POD_NAME": "p", "ADVERTISE_ADDR": "a:1"}
	for name, tc := range map[string]struct {
		env  map[string]string
		args []string
	}{
		"flag": {base, []string{"--drain-allow-remote"}},
		"env":  {map[string]string{"RANGER_URL": "http://r", "RANGER_JOB": "j", "POD_NAME": "p", "ADVERTISE_ADDR": "a:1", "RANGER_DRAIN_ALLOW_REMOTE": "true"}, nil},
	} {
		got, err := resolveSidecar(loadSidecar(t, tc.env, tc.args...), nil, host("h", nil))
		if err != nil || !got.DrainAllowRemote {
			t.Errorf("%s: DrainAllowRemote = %v (err %v), want true", name, got.DrainAllowRemote, err)
		}
	}
}
