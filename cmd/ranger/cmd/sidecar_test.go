package cmd

import (
	"errors"
	"testing"
	"time"
)

func envMap(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func host(h string, err error) func() (string, error) {
	return func() (string, error) { return h, err }
}

func TestResolveSidecarDefaults(t *testing.T) {
	cfg, err := resolveSidecar(sidecarFlags{appPort: 8080, labels: []string{"a=b", "c=d=e"}}, envMap(map[string]string{
		"RANGER_URL": "http://r:8080", "RANGER_JOB": "cache", "RANGER_API_KEY": "k", "POD_NAME": "pod-1",
		"POD_IP": "10.1.2.3", "RANGER_ZONE": "z",
	}), host("h", nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Target != "http://r:8080" || cfg.APIKey != "k" || cfg.Namespace != "default" || cfg.Name != "cache" ||
		cfg.TaskID != "pod-1" || cfg.Address != "10.1.2.3:8080" || cfg.Zone != "z" ||
		cfg.Labels["a"] != "b" || cfg.Labels["c"] != "d=e" {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestResolveSidecarPrecedence(t *testing.T) {
	env := envMap(map[string]string{
		"RANGER_URL": "http://env", "RANGER_JOB": "envjob", "RANGER_NAMESPACE": "envns", "TASK_ID": "envtask",
		"POD_NAME": "pod", "ADVERTISE_ADDR": "env:1", "POD_IP": "1.2.3.4",
	})
	cfg, err := resolveSidecar(sidecarFlags{ranger: "http://flag", job: "flagjob", namespace: "flagns", taskID: "flagtask", address: "flag:2"}, env, host("h", nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Target != "http://flag" || cfg.Name != "flagjob" || cfg.Namespace != "flagns" || cfg.TaskID != "flagtask" || cfg.Address != "flag:2" {
		t.Fatalf("flags must beat the environment: %+v", cfg)
	}
	cfg, err = resolveSidecar(sidecarFlags{}, env, host("h", nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TaskID != "envtask" || cfg.Address != "env:1" || cfg.Namespace != "envns" {
		t.Fatalf("TASK_ID, ADVERTISE_ADDR and RANGER_NAMESPACE must apply: %+v", cfg)
	}
}

func TestResolveSidecarTaskIDFallsBackToHostname(t *testing.T) {
	cfg, err := resolveSidecar(sidecarFlags{address: "a:1"}, envMap(map[string]string{"RANGER_URL": "http://r", "RANGER_JOB": "j"}), host("myhost", nil))
	if err != nil || cfg.TaskID != "myhost" {
		t.Fatalf("TaskID = %q, %v; want the hostname", cfg.TaskID, err)
	}
}

func TestResolveSidecarErrors(t *testing.T) {
	base := map[string]string{"RANGER_URL": "http://r", "RANGER_JOB": "j", "ADVERTISE_ADDR": "a:1"}
	without := func(k string) map[string]string {
		m := map[string]string{}
		for kk, v := range base {
			if kk != k {
				m[kk] = v
			}
		}
		return m
	}
	podIP := map[string]string{"RANGER_URL": "u", "RANGER_JOB": "j", "POD_IP": "1.2.3.4"}
	for name, tc := range map[string]struct {
		f    sidecarFlags
		env  map[string]string
		host func() (string, error)
	}{
		"no ranger":             {env: without("RANGER_URL"), host: host("h", nil)},
		"no job":                {env: without("RANGER_JOB"), host: host("h", nil)},
		"no address":            {env: without("ADVERTISE_ADDR"), host: host("h", nil)},
		"pod ip without port":   {env: podIP, host: host("h", nil)},
		"port out of range":     {f: sidecarFlags{appPort: 70000}, env: podIP, host: host("h", nil)},
		"no task id, no host":   {env: base, host: host("", errors.New("no hostname"))},
		"label without equals":  {f: sidecarFlags{labels: []string{"nope"}}, env: base, host: host("h", nil)},
		"label with empty name": {f: sidecarFlags{labels: []string{"=v"}}, env: base, host: host("h", nil)},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := resolveSidecar(tc.f, envMap(tc.env), tc.host); err == nil {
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
