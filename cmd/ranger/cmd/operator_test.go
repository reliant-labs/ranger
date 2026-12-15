package cmd

import (
	"errors"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/internal/config"
)

// loadOperator parses args against the real command's flags and loads the
// typed config the way RunE does, with env as the process environment.
func loadOperator(t *testing.T, env map[string]string, args ...string) *config.OperatorConfig {
	t.Helper()
	for _, k := range []string{
		"RANGER_URL", "RANGER_API_KEY", "RANGER_OPERATOR_ADVERTISE_URL", "RANGER_OPERATOR_NAMESPACES",
		"RANGER_OPERATOR_LEADER_ELECT", "RANGER_OPERATOR_LEASE_NAME", "POD_NAMESPACE", "POD_NAME",
		"RANGER_OPERATOR_RESYNC_INTERVAL", "RANGER_OPERATOR_WORKERS", "RANGER_OPERATOR_ALLOW_JOB_NAMESPACE_OVERRIDE",
		"RANGER_OPERATOR_ADMIN_ADDR", "RANGER_KUBECONFIG", "KUBECONFIG",
	} {
		t.Setenv(k, "")
	}
	for k, v := range env {
		t.Setenv(k, v)
	}
	c := newOperatorCmd(Deps{})
	if err := c.ParseFlags(args); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadOperatorConfig(c)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestOperatorConfigDefaultsFromEnv(t *testing.T) {
	cfg := loadOperator(t, map[string]string{
		"RANGER_URL": "http://ranger:8080", "RANGER_API_KEY": "k", "POD_NAMESPACE": "ranger-system", "POD_NAME": "op-1",
	})
	got, err := resolveOperator(cfg, host("h", nil))
	if err != nil {
		t.Fatal(err)
	}
	if got.RangerURL != "http://ranger:8080" || got.APIKey != "k" || got.LeaseNamespace != "ranger-system" || got.Identity != "op-1" {
		t.Fatalf("unexpected options: %+v", got)
	}
	if !got.LeaderElect || got.LeaseName != "ranger-operator" || got.ResyncInterval != 30*time.Second ||
		got.Workers != 4 || got.AllowJobNamespaceOverride || got.Namespaces != "" || got.Kubeconfig != "" {
		t.Fatalf("unexpected defaults: %+v", got)
	}
}

func TestOperatorConfigFlagsBeatEnv(t *testing.T) {
	cfg := loadOperator(t, map[string]string{
		"RANGER_URL": "http://env", "RANGER_API_KEY": "k", "POD_NAMESPACE": "env-ns", "RANGER_OPERATOR_WORKERS": "2",
	}, "--ranger", "http://flag", "--workers", "8", "--namespaces", "a,b", "--leader-elect=false",
		"--resync-interval", "1m", "--allow-job-namespace-override", "--advertise-url", "https://public")
	got, err := resolveOperator(cfg, host("h", nil))
	if err != nil {
		t.Fatal(err)
	}
	if got.RangerURL != "http://flag" || got.Workers != 8 || got.Namespaces != "a,b" || got.LeaderElect ||
		got.ResyncInterval != time.Minute || !got.AllowJobNamespaceOverride || got.AdvertiseURL != "https://public" {
		t.Fatalf("flags must beat env: %+v", got)
	}
	if got.Identity != "h" {
		t.Fatalf("identity = %q, want the hostname when POD_NAME is unset", got.Identity)
	}
}

func TestOperatorIdentityNeedsPodNameOrHostname(t *testing.T) {
	cfg := loadOperator(t, map[string]string{"RANGER_URL": "http://r", "RANGER_API_KEY": "k"})
	if _, err := resolveOperator(cfg, host("", errors.New("no hostname"))); err == nil {
		t.Fatal("want an error when neither POD_NAME nor the hostname is available")
	}
}

func TestOperatorIsRegistered(t *testing.T) {
	for _, c := range userCommands(Deps{}) {
		if c.Name() == "operator" {
			return
		}
	}
	t.Fatal("ranger operator is not registered in userCommands")
}
