package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/apikey"
	"github.com/reliant-labs/forge/pkg/migratekit"
	"github.com/reliant-labs/forge/pkg/pgtest"
	"github.com/reliant-labs/forge/pkg/serverkit"
	"github.com/reliant-labs/forge/pkg/testkit"

	forgedb "github.com/reliant-labs/ranger/db"
	"github.com/reliant-labs/ranger/internal/store"
)

// newAdminKey is a key as `ranger apikey generate` makes one, its lookup
// prefix, and what follows the prefix, which no message may carry any of.
func newAdminKey(t *testing.T) (key, prefix, secret string) {
	t.Helper()
	key, err := apikey.Generate()
	if err != nil {
		t.Fatal(err)
	}
	prefix, err = apikey.LookupPrefix(key)
	if err != nil {
		t.Fatal(err)
	}
	return key, prefix, strings.TrimPrefix(key, apikey.KeyPrefix+prefix)
}

func TestBootstrapAdminKeyFromEnvironment(t *testing.T) {
	// t.Setenv restores what was there; Unsetenv then removes it for the test.
	t.Setenv(bootstrapKeyEnv, "")
	if err := os.Unsetenv(bootstrapKeyEnv); err != nil {
		t.Fatal(err)
	}
	if key, _, err := bootstrapAdminKey(); key != "" || err != nil {
		t.Fatalf("unset: %q, %v; want off", key, err)
	}

	testAdminKey, _, testAdminSecret := newAdminKey(t)
	t.Setenv(bootstrapSourceEnv, "Secret ranger-admin, key RANGER_API_KEY")
	for name, value := range map[string]string{
		"set but empty":    "",
		"not a key":        "hunter2-hunter2-hunter2",
		"trailing newline": testAdminKey + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(bootstrapKeyEnv, value)
			key, _, err := bootstrapAdminKey()
			if err == nil || key != "" {
				t.Fatalf("got %q, %v; want a refusal", key, err)
			}
			for _, want := range []string{"Secret ranger-admin, key RANGER_API_KEY", "ranger apikey generate"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%v does not mention %q", err, want)
				}
			}
			if strings.Contains(err.Error(), "hunter2") || strings.Contains(err.Error(), testAdminSecret) {
				t.Errorf("the message quotes the value: %v", err)
			}
		})
	}

	t.Setenv(bootstrapKeyEnv, testAdminKey)
	if key, _, err := bootstrapAdminKey(); key != testAdminKey || err != nil {
		t.Fatalf("valid: %q, %v", key, err)
	}
}

// The server refuses a bad setting before it waits for anything: the database
// named here does not exist.
func TestServerRefusesABadBootstrapAdminKey(t *testing.T) {
	testAdminKey, _, testAdminSecret := newAdminKey(t)
	for _, value := range []string{"", "fk_" + strings.Repeat("a", 32), testAdminKey + " "} {
		t.Setenv(bootstrapKeyEnv, value)
		started := time.Now()
		out, errOut, err := run(t, "postgres://nobody@127.0.0.1:1/none?sslmode=disable", "server")
		if err == nil || !strings.Contains(err.Error(), bootstrapKeyEnv) {
			t.Fatalf("server with %d characters: %v; want it refused by name", len(value), err)
		}
		if took := time.Since(started); took > 10*time.Second {
			t.Errorf("refusing took %s", took)
		}
		if all := out + errOut + err.Error(); strings.Contains(all, testAdminSecret) {
			t.Errorf("the key was echoed:\n%s", all)
		}
	}
}

// `ranger server` against a database whose schema is not there yet: it is not
// ready until the key is registered, then the key is an admin's.
func TestServerRegistersTheBootstrapAdminKey(t *testing.T) {
	testkit.Slow(t, "boots an embedded postgres and the server")
	dsn, cleanup, err := pgtest.NewURL()
	if err != nil {
		t.Fatalf("test postgres: %v", err)
	}
	t.Cleanup(cleanup)

	port, err := pgtest.ReserveLoopbackPort()
	if err != nil {
		t.Fatal(err)
	}
	testAdminKey, _, _ := newAdminKey(t)
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("PORT", strconv.Itoa(int(port)))
	t.Setenv("PPROF_ADDR", "127.0.0.1:0")
	t.Setenv("PRE_STOP_DELAY", "-1ns")
	t.Setenv(bootstrapKeyEnv, testAdminKey)

	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	root := newRootCmd(Deps{})
	root.SetArgs([]string{"server"})
	go func() { done <- root.ExecuteContext(ctx) }()
	t.Cleanup(func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("server: %v", err)
			}
		case <-time.After(time.Minute):
			t.Error("the server did not stop")
		}
	})

	url := "http://127.0.0.1:" + strconv.Itoa(int(port))
	listJobs := func() int {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/services.jobs.v1.JobsService/ListJobs", strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-API-Key", testAdminKey)
		return status(req)
	}
	ready := func() int {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/readyz", nil)
		if err != nil {
			t.Fatal(err)
		}
		return status(req)
	}
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(time.Minute); !ok(); time.Sleep(50 * time.Millisecond) {
			select {
			case err := <-done:
				done <- err
				t.Fatalf("waiting for %s: the server exited: %v", what, err)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}

	// No schema, so nothing to register into: up, and not ready, saying why.
	waitFor("/readyz to name the registration", func() bool {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/readyz", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode == http.StatusOK {
			t.Fatal("ready before the schema exists, so without the key")
		}
		return strings.Contains(string(body), "bootstrap admin key")
	})
	m, err := migratekit.Open(migratekit.Options{FS: forgedb.Source(), Dir: forgedb.SourceDir, DSN: dsn})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close() }()
	if _, err := m.Up(); err != nil {
		t.Fatal(err)
	}
	waitFor("readiness", func() bool { return ready() == http.StatusOK })
	if code := listJobs(); code != http.StatusOK {
		t.Fatalf("ListJobs with the bootstrap key = %d, want 200", code)
	}
}

// status is the response's status code, 0 when there is none.
func status(req *http.Request) int {
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

// Every outcome is logged with the lookup prefix and nothing else of the key.
func TestRegisterBootstrapAdminKeyLogsNoKeyMaterial(t *testing.T) {
	testkit.Slow(t, "boots an embedded postgres and migrates it")
	db, dsn, cleanup, err := pgtest.NewFromTemplate("ranger-cli-bootstrap", func(_ *sql.DB, dsn string) error {
		m, err := migratekit.Open(migratekit.Options{FS: forgedb.Source(), Dir: forgedb.SourceDir, DSN: dsn})
		if err != nil {
			return err
		}
		defer func() { _ = m.Close() }()
		_, err = m.Up()
		return err
	})
	if err != nil {
		t.Fatalf("migrated database: %v", err)
	}
	t.Cleanup(cleanup)

	testAdminKey, keyPrefix, testAdminSecret := newAdminKey(t)
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	cfg := serverkit.Config{DatabaseURL: dsn, DBConnectTimeout: 30 * time.Second}
	register := func() error {
		return registerBootstrapAdminKey(t.Context(), cfg, logger, testAdminKey, "Secret s, key k")
	}
	exec := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(t.Context(), query); err != nil {
			t.Fatal(err)
		}
	}
	for _, step := range []struct{ before, want string }{
		{"", "bootstrap admin key registered"},
		{"", "bootstrap admin key present"},
		{"UPDATE api_keys SET revoked_at = now()", "revoked or expired"},
	} {
		if step.before != "" {
			exec(step.before)
		}
		logs.Reset()
		if err := register(); err != nil {
			t.Fatalf("%s: %v", step.want, err)
		}
		if got := logs.String(); !strings.Contains(got, step.want) || !strings.Contains(got, `"prefix":"`+keyPrefix+`"`) || strings.Contains(got, testAdminSecret) {
			t.Errorf("want %q with the prefix only, logged:\n%s", step.want, got)
		}
	}

	exec("UPDATE api_keys SET key_hash = 'another'")
	logs.Reset()
	err = register()
	if err == nil || !strings.Contains(err.Error(), "Secret s, key k") || strings.Contains(err.Error()+logs.String(), testAdminSecret) {
		t.Errorf("clash: %v; want a refusal naming the Secret and no key material", err)
	}

	// The database going wrong is retried until the deadline, and logged.
	exec("DROP TABLE api_keys CASCADE")
	logs.Reset()
	cfg.DBConnectTimeout = 2 * time.Second
	err = register()
	if err == nil || !strings.Contains(logs.String(), "retrying") || strings.Contains(err.Error()+logs.String(), testAdminSecret) {
		t.Errorf("broken database: %v, logged:\n%s", err, logs.String())
	}
}

// `apikey generate` needs no database, and prints only a key the server takes.
func TestAPIKeyGenerate(t *testing.T) {
	out, _, err := run(t, "", "apikey", "generate")
	if err != nil {
		t.Fatal(err)
	}
	key := strings.TrimSuffix(out, "\n")
	if err := store.CheckBootstrapAdminKey(key); err != nil {
		t.Fatalf("generated %d characters the server refuses: %v", len(out), err)
	}
}
