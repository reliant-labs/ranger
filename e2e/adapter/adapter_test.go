//go:build e2e

// Package adapter_test proves the language-neutral adapter end to end: a real
// ranger server on an ephemeral Postgres, three Python backends
// (examples/python-kvcache/server.py), each behind its own `ranger adapter
// --mode rangelet`, and a Python client routing through a `ranger adapter
// --mode router`. It asserts that
//
//   - every key lands on the backend Ranger assigned it to, that the Python
//     LocalRouter (routing in process from the streamed table) and the
//     adapter's own Route agree, and that both agree with a Go routing.Router;
//
//   - WatchOwnership streams each task's ranges, and the stream tracks the
//     control plane's assignment through rebalances;
//
//   - under Zipf-skewed traffic, the load the backends record with
//     record_load rebalances the job until their request shares converge;
//
//   - a drain (SIGTERM to an adapter, and a backend calling Drain through
//     its adapter) moves the keys to the other backends, the drained
//     backend answers 421 with the new owner's address meanwhile, and the
//     drained task deregisters.
//
// It needs a Python with grpcio and the ranger_adapter package:
//
//	pip install ./clients/python[fast]
//	RANGER_E2E_PYTHON=/path/to/venv/bin/python go test -tags e2e -run TestAdapter -v ./e2e/adapter/
//
// (python3 on PATH is used when RANGER_E2E_PYTHON is unset; the test skips
// when it cannot import them.)
package adapter_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/pgtest"

	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/routing"
)

func freePort(t *testing.T) int {
	t.Helper()
	p, err := pgtest.ReserveLoopbackPort()
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// backendPort is a free loopback port below the ephemeral range (Linux starts
// at 32768), for a backend or adapter that binds it only after other processes
// have started: a port from freePort can be taken meanwhile as the source port
// of one of their outgoing connections ("Address already in use"). taken holds
// the ports already handed out, which are not bound yet.
func backendPort(t *testing.T, taken map[int]bool) int {
	t.Helper()
	for range 100 {
		port := 20000 + rand.IntN(10000)
		if taken[port] {
			continue
		}
		l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:"+strconv.Itoa(port))
		if err != nil {
			continue
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		taken[port] = true
		return port
	}
	t.Fatal("no free port in 20000-29999")
	return 0
}

func projectRoot(t *testing.T) string {
	t.Helper()
	dir, _ := os.Getwd()
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}

// proc is a child process whose stderr (and stdout, unless it is captured
// separately) goes to a log file, dumped on failure.
type proc struct {
	name   string
	cmd    *exec.Cmd
	log    string
	done   chan struct{}
	killed bool // stop had to SIGKILL it
}

func start(t *testing.T, name string, env []string, bin string, args ...string) *proc {
	t.Helper()
	return startOut(t, name, "", env, bin, args...)
}

// startOut is start with stdout going to stdoutPath (when set) instead of the log.
func startOut(t *testing.T, name, stdoutPath string, env []string, bin string, args ...string) *proc {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), name+".log")
	f, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(context.Background(), bin, args...)
	cmd.Env = append(os.Environ(), env...) //nolint:forbidigo // child-process env, not app config
	cmd.Stdout, cmd.Stderr = f, f
	var out *os.File
	if stdoutPath != "" {
		if out, err = os.Create(stdoutPath); err != nil {
			t.Fatal(err)
		}
		cmd.Stdout = out
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	p := &proc{name: name, cmd: cmd, log: logPath, done: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		_ = f.Close()
		if out != nil {
			_ = out.Close()
		}
		close(p.done)
	}()
	t.Cleanup(func() {
		p.stop(5 * time.Second)
		if t.Failed() {
			t.Logf("──── %s log (tail) ────\n%s", name, tail(logPath, 6000))
		}
	})
	return p
}

func tail(path string, n int) []byte {
	b, _ := os.ReadFile(path)
	if len(b) > n {
		b = b[len(b)-n:]
	}
	return b
}

// stop sends SIGTERM and waits, killing after grace.
func (p *proc) stop(grace time.Duration) {
	select {
	case <-p.done:
		return
	default:
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.done:
	case <-time.After(grace):
		p.killed = true
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}

func (p *proc) logText() string {
	b, _ := os.ReadFile(p.log)
	return string(b)
}

func waitHTTP(t *testing.T, url string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		resp, err := http.Get(url) //nolint:noctx // test polling
		var code int
		if err == nil {
			code = resp.StatusCode
			_ = resp.Body.Close()
			if code == http.StatusOK {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never answered 200 (last status %d): %v", url, code, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// connectJSON calls a Ranger RPC with the Connect JSON protocol.
func connectJSON(t *testing.T, base, key, method string, req, resp any) {
	t.Helper()
	body, _ := json.Marshal(req)
	r, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, base+"/"+method, bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-API-Key", key)
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatalf("%s: %v", method, err)
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("%s: %d %s", method, res.StatusCode, b)
	}
	if resp != nil {
		if err := json.Unmarshal(b, resp); err != nil {
			t.Fatalf("%s: decode %s: %v", method, b, err)
		}
	}
}

func apiKey(t *testing.T, bin, dsn string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), bin, append([]string{"apikey", "create"}, args...)...)
	cmd.Env = append(os.Environ(), "DATABASE_URL="+dsn) //nolint:forbidigo // child-process env
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("apikey create %v: %v", args, err)
	}
	return strings.TrimSpace(string(out))
}

// python returns the interpreter to use, or skips the test when it cannot
// import grpc and ranger_adapter.
func python(t *testing.T) string {
	t.Helper()
	py := os.Getenv("RANGER_E2E_PYTHON") //nolint:forbidigo // test configuration
	if py == "" {
		py = "python3"
	}
	path, err := exec.LookPath(py)
	if err != nil {
		t.Skipf("%s not found; install Python 3 and `pip install ./clients/python[fast]` (or set RANGER_E2E_PYTHON)", py)
	}
	if out, err := exec.CommandContext(context.Background(), path, "-c", "import grpc, ranger_adapter").CombinedOutput(); err != nil {
		t.Skipf("%s cannot import grpc and ranger_adapter (%v: %s); run `pip install ./clients/python[fast]` or set RANGER_E2E_PYTHON", path, err, bytes.TrimSpace(out))
	}
	return path
}

// backend is one Python cache server and the adapter beside it.
type backend struct {
	name     string
	port     int
	admin    int
	sockDir  string
	app      *proc
	adapter  *proc
	watchOut string
	watcher  *proc
}

func (b *backend) addr() string   { return "127.0.0.1:" + strconv.Itoa(b.port) }
func (b *backend) target() string { return "unix://" + filepath.Join(b.sockDir, "s") }

// watchMsg is one line printed by `helper.py watch`.
type watchMsg struct {
	Initial       bool        `json:"initial"`
	Acquired      [][2]uint64 `json:"acquired"`
	Released      [][2]uint64 `json:"released"`
	OwnedFraction float64     `json:"owned_fraction"`
}

func (b *backend) watched() []watchMsg {
	data, _ := os.ReadFile(b.watchOut)
	var out []watchMsg
	for _, line := range strings.Split(string(data), "\n") {
		var m watchMsg
		if json.Unmarshal([]byte(line), &m) == nil {
			out = append(out, m)
		}
	}
	return out
}

type probeRow struct {
	Key        string `json:"key"`
	LocalTask  string `json:"local_task"`
	LocalAddr  string `json:"local_addr"`
	LocalGen   uint64 `json:"local_gen"`
	RemoteTask string `json:"remote_task"`
	RemoteAddr string `json:"remote_addr"`
	RemoteGen  uint64 `json:"remote_gen"`
	Status     int    `json:"status"`
	ServedBy   string `json:"served_by"`
	OwnerHint  string `json:"owner_hint"`
	HitRepeat  *bool  `json:"hit_on_repeat"`
	Error      string `json:"error"`
}

type probeResult struct {
	LocalGeneration uint64     `json:"local_generation"`
	Results         []probeRow `json:"results"`
}

func TestAdapterEndToEnd(t *testing.T) {
	py := python(t)
	root := projectRoot(t)
	helper := filepath.Join(root, "e2e", "adapter", "helper.py")
	server := filepath.Join(root, "examples", "python-kvcache", "server.py")
	for _, f := range []string{helper, server} {
		if _, err := os.Stat(f); err != nil {
			t.Fatal(err)
		}
	}

	bin := t.TempDir()
	build := exec.CommandContext(context.Background(), "go", "build", "-o", filepath.Join(bin, "ranger"), "./cmd/ranger")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build ./cmd/ranger: %v\n%s", err, out)
	}
	ranger := filepath.Join(bin, "ranger")

	// Control plane.
	dsn, cleanupDB, err := pgtest.NewURL()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanupDB)
	apiPort := freePort(t)
	rangerURL := fmt.Sprintf("http://127.0.0.1:%d", apiPort)
	start(t, "ranger-server", []string{
		"PORT=" + strconv.Itoa(apiPort), "DATABASE_URL=" + dsn, "AUTO_MIGRATE=true",
		"PPROF_ADDR=127.0.0.1:" + strconv.Itoa(freePort(t)), "RANGER_HEARTBEAT_INTERVAL=1s", "RANGER_SWEEP_INTERVAL=500ms",
		"RANGER_MIN_MEMBERSHIP_PUBLISH_INTERVAL=100ms",
	}, ranger, "server")
	waitHTTP(t, rangerURL+"/readyz", 60*time.Second)
	admin := apiKey(t, ranger, dsn, "--name", "e2e-admin", "--role", "admin")
	connectJSON(t, rangerURL, admin, "services.jobs.v1.JobsService/CreateJob", map[string]any{
		"name": "kv",
		// load_source rangelet: the job balances on the load the backends
		// record (through their adapters) with record_load. Until requests
		// flow there is none, and ranges weigh their key-space width.
		"spec": map[string]any{
			"task_ttl": "4s", "rebalance_interval": "2s",
			"load_source": "rangelet", "load_source_params": map[string]any{"window": "6s"},
		},
	}, nil)
	dataplane := apiKey(t, ranger, dsn, "--name", "e2e-adapters", "--role", "dataplane", "--job", "default/kv")
	routingKey := apiKey(t, ranger, dsn, "--name", "e2e-routing", "--role", "routing", "--job", "default/kv")

	// Unix socket paths must be < 108 bytes: short directories under the OS temp dir.
	shortDir := func() string {
		d, err := os.MkdirTemp("", "ra")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(d) })
		return d
	}

	// Three Python backends, each with its adapter. The adapter registers
	// the task when the backend calls Start (server.py does once it serves).
	backends := make([]*backend, 3)
	taken := map[int]bool{}
	for i, name := range []string{"a", "b", "c"} {
		b := &backend{name: name, port: backendPort(t, taken), admin: backendPort(t, taken), sockDir: shortDir()}
		b.adapter = start(t, "adapter-"+name, []string{"RANGER_API_KEY=" + dataplane}, ranger, "adapter",
			"--mode", "rangelet", "--ranger", rangerURL, "--job", "kv", "--task-id", name, "--address", b.addr(),
			"--socket", filepath.Join(b.sockDir, "s"), "--admin-addr", fmt.Sprintf("127.0.0.1:%d", b.admin),
			"--drain-timeout", "30s", "--linger", "6s")
		b.app = start(t, "backend-"+name, []string{"PYTHONUNBUFFERED=1"}, py, server,
			"--adapter", b.target(), "--listen", b.addr(), "--name", name,
			"--miss-latency", "0", "--drain-timeout", "30", "--linger", "1")
		backends[i] = b
	}
	byAddr := map[string]string{}
	for _, b := range backends {
		byAddr[b.addr()] = b.name
	}
	for _, b := range backends {
		waitHTTP(t, "http://"+b.addr()+"/healthz", 60*time.Second)
		waitHTTP(t, fmt.Sprintf("http://127.0.0.1:%d/readyz", b.admin), 90*time.Second)
	}

	// The client's side: a router-mode adapter (a routing key is enough: it
	// reports no load).
	routerDir := shortDir()
	routerTarget := "unix://" + filepath.Join(routerDir, "s")
	routerAdmin := freePort(t)
	start(t, "adapter-router", []string{"RANGER_API_KEY=" + routingKey}, ranger, "adapter",
		"--mode", "router", "--ranger", rangerURL, "--job", "kv",
		"--socket", filepath.Join(routerDir, "s"), "--admin-addr", fmt.Sprintf("127.0.0.1:%d", routerAdmin))
	waitHTTP(t, fmt.Sprintf("http://127.0.0.1:%d/readyz", routerAdmin), 60*time.Second)

	// Independent WatchOwnership subscribers, one per backend adapter.
	for _, b := range backends {
		b.watchOut = filepath.Join(t.TempDir(), "watch-"+b.name+".jsonl")
		b.watcher = startOut(t, "watch-"+b.name, b.watchOut, []string{"PYTHONUNBUFFERED=1"}, py, helper, "watch", "--adapter", b.target())
	}

	// The test's own view of the assignment, to know each key's owner.
	view, err := routing.New(routing.Config{
		Config: rangerclient.Config{Target: rangerURL, APIKey: routingKey, Job: rangerclient.Job{Name: "kv"}},
		Picker: routing.Rendezvous,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := view.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(view.Close)
	// shares is each task's fraction of the key space.
	shares := func() map[string]float64 {
		a := view.Assignment()
		out := map[string]float64{}
		if a != nil {
			for i, r := range a.Ranges {
				for _, rep := range r.Replicas {
					out[string(rep.Task)] += a.Range(i).Fraction() / float64(len(r.Replicas))
				}
			}
		}
		return out
	}
	eventually(t, 60*time.Second, "the key space spread over all three tasks", func() bool {
		sh := shares()
		return len(sh) == 3 && sh["a"] > 0.2 && sh["b"] > 0.2 && sh["c"] > 0.2
	})
	t.Logf("key-space shares: %v", shares())

	keys := make([]string, 300)
	for i := range keys {
		keys[i] = "user-" + strconv.Itoa(i)
	}
	ownerOf := func(k string) string {
		r, ok := view.RouteString(k)
		if !ok {
			t.Fatal("test router has no assignment")
		}
		return byAddr[r.Address]
	}

	runProbe := func(t *testing.T, reps int) probeResult {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, py, helper, "probe", "--router", routerTarget,
			"--keys", strconv.Itoa(len(keys)), "--reps", strconv.Itoa(reps))
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("probe: %v\n%s", err, stderr.String())
		}
		var res probeResult
		if err := json.Unmarshal(stdout.Bytes(), &res); err != nil {
			t.Fatalf("probe output: %v\n%.500s", err, stdout.String())
		}
		if len(res.Results) != len(keys) {
			t.Fatalf("probe returned %d rows for %d keys", len(res.Results), len(keys))
		}
		return res
	}

	// checkOwners GETs every key (reps times) through the Python client and
	// requires, for each, that the Python LocalRouter, the adapter's Route and
	// the Go router name the same owner, and that the owner served it from
	// its cache on the repeat. The assignment may move under a probe (the
	// load the probe itself records can trigger a rebalance), so a probe
	// during which any of the three views changed generation is discarded
	// and repeated; a probe whose views all held still must be exact.
	checkOwners := func(t *testing.T, reps int, exclude ...string) (served map[string]int) {
		t.Helper()
		deadline := time.Now().Add(90 * time.Second)
		bad := 0
		var problems []string
		for attempt := 1; time.Now().Before(deadline); attempt++ {
			before := view.Generation()
			res := runProbe(t, reps)
			after := view.Generation()
			stable := before == after && res.LocalGeneration == after
			problems = problems[:0]
			served = map[string]int{}
			for _, r := range res.Results {
				want := ownerOf(r.Key)
				stable = stable && r.LocalGen == after && r.RemoteGen == after
				switch {
				case r.Error != "":
					problems = append(problems, fmt.Sprintf("%s: %s", r.Key, r.Error))
				case r.LocalTask != want || r.RemoteTask != want:
					problems = append(problems, fmt.Sprintf("%s: owner %q by the Go router, %q by LocalRouter, %q by RouterClient", r.Key, want, r.LocalTask, r.RemoteTask))
				case r.LocalAddr != r.RemoteAddr || byAddr[r.LocalAddr] != want:
					problems = append(problems, fmt.Sprintf("%s: LocalRouter address %s, RouterClient %s, owner %s", r.Key, r.LocalAddr, r.RemoteAddr, want))
				case r.Status != 200 || r.ServedBy != want:
					problems = append(problems, fmt.Sprintf("%s: served by %q (status %d, owner hint %q), want %q", r.Key, r.ServedBy, r.Status, r.OwnerHint, want))
				case reps > 1 && (r.HitRepeat == nil || !*r.HitRepeat):
					problems = append(problems, fmt.Sprintf("%s: the repeat was not a cache hit on %s", r.Key, want))
				}
				for _, x := range exclude {
					if r.ServedBy == x || want == x {
						problems = append(problems, fmt.Sprintf("%s: owned/served by excluded backend %s", r.Key, x))
					}
				}
				served[r.ServedBy]++
			}
			if len(problems) == 0 && stable {
				return served
			}
			if stable {
				// All views held still and the answer is still wrong: a
				// backend may lag the control plane by a heartbeat, so allow
				// a couple of repeats before calling it a bug.
				if bad++; bad >= 3 {
					break
				}
			}
			t.Logf("probe %d: stable=%v, %d problem(s), retrying (first: %v)", attempt, stable, len(problems), problems[:min(len(problems), 1)])
			time.Sleep(500 * time.Millisecond)
		}
		t.Fatalf("keys did not all land on their owners; %d problem(s), first ones: %v", len(problems), problems[:min(len(problems), 5)])
		return nil
	}

	// watchesTrack waits until each listed backend's WatchOwnership
	// subscriber reports the fraction of the key space the control plane
	// assigned it.
	watchesTrack := func(t *testing.T, bs ...*backend) {
		t.Helper()
		defer func() {
			if t.Failed() {
				for _, b := range bs {
					t.Logf("watch %s tail:\n%s", b.name, tail(b.watchOut, 1500))
				}
			}
		}()
		var last string
		eventually(t, 60*time.Second, "WatchOwnership to report each task's assigned share", func() bool {
			sh := shares()
			last = ""
			for _, b := range bs {
				ms := b.watched()
				got := -1.0
				if len(ms) > 0 {
					got = ms[len(ms)-1].OwnedFraction
				}
				last += fmt.Sprintf(" %s: watch %.6f (%d msgs) vs assignment %.6f;", b.name, got, len(ms), sh[b.name])
				if len(ms) == 0 || math.Abs(got-sh[b.name]) > 1e-4 {
					return false
				}
			}
			return true
		})
		t.Logf("ownership streams agree with the assignment:%s", last)
	}

	t.Run("keys land on their owners", func(t *testing.T) {
		served := checkOwners(t, 2)
		t.Logf("requests per backend: %v", served)
		for _, b := range backends {
			if served[b.name] < len(keys)/5 { // each owns over a fifth of the key space
				t.Fatalf("backend %s served only %d of %d keys: %v", b.name, served[b.name], len(keys), served)
			}
		}
	})

	t.Run("ownership changes stream", func(t *testing.T) {
		for _, b := range backends {
			ms := b.watched()
			if len(ms) == 0 || !ms[0].Initial {
				t.Fatalf("watcher of %s: first message %+v, want the initial one", b.name, ms)
			}
			acquired := 0
			for _, m := range ms {
				acquired += len(m.Acquired)
			}
			if acquired == 0 {
				t.Fatalf("watcher of %s never saw an acquired range: %+v", b.name, ms)
			}
			// The backend's own on_change callback saw the same.
			if !strings.Contains(b.app.logText(), "ownership initial: acquired") {
				t.Fatalf("backend %s never logged its initial ownership:\n%s", b.name, b.app.logText())
			}
		}
		watchesTrack(t, backends...)
	})

	t.Run("load reports rebalance skewed traffic", func(t *testing.T) {
		// Zipf-skewed traffic over the keys: the hottest key alone is ~16%
		// of requests. The backends record_load per request through their
		// adapters; the router adapter reports nothing, so any convergence
		// comes from the rangelet load source.
		startGen := view.Generation()
		loadOut := filepath.Join(t.TempDir(), "load.jsonl")
		gen := startOut(t, "load", loadOut, []string{"PYTHONUNBUFFERED=1"}, py, helper, "load",
			"--router", routerTarget, "--keys", strconv.Itoa(len(keys)), "--duration", "300", "--report", "1")
		type snapshot struct {
			Served    map[string]int `json:"served"`
			Misrouted int            `json:"misrouted"`
			Errors    int            `json:"errors"`
		}
		latest := func() snapshot {
			data, _ := os.ReadFile(loadOut)
			lines := strings.Split(strings.TrimSpace(string(data)), "\n")
			var s snapshot
			_ = json.Unmarshal([]byte(lines[len(lines)-1]), &s)
			return s
		}
		imbalance := func(window time.Duration) (float64, map[string]int) {
			before := latest()
			time.Sleep(window)
			after := latest()
			counts := map[string]int{}
			total, top := 0, 0
			for _, b := range backends {
				counts[b.name] = after.Served[b.name] - before.Served[b.name]
				total += counts[b.name]
				top = max(top, counts[b.name])
			}
			if total == 0 {
				return 0, counts
			}
			return float64(top) / (float64(total) / float64(len(backends))), counts
		}
		eventually(t, 60*time.Second, "the load generator to be sending", func() bool { return len(latest().Served) > 0 })
		first, counts := imbalance(4 * time.Second)
		t.Logf("before load-driven rebalancing: imbalance %.2f %v", first, counts)
		var last float64
		converged := false
		for end := time.Now().Add(90 * time.Second); time.Now().Before(end); {
			last, counts = imbalance(4 * time.Second)
			t.Logf("generation %d: imbalance %.2f %v", view.Generation(), last, counts)
			if view.Generation() > startGen && last < 1.3 {
				converged = true
				break
			}
		}
		s := latest()
		t.Logf("load generator totals: %v misrouted %d errors %d", s.Served, s.Misrouted, s.Errors)
		gen.stop(10 * time.Second)

		var gens struct {
			Generations []struct {
				Generation string `json:"generation"`
				Stats      struct {
					TotalLoad float64 `json:"totalLoad"`
					Reason    string  `json:"reason"`
				} `json:"stats"`
			} `json:"generations"`
		}
		connectJSON(t, rangerURL, admin, "services.assignments.v1.AssignmentsService/ListGenerations",
			map[string]any{"job": map[string]any{"name": "kv"}, "limit": 10}, &gens)
		t.Logf("latest generations: %+v", gens.Generations)
		loaded := false
		for _, g := range gens.Generations {
			loaded = loaded || (g.Stats.TotalLoad > 0 && g.Stats.Reason == "rebalance")
		}
		if !loaded {
			t.Fatalf("no rebalance generation saw load reported through the adapters: %+v", gens.Generations)
		}
		if !converged {
			t.Fatalf("request shares never converged under reported load: imbalance %.2f (started at %.2f)", last, first)
		}
		// The ownership streams followed the rebalances.
		watchesTrack(t, backends...)
	})

	taskIDs := func() map[string]bool {
		var st struct {
			Tasks []struct {
				TaskID string `json:"taskId"`
			} `json:"tasks"`
		}
		connectJSON(t, rangerURL, admin, "services.jobs.v1.JobsService/GetJobStatus",
			map[string]any{"job": map[string]any{"name": "kv"}}, &st)
		out := map[string]bool{}
		for _, ts := range st.Tasks {
			out[ts.TaskID] = true
		}
		return out
	}
	movedFrom := func(victim string) []string {
		var moved []string
		for _, k := range keys {
			if ownerOf(k) == victim {
				moved = append(moved, k)
			}
		}
		return moved
	}
	rawGet := func(addr, key string) (int, http.Header) {
		r, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+addr+"/kv/"+key, nil)
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			return 0, nil
		}
		defer func() { _ = res.Body.Close() }()
		_, _ = io.Copy(io.Discard, res.Body)
		return res.StatusCode, res.Header
	}

	t.Run("adapter SIGTERM drains and moves keys", func(t *testing.T) {
		victim := backends[0]
		moved := movedFrom(victim.name)
		if len(moved) == 0 {
			t.Fatalf("backend %s owns none of %d keys", victim.name, len(keys))
		}
		gen := view.Generation()
		before := len(victim.watched())
		go victim.adapter.stop(60 * time.Second) // SIGTERM: drain, wait released, linger, deregister

		// The drained backend keeps serving while its adapter lingers: a key
		// that moved gets 421 and a hint naming the new owner.
		var hint string
		eventually(t, 30*time.Second, "the drained backend to answer 421 with an owner hint for a moved key", func() bool {
			code, h := rawGet(victim.addr(), moved[0])
			hint = h.Get("X-Ranger-Owner")
			return code == http.StatusMisdirectedRequest && hint != ""
		})
		if want := ownerOf(moved[0]); byAddr[hint] != want || want == victim.name {
			t.Fatalf("421 for %s hinted %s (%s), want the new owner %s", moved[0], hint, byAddr[hint], want)
		}
		eventually(t, 30*time.Second, "the drained task to lose its ranges", func() bool {
			return view.Generation() > gen && shares()[victim.name] == 0
		})

		// Its WatchOwnership stream reported the release.
		eventually(t, 30*time.Second, "the drained backend's WatchOwnership stream to report its ranges released", func() bool {
			ms := victim.watched()
			if len(ms) <= before {
				return false
			}
			released := 0
			for _, m := range ms[before:] {
				released += len(m.Released)
			}
			return released > 0 && ms[len(ms)-1].OwnedFraction == 0
		})
		eventually(t, 30*time.Second, "the drained backend's own on_change callback to log the release", func() bool {
			return strings.Contains(victim.app.logText(), "ownership changed: acquired 0 range(s), released")
		})

		served := checkOwners(t, 2, victim.name)
		t.Logf("after draining %s (%d of its keys moved): requests per backend: %v", victim.name, len(moved), served)
		for _, k := range moved {
			if o := ownerOf(k); o == victim.name {
				t.Fatalf("moved key %s still owned by %s", k, o)
			}
		}

		// The adapter finishes its shutdown and the task leaves the job.
		select {
		case <-victim.adapter.done:
		case <-time.After(60 * time.Second):
			t.Fatal("the drained adapter never exited")
		}
		if victim.adapter.killed {
			t.Fatal("the drained adapter had to be killed")
		}
		eventually(t, 30*time.Second, "the drained task to deregister", func() bool { return !taskIDs()[victim.name] })
		watchesTrack(t, backends[1:]...)
	})

	t.Run("backend Drain RPC moves keys", func(t *testing.T) {
		victim := backends[1]
		moved := movedFrom(victim.name)
		if len(moved) == 0 {
			t.Fatalf("backend %s owns none of %d keys", victim.name, len(keys))
		}
		gen := view.Generation()
		// SIGTERM to server.py: rl.drain(wait=True) through its adapter, a
		// second of linger, then it exits.
		go victim.app.stop(60 * time.Second)
		eventually(t, 60*time.Second, "the drained task to lose its ranges", func() bool {
			return view.Generation() > gen && shares()[victim.name] == 0
		})
		select {
		case <-victim.app.done:
		case <-time.After(60 * time.Second):
			t.Fatal("the drained backend never exited")
		}
		if victim.app.killed {
			t.Fatal("the drained backend had to be killed")
		}
		if txt := victim.app.logText(); !strings.Contains(txt, "drained (released=True)") {
			t.Fatalf("the backend's drain did not report its ranges released:\n%s", txt)
		}
		sh := shares()
		if sh["c"] < 0.99 {
			t.Fatalf("with a and b drained, c should hold the key space: %v", sh)
		}
		served := checkOwners(t, 2, "a", "b")
		t.Logf("after draining %s too (%d of its keys moved): requests per backend: %v", victim.name, len(moved), served)
		if served["c"] != len(keys) {
			t.Fatalf("every key should be served by c: %v", served)
		}

		// A drained task stays registered until its adapter stops, which then
		// deregisters it.
		victim.adapter.stop(60 * time.Second)
		if victim.adapter.killed {
			t.Fatal("the drained adapter had to be killed")
		}
		eventually(t, 30*time.Second, "the drained task to deregister", func() bool { return !taskIDs()[victim.name] })
		if ids := taskIDs(); !ids["c"] || len(ids) != 1 {
			t.Fatalf("tasks left in the job: %v, want only c", ids)
		}
	})
}
