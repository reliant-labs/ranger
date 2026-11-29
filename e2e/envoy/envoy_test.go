//go:build e2e

// Package envoy_test proves the Envoy integration end to end against a REAL
// Envoy: a ranger server on an ephemeral Postgres, three unmodified cache
// backends (examples/envoy/backend) each with a `ranger sidecar`, `ranger
// extproc`, and envoyproxy/envoy (pinned below) in Docker on the host
// network, configured like examples/envoy/envoy.yaml (OverrideHost,
// fail-open). It asserts that
//
//   - every request for a key lands on the backend Ranger assigned the key to,
//     and a client cannot override that with its own destination header;
//
//   - when a backend's sidecar drains, its keys move to their new owners and
//     stay there;
//
//   - under Zipf-skewed traffic, the router load source (load measured by
//     ranger extproc alone) rebalances until the backends' request shares
//     converge;
//
//   - with ext_proc gone, Envoy fails open: requests still succeed through
//     the fallback policy.
//
//     task test:e2e -- ./e2e/envoy/...
package envoy_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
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

// envoyImage is the Envoy the integration is verified against.
const envoyImage = "envoyproxy/envoy:v1.40.2"

func freePort(t *testing.T) int {
	t.Helper()
	p, err := pgtest.ReserveLoopbackPort()
	if err != nil {
		t.Fatal(err)
	}
	return p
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

// proc is a child process whose output goes to a log file, dumped on failure.
type proc struct {
	name string
	cmd  *exec.Cmd
	log  string
	done chan struct{}
}

func start(t *testing.T, name string, env []string, bin string, args ...string) *proc {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), name+".log")
	f, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(context.Background(), bin, args...)
	cmd.Env = append(os.Environ(), env...) //nolint:forbidigo // child-process env, not app config
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	p := &proc{name: name, cmd: cmd, log: logPath, done: make(chan struct{})}
	go func() { _ = cmd.Wait(); _ = f.Close(); close(p.done) }()
	t.Cleanup(func() {
		p.stop(5 * time.Second)
		if t.Failed() {
			b, _ := os.ReadFile(logPath)
			if len(b) > 8000 {
				b = b[len(b)-8000:]
			}
			t.Logf("──── %s log (tail) ────\n%s", name, b)
		}
	})
	return p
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
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}

func waitHTTP(t *testing.T, url string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		resp, err := http.Get(url) //nolint:noctx // test polling
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never answered 200: %v", url, err)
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

const envoyConfig = `
admin:
  address: { socket_address: { address: 127.0.0.1, port_value: %[1]d } }
static_resources:
  listeners:
    - name: ingress
      address: { socket_address: { address: 127.0.0.1, port_value: %[2]d } }
      filter_chains:
        - filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager
                stat_prefix: ingress
                route_config:
                  request_headers_to_remove: [x-gateway-destination-endpoint]
                  virtual_hosts:
                    - name: kv
                      domains: ["*"]
                      routes:
                        - match: { prefix: "/kv/" }
                          route: { cluster: backends }
                          typed_per_filter_config:
                            envoy.filters.http.ext_proc:
                              "@type": type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExtProcPerRoute
                              overrides:
                                grpc_initial_metadata: [{ key: x-ranger-route, value: kv }]
                        - match: { prefix: "/raw/" }
                          route: { cluster: backends, prefix_rewrite: "/kv/" }
                          typed_per_filter_config:
                            envoy.filters.http.ext_proc:
                              "@type": type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExtProcPerRoute
                              disabled: true
                http_filters:
                  - name: envoy.filters.http.ext_proc
                    typed_config:
                      "@type": type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExternalProcessor
                      grpc_service: { envoy_grpc: { cluster_name: ranger_extproc }, timeout: 1s }
                      failure_mode_allow: true
                      message_timeout: 0.5s
                      processing_mode: { request_header_mode: SEND, response_header_mode: SKIP }
                      metadata_options: { receiving_namespaces: { untyped: ["envoy.lb"] } }
                  - name: envoy.filters.http.router
                    typed_config:
                      "@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router
  clusters:
    - name: ranger_extproc
      type: STATIC
      connect_timeout: 1s
      typed_extension_protocol_options:
        envoy.extensions.upstreams.http.v3.HttpProtocolOptions:
          "@type": type.googleapis.com/envoy.extensions.upstreams.http.v3.HttpProtocolOptions
          explicit_http_config: { http2_protocol_options: {} }
      load_assignment:
        cluster_name: ranger_extproc
        endpoints: [{ lb_endpoints: [{ endpoint: { address: { socket_address: { address: 127.0.0.1, port_value: %[3]d } } } }] }]
    - name: backends
      type: STATIC
      connect_timeout: 1s
      load_assignment:
        cluster_name: backends
        endpoints:
          - lb_endpoints:
%[4]s
      load_balancing_policy:
        policies:
          - typed_extension_config:
              name: envoy.load_balancing_policies.override_host
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.override_host.v3.OverrideHost
                override_host_sources:
                  - metadata: { key: envoy.lb, path: [{ key: x-gateway-destination-endpoint }] }
                fallback_policy:
                  policies:
                    - typed_extension_config:
                        name: envoy.load_balancing_policies.round_robin
                        typed_config:
                          "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.round_robin.v3.RoundRobin
`

type backend struct {
	name    string
	port    int
	sidecar *proc
}

func (b backend) addr() string { return "127.0.0.1:" + strconv.Itoa(b.port) }

// getCtx is get for a background load loop: errors are a status of 0.
func getCtx(ctx context.Context, envoy, key string) (string, int) {
	r, _ := http.NewRequestWithContext(ctx, http.MethodGet, envoy+"/kv/"+key, nil)
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		return "", 0
	}
	defer func() { _ = res.Body.Close() }()
	_, _ = io.Copy(io.Discard, res.Body)
	return res.Header.Get("X-Served-By"), res.StatusCode
}

// get sends GET /kv/<key> through Envoy and returns which backend served it.
func get(t *testing.T, envoy, key string, hdr ...string) (string, int) {
	t.Helper()
	return getPath(t, envoy, "/kv/"+key, hdr...)
}

// getPath sends GET path through Envoy with the given headers.
func getPath(t *testing.T, envoy, path string, hdr ...string) (string, int) {
	t.Helper()
	key := path
	r, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, envoy+path, nil)
	for i := 0; i+1 < len(hdr); i += 2 {
		r.Header.Set(hdr[i], hdr[i+1])
	}
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatalf("GET %s: %v", key, err)
	}
	defer func() { _ = res.Body.Close() }()
	_, _ = io.Copy(io.Discard, res.Body)
	return res.Header.Get("X-Served-By"), res.StatusCode
}

func TestEnvoyRoutesByKey(t *testing.T) {
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker is required")
	}
	root := projectRoot(t)
	bin := t.TempDir()
	for _, b := range []struct{ out, pkg string }{{"ranger", "./cmd/ranger"}, {"backend", "./examples/envoy/backend"}} {
		build := exec.CommandContext(context.Background(), "go", "build", "-o", filepath.Join(bin, b.out), b.pkg)
		build.Dir = root
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", b.pkg, err, out)
		}
	}
	ranger := filepath.Join(bin, "ranger")
	if out, err := exec.CommandContext(context.Background(), "docker", "pull", "-q", envoyImage).CombinedOutput(); err != nil {
		t.Fatalf("docker pull %s: %v\n%s", envoyImage, err, out)
	}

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
		// load_source router: the job balances on the load ranger extproc
		// reports. Until requests flow there is none, and ranges weigh their
		// key-space width.
		"spec": map[string]any{
			"task_ttl": "4s", "rebalance_interval": "2s",
			"load_source": "router", "load_source_params": map[string]any{"window": "6s"},
		},
	}, nil)
	dataplane := apiKey(t, ranger, dsn, "--name", "e2e-sidecars", "--role", "dataplane", "--job", "default/kv")
	routingKey := apiKey(t, ranger, dsn, "--name", "e2e-routing", "--role", "routing", "--job", "default/kv")
	proxyKey := apiKey(t, ranger, dsn, "--name", "e2e-extproc", "--role", "proxy", "--job", "default/kv")

	// Three unmodified backends, each with a sidecar.
	backends := make([]*backend, 3)
	for i, name := range []string{"a", "b", "c"} {
		b := &backend{name: name, port: freePort(t)}
		start(t, "backend-"+name, nil, filepath.Join(bin, "backend"), "-listen", b.addr(), "-name", name, "-miss-latency", "0")
		waitHTTP(t, "http://"+b.addr()+"/healthz", 20*time.Second)
		b.sidecar = start(t, "sidecar-"+name, []string{"RANGER_API_KEY=" + dataplane}, ranger, "sidecar",
			"--ranger", rangerURL, "--job", "kv", "--task-id", name, "--address", b.addr(),
			"--app-ready-url", "http://"+b.addr()+"/healthz", "--health-addr", fmt.Sprintf("127.0.0.1:%d", freePort(t)),
			"--drain-timeout", "15s", "--linger", "500ms")
		backends[i] = b
	}
	byAddr := map[string]string{}
	for _, b := range backends {
		byAddr[b.addr()] = b.name
	}

	// The test's own view of the assignment, to know each key's owner.
	view, err := routing.New(routing.Config{Config: rangerclient.Config{
		Target: rangerURL, APIKey: routingKey, Job: rangerclient.Job{Name: "kv"},
	}})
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
	owners := func() map[string]bool {
		seen := map[string]bool{}
		for id := range shares() {
			seen[id] = true
		}
		return seen
	}
	eventually(t, 60*time.Second, "the key space spread over all three tasks", func() bool {
		sh := shares()
		return len(sh) == 3 && sh["a"] > 0.2 && sh["b"] > 0.2 && sh["c"] > 0.2
	})
	t.Logf("key-space shares: %v", shares())

	// ranger extproc.
	routes := filepath.Join(t.TempDir(), "routes.yaml")
	if err := os.WriteFile(routes, []byte(`
jobs: [{name: default/kv}]
routes:
  - name: kv
    job: default/kv
    key: [{path_segment: 1}]
`), 0o644); err != nil {
		t.Fatal(err)
	}
	epPort, epAdmin := freePort(t), freePort(t)
	startExtproc := func() *proc {
		p := start(t, "extproc", []string{"RANGER_API_KEY=" + proxyKey}, ranger, "extproc",
			"--ranger", rangerURL, "--routes", routes,
			"--listen-addr", fmt.Sprintf("127.0.0.1:%d", epPort), "--admin-addr", fmt.Sprintf("127.0.0.1:%d", epAdmin))
		waitHTTP(t, fmt.Sprintf("http://127.0.0.1:%d/readyz", epAdmin), 30*time.Second)
		return p
	}
	extproc := startExtproc()

	// Envoy, on the host network so it reaches the processes above.
	adminPort, listenPort := freePort(t), freePort(t)
	var eps strings.Builder
	for _, b := range backends {
		fmt.Fprintf(&eps, "              - endpoint: { address: { socket_address: { address: 127.0.0.1, port_value: %d } } }\n", b.port)
	}
	cfgDir := t.TempDir()
	if err := os.Chmod(cfgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(cfgDir, "envoy.yaml")
	if err := os.WriteFile(cfgPath, []byte(fmt.Sprintf(envoyConfig, adminPort, listenPort, epPort, strings.TrimRight(eps.String(), "\n"))), 0o644); err != nil {
		t.Fatal(err)
	}
	containerName := fmt.Sprintf("ranger-e2e-envoy-%d", listenPort)
	start(t, "envoy", nil, "docker", "run", "--rm", "--name", containerName, "--network", "host",
		"-v", cfgPath+":/etc/envoy/envoy.yaml:ro", envoyImage, "-c", "/etc/envoy/envoy.yaml", "--log-level", "warn")
	t.Cleanup(func() { _ = exec.CommandContext(context.Background(), "docker", "rm", "-f", containerName).Run() })
	waitHTTP(t, fmt.Sprintf("http://127.0.0.1:%d/ready", adminPort), 60*time.Second)
	envoy := fmt.Sprintf("http://127.0.0.1:%d", listenPort)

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
	// checkAffinity sends every key `reps` times and requires each response
	// from the key's owner, re-reading the owner when the generation moved
	// under a request (the extproc may be a moment ahead of or behind the
	// test's own router).
	checkAffinity := func(t *testing.T, reps int, exclude string) map[string]int {
		t.Helper()
		served := map[string]int{}
		for _, k := range keys {
			for range reps {
				var got string
				var code int
				ok := false
				for attempt := 0; attempt < 20 && !ok; attempt++ {
					gen := view.Generation()
					want := ownerOf(k)
					got, code = get(t, envoy, k)
					ok = code == 200 && got == want && view.Generation() == gen
					if !ok {
						time.Sleep(100 * time.Millisecond)
					}
				}
				if !ok {
					t.Fatalf("key %s served by %q (status %d), want its owner %q", k, got, code, ownerOf(k))
				}
				if got == exclude {
					t.Fatalf("key %s served by drained backend %s", k, exclude)
				}
				served[got]++
			}
		}
		return served
	}

	t.Run("affinity", func(t *testing.T) {
		served := checkAffinity(t, 3, "")
		t.Logf("requests per backend: %v", served)
		for _, b := range backends {
			if served[b.name] < len(keys)*3/10 { // each owns over a fifth of the key space
				t.Fatalf("backend %s served only %d of %d requests: %v", b.name, served[b.name], 3*len(keys), served)
			}
		}
	})

	t.Run("client destination is ignored", func(t *testing.T) {
		for _, k := range keys[:50] {
			want := ownerOf(k)
			var forged string
			for _, b := range backends {
				if b.name != want {
					forged = b.addr()
				}
			}
			if got, code := get(t, envoy, k, "x-gateway-destination-endpoint", forged); code != 200 || got != want {
				t.Fatalf("key %s with a forged destination %s served by %q (%d), want %q", k, forged, got, code, want)
			}
		}
	})

	t.Run("router load rebalances skewed traffic", func(t *testing.T) {
		// Zipf-skewed traffic over the keys: the hottest key alone is ~16% of
		// requests. Only ranger extproc sees it (the backends report
		// nothing), so any convergence comes from the router load source.
		startGen := view.Generation()
		ctx, stop := context.WithCancel(context.Background())
		defer stop()
		type hit struct{ backend string }
		hits := make(chan hit, 4096)
		for w := range 8 {
			go func() {
				z := rand.NewZipf(rand.New(rand.NewPCG(uint64(w), 42)), 1.1, 1, uint64(len(keys)-1))
				for ctx.Err() == nil {
					got, code := getCtx(ctx, envoy, keys[z.Uint64()])
					if code == 200 {
						select {
						case hits <- hit{got}:
						case <-ctx.Done():
						}
					}
					time.Sleep(10 * time.Millisecond)
				}
			}()
		}
		imbalance := func(window time.Duration) (float64, map[string]int) {
			counts := map[string]int{}
			deadline := time.After(window)
			for {
				select {
				case h := <-hits:
					counts[h.backend]++
				case <-deadline:
					total, top := 0, 0
					for _, b := range backends {
						total += counts[b.name]
						top = max(top, counts[b.name])
					}
					if total == 0 {
						return 0, counts
					}
					return float64(top) / (float64(total) / float64(len(backends))), counts
				}
			}
		}
		first, counts := imbalance(4 * time.Second)
		t.Logf("before load-driven rebalancing: imbalance %.2f %v", first, counts)
		var last float64
		converged := false
		for end := time.Now().Add(60 * time.Second); time.Now().Before(end); {
			last, counts = imbalance(4 * time.Second)
			t.Logf("generation %d: imbalance %.2f %v", view.Generation(), last, counts)
			if view.Generation() > startGen && last < 1.3 {
				converged = true
				break
			}
		}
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
			map[string]any{"job": map[string]any{"name": "kv"}, "limit": 5}, &gens)
		t.Logf("latest generations: %+v", gens.Generations)
		loaded := false
		for _, g := range gens.Generations {
			loaded = loaded || (g.Stats.TotalLoad > 0 && g.Stats.Reason == "rebalance")
		}
		if !loaded {
			t.Fatalf("no rebalance generation saw router-reported load: %+v", gens.Generations)
		}
		if !converged {
			t.Fatalf("request shares never converged under router load: imbalance %.2f (started at %.2f)", last, first)
		}
	})

	t.Run("drain moves keys", func(t *testing.T) {
		victim := backends[0]
		var moved []string
		for _, k := range keys {
			if ownerOf(k) == victim.name {
				moved = append(moved, k)
			}
		}
		if len(moved) == 0 {
			t.Fatalf("backend %s owns none of %d keys", victim.name, len(keys))
		}
		gen := view.Generation()
		go victim.sidecar.stop(30 * time.Second) // SIGTERM: drain, wait, linger, deregister
		eventually(t, 30*time.Second, "the drained task to lose its ranges", func() bool {
			return view.Generation() > gen && !owners()[victim.name]
		})
		served := checkAffinity(t, 2, victim.name)
		t.Logf("after draining %s (%d of its keys moved): requests per backend: %v", victim.name, len(moved), served)
		for _, k := range moved {
			if got, _ := get(t, envoy, k); got == victim.name {
				t.Fatalf("moved key %s still served by %s", k, victim.name)
			}
		}
	})

	// cannotSteer sends n requests on path, each forging the destination of
	// one live backend, and requires the forgery to steer nothing: requests
	// keep spreading over the live backends (round robin), never pinned to
	// the forged one.
	cannotSteer := func(t *testing.T, path, where string) {
		t.Helper()
		live := backends[1:] // backends[0] was drained above
		forged := live[0]
		seen := map[string]int{}
		const n = 60
		for range n {
			got, code := getPath(t, envoy, path, "x-gateway-destination-endpoint", forged.addr())
			if code != 200 {
				t.Fatalf("%s: status %d; want Envoy to fail open", where, code)
			}
			seen[got]++
		}
		t.Logf("%s, every request forging %s: %v", where, forged.name, seen)
		if seen[forged.name] == n {
			t.Fatalf("%s: a forged x-gateway-destination-endpoint pinned every request to %s", where, forged.name)
		}
		if len(seen) < len(live) {
			t.Fatalf("%s: requests did not spread over the live backends: %v", where, seen)
		}
	}

	t.Run("forged destination on a route without ext_proc", func(t *testing.T) {
		cannotSteer(t, "/raw/"+keys[0], "ext_proc disabled on the route")
	})

	t.Run("fail open without ext_proc", func(t *testing.T) {
		extproc.stop(10 * time.Second)
		seen := map[string]int{}
		for _, k := range keys[:60] {
			got, code := get(t, envoy, k)
			if code != 200 {
				t.Fatalf("with ext_proc down, key %s got status %d; want Envoy to fail open", k, code)
			}
			seen[got]++
		}
		t.Logf("fallback spread with ext_proc down: %v", seen)
		cannotSteer(t, "/kv/"+keys[0], "ext_proc down")
		// Back up: affinity returns.
		startExtproc()
		served := checkAffinity(t, 1, backends[0].name)
		t.Logf("after ext_proc restart: %v", served)
	})

}
