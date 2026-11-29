# Envoy integration (v0.2)

Status: accepted, being implemented on `feat/envoy-extproc`.
Builds on [architecture.md](architecture.md); the paper digest is
[`docs/research/slicer-paper.md`](../research/slicer-paper.md).

## Goal

An application gets Ranger key-affinity routing **without changing its code**
by putting Envoy in front of it. Two framings, one mechanism:

- **A drop-in replacement for Envoy's `RING_HASH` / `MAGLEV`** that balances by
  measured load (hot keys split, cold ranges merge) and moves few keys when
  membership or load changes, instead of the consistent-hash guarantee of
  "about 1/N of keys move" with no notion of load.
- **An endpoint picker for LLM inference** session / KV-cache affinity:
  requests of one session (or one prompt-prefix key) keep landing on the
  replica that holds its KV cache, and Ranger moves sessions only when a
  replica is measurably overloaded. Ranger speaks the Gateway API Inference
  Extension endpoint-picker protocol, so it can be the picker of an
  `InferencePool`.

Three new pieces make that possible for an unmodified service:

| Piece                                               | What it replaces in the SDK path                   |
| --------------------------------------------------- | -------------------------------------------------- |
| `ranger extproc`                                    | the client-side `routing.Router` in every client   |
| `LoadService.ReportLoad` + the `router` load source | the server-side `Rangelet.RecordLoad` load reports |
| `ranger sidecar`                                    | the server-side `Rangelet` membership heartbeats   |

## Verified external facts

Recorded once so nobody re-derives them; verified against primary sources in
November 2026.

- **Envoy**: pinned **v1.40.2** (`envoyproxy/envoy:v1.40.2`, latest stable).
  ext_proc filter `envoy.extensions.filters.http.ext_proc.v3.ExternalProcessor`;
  service `envoy.service.ext_proc.v3.ExternalProcessor/Process` — one
  bidirectional gRPC stream per HTTP request, exactly one response per message
  Envoy sends, in order. `message_timeout` defaults to 200ms;
  `failure_mode_allow` defaults to false (a broken stream is a local 500, a
  timeout a 504; `status_on_error` overrides the 500).
- ext_proc `HeaderMutation` **cannot set `x-envoy-*` headers** (nor `host`,
  `:authority`, `:scheme`, `:method`), so the ORIGINAL_DST default header
  `x-envoy-original-dst-host` is unusable; a custom header name is required.
  Header values travel in `HeaderValue.raw_value`.
- ext_proc `ProcessingResponse.dynamic_metadata` is **silently dropped unless**
  the filter config lists the namespace in
  `metadata_options.receiving_namespaces.untyped` (we need `envoy.lb`).
- Route-level `request_headers_to_add` / `request_headers_to_remove` run in the
  router filter, i.e. **after** ext_proc: Envoy cannot strip a client-supplied
  destination header before ext_proc sees it, and a route cannot hand ext_proc
  a header. Per-route data reaches the processor through
  `ExtProcPerRoute.overrides.grpc_initial_metadata` (gRPC metadata on the
  ext_proc stream, set by Envoy config, invisible to clients).
- **ORIGINAL_DST** cluster: `lb_policy: CLUSTER_PROVIDED`,
  `original_dst_lb_config {use_http_header, http_header_name, metadata_key,
upstream_port_override}`. Reads (in order) the `metadata_key` dynamic
  metadata, the header, then a restored original destination — at host
  selection time, after ext_proc ran. One `IP:port` only, no list; a missing
  or invalid value means no host and a 503. It routes to **any** address it is
  given (Envoy's own docs warn: SSRF if a client can set it).
- **OverrideHost** LB policy `envoy.load_balancing_policies.override_host`:
  new in Envoy **1.35**, still `status: alpha`. `override_host_sources` (a
  `metadata` key or a `header`; metadata wins), optional `selected_host_key`,
  required `fallback_policy`. Value `IP:port[,IP:port…]` — later entries are
  used by retries. It only picks hosts that are **members of the cluster**
  (STATIC / STRICT_DNS / EDS); a named non-member is skipped and the
  fallback policy picks instead. Both cluster kinds match on resolved IP
  addresses, never hostnames.
- **Gateway API Inference Extension endpoint-picker protocol**: target
  **v1.0.0 (2025-07-29)** of
  `docs/proposals/004-endpoint-picker-protocol/README.md`
  (kubernetes-sigs/gateway-api-inference-extension, repo release v1.6.2).
  The picker sets BOTH the request header `x-gateway-destination-endpoint` and
  dynamic metadata `envoy.lb` → `x-gateway-destination-endpoint`, identical,
  value `ip:port[,ip:port…]` (fallbacks in order). The proxy may send a subset
  in `metadata_context.filter_metadata["envoy.lb.subset_hint"]
["x-gateway-destination-endpoint-subset"]` (a list of `ip:port`); the picker
  must pick inside it and answer 503 when it is empty or has no eligible
  endpoint. No ready endpoint → ImmediateResponse 503; load shedding → 429.
  The proxy may report the endpoint that served in `envoy.lb` →
  `x-gateway-destination-endpoint-served`. Health: gRPC health protocol with
  services `liveness`, `readiness` and
  `envoy.service.ext_proc.v3.ExternalProcessor`.
- **go-control-plane**: the generated Envoy API is its own module,
  `github.com/envoyproxy/go-control-plane/envoy` (tag `envoy/v1.40.0`), which
  ships grpc-go stubs only.

## Decision 1 — the mechanism: an ext_proc server

Per request Envoy streams the request headers to `ranger extproc`, which
extracts the key, looks it up in a local `routing.Router` (no network on the
request path: the Router follows the assignment in the background and fails
static), and answers with a header mutation and dynamic metadata naming the
destination `IP:port`. Envoy's upstream cluster routes on it — OverrideHost
(recommended) or ORIGINAL_DST.

Alternatives, and why not:

- **A WASM filter running the Router inside Envoy.** Would remove the gRPC hop
  (tens of microseconds). But the Router must hold the whole assignment and
  follow a long-lived watch stream; proxy-wasm has no streaming gRPC client
  that survives VM restarts cleanly, per-worker VMs would each hold a copy and
  a watch, and the toolchain (TinyGo or Rust, a second hash implementation
  that must match XXH64_63 bit for bit) is a second SDK to maintain. Worth
  revisiting once the hash spec has a second implementation anyway (the
  roadmap's non-Go router SDKs); the protocol below would not change.
- **A native C++ Envoy filter.** Requires users to run a custom Envoy build.
  Disqualifying for "drop-in".
- **xDS: EDS per key, or a ring of synthetic endpoints.** Envoy's LB sees
  hosts and weights, not keys, so key → host affinity must be expressed as a
  hash ring; Ranger's ranges would have to be flattened into ring tokens per
  host on every generation and pushed to every Envoy (an assignment of 100k
  ranges is a 100k-entry ring per cluster per push), and the ring hash Envoy
  computes (xxHash of a hash-policy key, 64-bit) does not match Ranger's
  key-space split, so routing would only approximate the assignment. It would
  also make Ranger an xDS control plane, a much larger surface. Rejected.
- **ext_authz** instead of ext_proc. It can add headers too, but has no
  dynamic-metadata emission to the `envoy.lb` namespace with the same
  semantics, no body access for a later JSON-body key, and is not what the
  inference-extension protocol specifies.

The cost of ext_proc is one gRPC message round trip per request on a
long-lived HTTP/2 connection (benchmarked below), and an extra process to run.

### Library: grpc-go + go-control-plane, not connect-go

Connect-go speaks the gRPC protocol and could serve Envoy's bidi stream over
h2c with a hand-written `connect.NewBidiStreamHandler` over go-control-plane's
message types. Rejected for this server: Envoy's ext_proc client is exercised
against grpc-go by every known ext_proc implementation (the inference
extension's reference picker, Envoy's own Go test server), go-control-plane
ships grpc-go stubs, and the gRPC health protocol the inference extension
requires comes for free (`google.golang.org/grpc/health`). grpc-go is already
in Ranger's module graph (indirectly, via forge). Connect stays the protocol
of Ranger's own API; the ext_proc server is a client of it.

The new dependencies (`go-control-plane/envoy`, `cncf/xds`,
`protoc-gen-validate`) are imported only by `internal/extproc`. The SDK
packages (`pkg/routing`, `pkg/rangelet`, `pkg/keyspace`) gain no dependency.

### Packaging: a subcommand of the one binary

`ranger extproc` and `ranger sidecar` are subcommands of the `ranger` binary,
so users deploy one image. Forge's `scaffold binary` shape (a separate
`cmd/<bin>/main.go`) would build a second executable into the same image; a
subcommand gives the same deployability with one entrypoint, and the
project's `userCommands` hook is where non-server commands live. Each runs as
its own workload (`deploy/kcl/workloads.k`, `args = ["extproc"]`) and its own
Helm Deployment; neither touches Postgres.

The command is named `extproc` (what Envoy users configure, and what the
inference extension calls an EPP: "an ext_proc server"). Rejected: `envoy`
(it is not Envoy) and `picker` (opaque outside the inference world).

## Decision 2 — the protocol on the wire

For every request whose route is configured (below), `ranger extproc` answers
the `request_headers` message with:

```
HeadersResponse.response:
  status: CONTINUE
  header_mutation:
    remove_headers: [x-gateway-destination-endpoint]   # always: a client cannot supply one
    set_headers:    [x-gateway-destination-endpoint: "10.0.0.7:8000[,10.0.0.9:8000]"]
  clear_route_cache: false
dynamic_metadata: {"envoy.lb": {"x-gateway-destination-endpoint": "10.0.0.7:8000[,…]"}}
```

- The value is the key's owner first, then (when the route allows more than
  one endpoint) the range's other replicas in assignment order, so Envoy
  retries go to a replica that also serves the key. The default
  `max_endpoints: 1` suits ORIGINAL_DST, which rejects a list.
- `clear_route_cache` stays false: no route matches on the destination header,
  and both LB policies read it at host selection, after ext_proc. Clearing
  would re-run route matching for nothing (and can bypass route-dependent
  authorization, which Envoy warns about). Configurable for users whose routes
  do match on it.
- An unconfigured request (no route matched) gets `CONTINUE` with only the
  removal: Ranger never routes traffic it was not asked to, and never lets a
  client-supplied destination through.
- Fail-closed answers are `ImmediateResponse` with HTTP 503, a
  `x-ranger-reason` header and `grpc_status` UNAVAILABLE for gRPC requests.

### Endpoint-picker protocol compatibility

Ranger implements v1.0.0 of the protocol as an Envoy-side picker:

- destination header and `envoy.lb` metadata, identical, comma-separated
  fallbacks — as above;
- the subset hint: when present, only replicas whose `IP:port` is in the
  subset are eligible. If none of the key's replicas is in it, a fail-open
  route picks inside the subset by rendezvous hashing of the key (affinity is
  kept among the subset, nothing is random), and a fail-closed route answers 503. An empty subset is always 503, as the protocol requires;
- gRPC health with `liveness`, `readiness` (SERVING once every configured job
  has an assignment) and `envoy.service.ext_proc.v3.ExternalProcessor`;
- 429 (shedding) is never produced: Ranger balances, it does not admit.

What Ranger does not do that the reference picker does: read the model name or
prompt from the request body, score endpoints by live queue depth or KV-cache
utilization, or watch `InferencePool` objects (Ranger's membership is its
tasks: `ranger sidecar` beside each model server, below). "Compatible" means
the wire protocol; we do not claim conformance-suite results.

## Decision 3 — routing configuration

`ranger extproc --config extproc.yaml`. The connection settings (Ranger URL,
listen addresses, the API key from the environment) are typed forge config;
the route table is a file because it is structured.

```yaml
jobs: # every job is watched from startup (bounded: max_jobs, default 64)
  - name: default/kvcache
routes:
  - name: kv # selected by Envoy (x-ranger-route) or by match
    job: default/kvcache
    match: # optional; all set conditions must hold
      authority: kv.example.com
      path_prefix: /kv/
      header: { name: x-tenant, value: acme }
    key: # tried in order; the first that yields a non-empty value wins
      - header: x-session-id # also gRPC metadata (gRPC metadata are HTTP/2 headers)
      - path_regex: "^/kv/([^/?]+)" # first capture group
      - path_segment: 1 # 0-based, after splitting the path on "/"
      - query: key
    prehash: false # true: the extracted value is a decimal/hex 63-bit key (PREHASHED jobs)
    max_endpoints: 1 # >1 lists replicas as fallbacks (OverrideHost only)
    on_missing_key: fallback # fallback | reject
    on_unroutable: fallback # fallback | reject — no assignment yet, or an owner that does not resolve
    record_load: true # count one unit per request for the router load source
```

**Route selection.** (1) gRPC initial metadata `x-ranger-route: <name>` on the
ext_proc stream — set per Envoy route with
`ExtProcPerRoute.overrides.grpc_initial_metadata`, so routing intent lives in
the Envoy route table and clients cannot forge it; (2) otherwise the first
route whose `match` holds; (3) otherwise the request is not Ranger's.

**Jobs are named in the file only, and started eagerly.** We considered
lazily starting a Router per job named at request time (a header naming the
job). Rejected: a client-controlled header naming jobs would let any client
make the proxy watch any job its key can read, the first request of every job
would miss, and "bounded" would then have to mean eviction under load. Eager
start makes readiness meaningful ("every job has an assignment") and bounds
the set by configuration (`max_jobs`).

**Key extraction** is header, path regex, path segment and query parameter.
gRPC metadata is a header. A **JSON body field** (Envoy `BUFFERED` body mode,
switched on per route with `ExtProcPerRoute.overrides.processing_mode`) is
deferred to v0.3: it is the one source that adds latency proportional to the
request, the inference-extension use cases that need it (prompt-prefix
hashing) want a tokenizer-aware key, and every session-affinity deployment we
know of carries the session in a header. The state machine below already
handles a `request_body` message, so it is additive.

**Addresses.** Both cluster kinds match on `IP:port`, but tasks register
whatever address they like (`kvcache-0.kvcache:9000`). `ranger extproc`
resolves task addresses when an assignment arrives and every
`resolve_interval` (default 30s), in the background with bounded concurrency
and a timeout, into an atomically swapped map; the request path only reads
it. An IP-literal address is used as is. A task whose address does not
resolve is unroutable (`on_unroutable`). In Kubernetes, tasks should register
their pod IP (`ranger sidecar` defaults to `$POD_IP`) and the lookup never
leaves the process.

## Decision 4 — failure behavior

| Situation                                  | `fallback` (default)                                        | `reject`                                    |
| ------------------------------------------ | ----------------------------------------------------------- | ------------------------------------------- |
| no key in the request                      | no destination: Envoy's `fallback_policy` picks             | 503 `missing-key`                           |
| job has no assignment yet                  | no destination                                              | 503 `no-assignment`                         |
| Ranger unreachable                         | **fail static**: route on the last assignment, indefinitely | same                                        |
| owner's address unresolvable               | next replica; none → no destination                         | 503 `unresolvable`                          |
| subset hint excludes every replica         | rendezvous pick inside the subset                           | 503 `subset`                                |
| `ranger extproc` down or slow (Envoy side) | Envoy `failure_mode_allow: true` → no destination           | Envoy `failure_mode_allow: false` → 500/504 |

"No destination" only degrades gracefully with OverrideHost, whose
`fallback_policy` picks a cluster member. ORIGINAL_DST has no fallback: a
missing header is a 503, so with ORIGINAL_DST `fallback` behaves like
`reject`. That, and the SSRF exposure below, is why OverrideHost is the
recommended cluster despite its alpha status, with ORIGINAL_DST documented for
Envoy < 1.35.

Routing stays advisory, as everywhere in Ranger (eventual consistency): a
request may reach the previous owner for the propagation delay of a new
generation. Applications that care check ownership server-side — which an
unmodified application does not, so the guarantee through Envoy is "affinity
except during moves", exactly the guarantee a ring hash gives.

## Decision 5 — latency

The request path is: decode the headers message (protobuf, grpc-go), find the
route (an `x-ranger-route` map lookup or a short match list), extract the key
(no allocation for header and query sources; one regex match for
`path_regex`), hash (XXH64), binary-search the range table, read the resolved
address from an atomic map, build the response. No lock is taken that a
writer holds for longer than a pointer swap; assignment changes rebuild the
tables off the request path.

Benchmarks (`go test -bench . ./internal/extproc/`) — results recorded in
the "Measured" section below once phase 2 lands. Target: the in-process
processing path under 5µs p99, the full gRPC round trip over loopback under
200µs p99, i.e. negligible beside Envoy's own per-request cost and far inside
the default 200ms `message_timeout`.

## Decision 6 — load measured by routers

Ranger's default load source reads per-range reports from Rangelets.
Proxy-only users have no Rangelet (or only `ranger sidecar`, which sees no
requests), so the proxy itself reports.

**RPC.** A new service, `services.load.v1.LoadService`:

```proto
rpc ReportLoad(ReportLoadRequest) returns (ReportLoadResponse);
message ReportLoadRequest {
  shared.v1.JobRef job = 1;
  string reporter_id = 2;     // stable name of the reporting process, e.g. its pod name
  string incarnation = 3;     // random per process start
  shared.v1.LoadReport load = 4;
}
message ReportLoadResponse {
  google.protobuf.Duration report_interval = 1;   // when to report next
  uint64 latest_generation = 2;
}
```

A new service rather than a method on `TasksService`, because a reporter is
not a task: it has no address, owns nothing and must not be able to touch
membership. `LoadReport` is the existing message, validated exactly like a
heartbeat's (finite, non-negative loads; a non-empty window; ranges inside the
key space; at most `min(100000, max(1024, 4 × range count))` ranges). The
validation moves to a shared package so both RPCs apply the same rules.

**Who may call it: a new `proxy` role.** A `proxy` key may do what a `routing`
key does (read and watch assignments, read job status) plus `ReportLoad` —
and nothing a `dataplane` key does beyond that: it cannot register,
heartbeat, drain or evict a task. `ranger extproc` needs exactly that.
Rejected: letting `routing` keys report (silently turns every read-only key in
the field into one that can steer the balancer) and requiring `dataplane`
(lets a proxy impersonate tasks). Admins may also report.

**Storage.** Table `router_load_reports`, one row per reported window:
`(job_id, reporter_id, incarnation, window_end)` primary key, `generation`,
`window_start`, `payload BYTEA` (proto `LoadReport`), `reported_at`; cascade
on job delete. Identical lifecycle to `task_load_reports`: a report replaces
the same reporter-incarnation's reports whose window it overlaps, reports
older than `ranger.load_report_max_age` are pruned on write and ignored on
read. Bounded: at most `ranger.max_load_reporters` (default 256) distinct
reporter incarnations with a report inside the retention per job; a new one
past that is refused with ResourceExhausted, so a leaking deployment cannot
grow the table without bound.

**Load source `router`.** Selected with `JobSpec.load_source: "router"`. It
applies the rangelet source's window algorithm unchanged — per-reporter clock
alignment by fastest delivery, one common window anchor, one common divisor —
with the reporter incarnation in the role of the task, and sums across
reporters: every Envoy replica sees a share of the traffic, and the job's load
on a range is the sum of what each routed. Differences from `rangelet`:

- liveness comes from the reports themselves, not from task membership: a
  reporter incarnation counts while its newest report is younger than
  `reporter_ttl` (parameter, default 3 × the report interval = 15s), so a
  restarted proxy's old incarnation stops dragging the window anchor within
  seconds;
- reports describe ranges of whatever generation the reporter held, not the
  ranges a task owns; balancers already accept arbitrary, overlapping range
  loads (`balancer.Input.Load`).

Parameters: `window` (as `rangelet`) and `reporter_ttl`. Mixing sources
(rangelet reports from SDK tasks and router reports from proxies for one job)
would double-count requests that pass through both; a job picks one.

**The client side lives in `pkg/routing`.** `routing.Config.ReportLoad`
enables it and `Router.RecordLoad(key, cost)` counts; the Router aggregates
per range of its current assignment (sharded atomic counters, the rangelet's
design) and reports every `report_interval`. So any Router — `ranger
extproc`, or an SDK client routing its own requests — can feed the `router`
load source. This is a small additive API on the SDK and keeps the
aggregation in one place.

## Decision 7 — membership without code: `ranger sidecar`

A heartbeat-only process that runs a Rangelet on behalf of an unmodified app
beside it:

- identity from flags or environment: job, task id (default `$POD_NAME`, then
  the hostname), address (default `$POD_IP:<app-port>`), capacity, zone,
  labels; API key (a `dataplane` key) from the environment only;
- optional readiness gating: with `--app-ready-url`, the sidecar registers
  only once the app answers 2xx there, so traffic is not routed to a task that
  cannot serve; its own `/readyz` reports "registered and app ready", so a pod
  can put it in its readiness gate;
- on SIGTERM: `Drain` (ranges move away while the app still serves), wait
  for the ranges to be released (bounded by `--drain-timeout`), linger
  (`--linger`, so routers still on the old generation finish), then `Close`
  (deregister). With Kubernetes native sidecars (an init container with
  `restartPolicy: Always`) the sidecar outlives the app's shutdown; the
  docs cover both shapes;
- `superseded` (a newer incarnation of the task id registered) makes it exit
  non-zero.

Kubernetes-native membership (EndpointSlices) remains on the roadmap; it
would make the sidecar unnecessary on Kubernetes but not elsewhere.

## Decision 8 — deployment

- **Helm**: `extproc.enabled` adds a Deployment + Service for `ranger
extproc` (gRPC port 9002, admin/health port 9003), its route table from a
  ConfigMap, and the `proxy` key from an existing Secret. Envoy-sidecar
  pattern (ext_proc on localhost beside each Envoy) is documented, not
  templated: it lives in the user's gateway chart.
- **deploy/kcl**: `extproc` is declared in `workloads.k` (args `["extproc"]`)
  but not added to `ALL`, because it needs a route table and a key that only
  a real deployment has.
- **`examples/envoy/`**: docker compose with Postgres, Ranger, Envoy,
  `ranger extproc`, three unmodified HTTP cache backends each with a `ranger
sidecar`, and a load generator with a skewed key distribution, showing
  per-backend load converge through Envoy.

## Security

- `ranger extproc` holds one `proxy`-role key scoped to its jobs (read the
  assignment, report load). A compromised extproc can misroute traffic (it is
  in the data path anyway) and skew the load of its jobs within the
  validation bounds; it cannot change membership or other jobs.
- `ranger sidecar` holds a `dataplane` key scoped to its job — the same trust
  as an SDK task (see SECURITY.md).
- Never let a client choose the destination: ext_proc removes any incoming
  `x-gateway-destination-endpoint`. If `failure_mode_allow: true` lets
  requests pass while ext_proc is down, a client header would reach the
  cluster: with OverrideHost only cluster members are reachable, and both
  documented cluster configs read the **dynamic metadata** key first (clients
  cannot write dynamic metadata). ORIGINAL_DST configs should read the
  metadata key only (`metadata_key`, no `use_http_header`) unless Envoy's
  ext_proc runs with `failure_mode_allow: false`.
- The ext_proc listener is plaintext h2c by default (Envoy-to-sidecar over
  loopback or a cluster network); TLS is a flag away (`--extproc-tls-cert`,
  `--extproc-tls-key`), and Envoy's `grpc_service` can use mTLS.

## Observability

Metrics (declared in `internal/metrics`): `ranger_extproc_requests` by job and
outcome (`routed`, `fallback`, `rejected`, `passthrough`) and reason;
`ranger_extproc_process_seconds` histogram (in-process path);
`ranger_extproc_streams` gauge; `ranger_load_reports_received` by source on
the server. The ext_proc server's admin port serves `/healthz`, `/readyz`
and pprof.

## Testing

- unit: key extraction table tests; route matching; the stream state machine
  driven through an in-memory grpc (bufconn) client — routed, fallback,
  reject, passthrough, subset hint, spoofed header removal; address resolver;
- store: real-Postgres tests of `router_load_reports` (overlap replacement,
  pruning, reporter cap, cascade);
- load source: window algorithm across reporters (summing, dead incarnation
  dropping, clock offsets);
- e2e (`-tags e2e`, Docker): a real `envoyproxy/envoy:v1.40.2` container, a
  real `ranger server` + Postgres, `ranger extproc`, three backends with
  `ranger sidecar`. Asserts: every request for a key lands on the owning
  backend; after one backend drains, its keys move and stay on their new
  owner; with ext_proc stopped and `failure_mode_allow: true`, requests still
  succeed via the fallback policy.

## Measured

_Filled in by phase 2 (benchmarks) and phase 6 (e2e)._

## Roadmap after v0.2

1. JSON body key extraction (BUFFERED body mode per route).
2. Kubernetes membership source (EndpointSlices), retiring the sidecar on
   Kubernetes.
3. A WASM or native router once a second hash implementation exists.
4. Load signals beyond request counts from the proxy: response-time-weighted
   cost from the `x-gateway-destination-endpoint-served` response path.
