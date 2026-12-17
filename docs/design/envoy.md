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
    set_headers:  # append_action OVERWRITE_IF_EXISTS_OR_ADD: replaces a client-sent value
      - x-gateway-destination-endpoint: "10.0.0.7:8000[,10.0.0.9:8000]"
  clear_route_cache: false
dynamic_metadata: {"envoy.lb": {"x-gateway-destination-endpoint": "10.0.0.7:8000[,…]"}}
```

A routed answer only sets (overwrites) the header; it does not also remove
it, so the outcome never depends on the order Envoy applies a mutation's
remove and set lists. Answers that name no destination (fallback,
passthrough) carry `remove_headers: [x-gateway-destination-endpoint]`.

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
  header removal: Ranger never routes traffic it was not asked to, and never lets a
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
  has an assignment, or after `--ready-timeout` with the jobs it has — see
  "Readiness") and `envoy.service.ext_proc.v3.ExternalProcessor`;
- 429 (shedding) is never produced: Ranger balances, it does not admit.

What Ranger does not do that the reference picker does: read the model name or
prompt from the request body, score endpoints by live queue depth or KV-cache
utilization, or watch `InferencePool` objects (Ranger's membership is its
tasks: `ranger sidecar` beside each model server, below). "Compatible" means
the wire protocol; we do not claim conformance-suite results.

## Decision 3 — routing configuration

`ranger extproc --routes routes.yaml`. The connection settings (Ranger URL,
listen addresses, TLS, the API key from the environment) are typed forge
config (`ExtprocConfig`); the route table is a file because it is
structured.

```yaml
jobs: # every job is watched from startup (bounded: max_jobs, default 64)
  - name: default/kvcache
    prehashed: false # true: the job is PREHASHED; extracted keys are 63-bit integers, decimal or 0x-hex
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
    max_endpoints: 1 # >1 lists replicas as fallbacks (OverrideHost only)
    on_missing_key: fallback # fallback | reject
    on_unroutable: fallback # fallback | reject — no assignment yet, or an owner that does not resolve
    record_load: true # count one unit per request for the router load source
    clear_route_cache: false # true only if an Envoy route matches on the destination header
```

Prehashed keys accept exactly decimal, or hexadecimal with a `0x` prefix:
not strconv's base-0 syntax, where a leading `0` means octal (`010` would be 8) and `0b`/`0o`/underscores are accepted, so digits an application means as
decimal could otherwise route to a different range.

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
start makes readiness meaningful and bounds the set by configuration
(`max_jobs`).

**Readiness.** At startup each job is checked once with `GetJobStatus`. A job
that does not exist or that the key may not read (NotFound,
PermissionDenied, Unauthenticated) fails startup: no retry fixes a typo or a
wrong key, and failing the rollout is better than silently routing nothing.
A transient failure (control plane unreachable) is logged and the Router
retries. Readiness then waits for every job's first assignment, but at most
`--ready-timeout` (30s): past it the process is ready with the jobs it has,
logs an error for each job still waiting, reports it in
`ranger_extproc_jobs_waiting` and in `/readyz` (`degraded`), and that job's
routes fall back until its assignment arrives. Rejected: all-or-nothing
readiness, where one job without tasks would keep every replica unready and
switch routing off for every other job. Before turning ready the server
also waits (bounded, 10s) for one address-resolution pass after the
assignments arrived, so the first requests for host-named tasks do not all
fall back.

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
| no key in the request                      | no destination: Envoy's `fallback_policy` picks             | 503 `missing_key`                           |
| job has no assignment yet                  | no destination                                              | 503 `no_assignment`                         |
| Ranger unreachable                         | **fail static**: route on the last assignment, indefinitely | same                                        |
| owner's address unresolvable               | next replica; none → no destination                         | 503 `unresolvable`                          |
| subset hint excludes every replica         | rendezvous pick inside the subset                           | 503 `subset`                                |
| `ranger extproc` down or slow (Envoy side) | Envoy `failure_mode_allow: true` → no destination           | Envoy `failure_mode_allow: false` → 500/504 |

The reasons are the `reason` values of `x-ranger-reason` and of the
`ranger_extproc_requests` metric (`missing_key`, `no_assignment`,
`unresolvable`, `subset`, `empty_subset`, `no_route`, `unknown_route`).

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

Benchmarks (`go test -bench . ./internal/extproc/`) are in "Measured" below.
The target was the in-process path under 5µs p99 (met at p50, not quite at
p99 on a loaded machine) and the full gRPC round trip under 200µs p99 over
loopback. The round trip measures ~190µs at p50 with a grpc-go client, whose
per-stream setup dominates; Envoy's C++ client multiplexes streams more
cheaply, and either way it is far inside the 200ms `message_timeout` and
small beside a cross-host network hop. We did not chase it further: the
decision itself is under a microsecond.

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
older than `ranger.load_report_max_age` are ignored on read and pruned on
write — job-wide, not per reporter, because a crashed proxy never writes
again and its rows would otherwise stay until the job is deleted. Bounded: at most `ranger.max_load_reporters` (default 256) distinct
reporter incarnations with a report inside the retention per job; a new one
past that is refused with ResourceExhausted, so a leaking deployment cannot
grow the table without bound. The cap is checked under a per-job advisory
lock, so concurrent new reporters cannot overshoot it together. Rows are
bounded per incarnation too (review finding H1): after each insert, in the
same transaction, only the incarnation's newest K windows are kept,
K = min(ceil(load_report_max_age / 1s), 600) = 300 by default — sized for a
reporter at 1 report/s, five times the default cadence, so even that keeps
a full retention, and capped so a long retention cannot grow the table.
`ListRouterLoadReports` reads at most `max_load_reporters × K` rows.
`task_load_reports` is capped the same way, per task: the heartbeat
path's insert is followed, in the same transaction, by the same newest-K
trim (`(job_id, task_id)`; the table's key has no incarnation), with the
same K. `report_interval` is the job's heartbeat interval (no new setting).
`loadreport.Validate`, shared with heartbeats, rejects windows shorter
than 100ms (the smallest legitimate window is one report interval, at
least hundreds of ms; clients carry a shorter window, from a flush right
after a report, into the next one) and a `window_end` more than 5 minutes
ahead of the server clock. Reports for jobs whose `load_source` is not
`router` are validated and acknowledged but not stored (counted as
`source="ignored"`), so a proxy key cannot fill the table for a job that
never reads it.

**Load source `router`.** Selected with `JobSpec.load_source: "router"`. It
applies the rangelet source's window algorithm unchanged — per-reporter clock
alignment by fastest delivery, one common window anchor, one common divisor —
with the reporter incarnation in the role of the task, and sums across
reporters: every Envoy replica sees a share of the traffic, and the job's load
on a range is the sum of what each routed. Differences from `rangelet`:

- liveness comes from the reports themselves, not from task membership: a
  reporter incarnation counts while its newest report is younger than
  `reporter_ttl` (parameter, default 15s, at least 2s, at most
  `load_report_max_age`), so a restarted proxy's old incarnation stops
  dragging the window anchor within seconds;
- a Router reports every range of its assignment, idle ones as zero (as the
  rangelet does): an unreported range would otherwise be taken for an
  average one;
- reports describe ranges of whatever generation the reporter held, not the
  ranges a task owns; balancers already accept arbitrary, overlapping range
  loads (`balancer.Input.Load`).

Parameters: `window` (as `rangelet`) and `reporter_ttl`. Mixing sources
(rangelet reports from SDK tasks and router reports from proxies for one job)
would double-count requests that pass through both; a job picks one.

**The client side lives in `pkg/routing`.** `routing.Config.ReportLoad`
enables it and `Router.RecordLoad(key, cost)` counts; the Router aggregates
per range of its current assignment (sharded atomic counters, the rangelet's
design, now shared with the rangelet in `pkg/internal/loadcount`) and
reports every `report_interval`. So any Router — `ranger
extproc`, or an SDK client routing its own requests — can feed the `router`
load source. This is a small additive API on the SDK and keeps the
aggregation in one place.

## Decision 7 — membership without code: `ranger sidecar`

A heartbeat-only process that runs a Rangelet on behalf of an unmodified app
beside it:

- identity from flags or environment, through a command-scoped typed config
  (`SidecarConfig`, like `ExtprocConfig`, so neither process needs the
  server's `DATABASE_URL`): job, task id (`TASK_ID`, then `POD_NAME`, then
  the hostname), address (`ADVERTISE_ADDR`, else `$POD_IP:<app-port>`),
  capacity, zone, labels; API key (a `dataplane` key) from the environment
  only;
- optional readiness gating: with `--app-ready-url`, the sidecar registers
  only once the app answers 2xx there, so traffic is not routed to a task that
  cannot serve; its own `/readyz` reports "registered and app ready", so a pod
  can put it in its readiness gate;
- on SIGTERM: `Drain` (ranges move away while the app still serves), wait
  for the ranges to be released (bounded by `--drain-timeout`), linger
  (`--linger`, so routers still on the old generation finish), then `Close`
  (deregister). The app must keep serving through the drain, and on
  Kubernetes SIGTERM reaches regular containers together and native sidecars
  only after the main containers exit — neither orders the drain first. So
  the sidecar also serves a blocking `/drain` (POST or GET): the app's
  `preStop` hook calls it (`exec` + wget/curl to 127.0.0.1:9004), it runs
  the drain and linger and returns when they are done (200, or 504 when the
  drain timed out), and the later SIGTERM only deregisters; concurrent and
  repeated calls share one drain. The sidecar runs as a regular container.
  `/drain` answers only loopback or the pod's own IP unless
  `--drain-allow-remote` is set (the kubelet sends `httpGet` hooks from the
  node, so distroless apps need that flag plus a NetworkPolicy). Rejected: a
  `preStop` sleep in the app (guesses the drain time; the endpoint knows it);
  a native sidecar (stopped after the app, the wrong order);
- `superseded` (a newer incarnation of the task id registered) makes it exit
  non-zero, without draining or deregistering (that would evict the newer
  process);
- an app that turns unready after registration fails the sidecar's `/readyz`
  but does not drain it: a blip must not move every range off a healthy
  task. `--app-unready-drain` (off by default) drains and exits after a
  sustained outage, so a supervisor restarts it cleanly (a Rangelet cannot
  un-drain).

- **LEASED jobs are refused.** Before registering, the sidecar reads the
  job's consistency mode (`JobsService.GetJobStatus`, readable by the
  `dataplane` key) and exits non-zero with `ErrLeasedJob` for a LEASED job;
  an unreadable job is retried with the Rangelet's backoff (never registered
  blind), a key that cannot read it exits. As defense in depth, a registered
  sidecar whose assignment turns LEASED (job deleted and recreated under the
  same name) deregisters and exits without the drain and linger, since
  nothing it serves is exclusive. Why: a LEASED job's guarantee is that a
  task serves a key only while its Rangelet says `Owns`; the sidecar's
  Rangelet answers no one, because the unmodified app never asks. Rejected:
  letting the sidecar hold leases for an app that ignores them. The control
  plane would then treat the task as an exclusive owner and fence the
  previous one off the range, while the app kept serving every key it was
  sent, including through a lapsed lease or a REVOKING handoff: exclusivity
  is claimed and not provided, which is worse than not claiming it (the
  operator believes in a guarantee that is not there). Envoy-only
  deployments therefore get EVENTUAL affinity; `ranger extproc` itself still
  routes LEASED jobs whose backends embed the Rangelet.

Kubernetes-native membership (EndpointSlices) has since landed as the
`kubernetes` membership source
([kubernetes-membership.md](kubernetes-membership.md)): it makes the sidecar
unnecessary on Kubernetes but not elsewhere.

## Decision 8 — deployment

- **Helm**: `extproc.enabled` adds a Deployment + Service (+ PDB) for
  `ranger extproc` (gRPC port 9002, admin/health port 9003), its route table
  from a ConfigMap (`extproc.routes`), and the `proxy` key from an existing
  Secret. Envoy-sidecar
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
- Never let a client choose the destination. ext_proc overwrites or removes
  any incoming `x-gateway-destination-endpoint`, but ext_proc does not run
  on every request: a route may disable it, and with `failure_mode_allow:
true` a request proceeds when ext_proc is down or times out. Reading the
  header in the balancer would then let a client pin a backend of its
  choice (review finding M1). So every documented cluster config reads
  **only the `envoy.lb` dynamic metadata**, which clients cannot write
  (OverrideHost: a single `metadata` source; ORIGINAL_DST: `metadata_key`,
  never `use_http_header`), and the example strips the header in the
  route configuration (`request_headers_to_remove`, applied in the router
  after ext_proc), so a forged one never reaches a backend. The e2e test
  sends forged headers on a route with ext_proc disabled and with ext_proc
  stopped and requires that they steer nothing.
- The ext_proc listener authenticates nobody by default (Envoy-to-extproc over
  loopback or a pod network). Three controls, all optional, documented in
  SECURITY.md: a Helm NetworkPolicy (`extproc.networkPolicy`, admitting only
  the listed Envoy pods); mutual TLS (`--tls-cert`, `--tls-key`,
  `--tls-client-ca` → `RequireAndVerifyClientCert`; Helm `extproc.tls`); and
  `--max-concurrent-streams` (default 1024, at most 65536) bounding the
  streams one connection holds — Envoy opens another connection at the
  limit, so it bounds memory per connection without capping throughput.
  Rejected: an API key on each ext_proc stream (Envoy can send static
  `grpc_initial_metadata`, but a static shared secret in every Envoy config
  adds little over mTLS and a NetworkPolicy).
- The admin listener serves probes and metrics; pprof is off unless
  `--admin-pprof` is set, because the admin port is reachable on the pod IP
  and profiles reveal memory contents.

## Observability

Metrics (declared in `internal/metrics`): `ranger_extproc_requests` by job and
outcome (`routed`, `fallback`, `rejected`, `passthrough`) and reason;
`ranger_extproc_decision_duration` histogram (in-process path);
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
  owner; a forged destination header is ignored; Zipf-skewed traffic is
  rebalanced by the `router` load source alone; with ext_proc stopped and
  `failure_mode_allow: true`, requests still succeed via the fallback policy.

## Settled during implementation

Recorded here because each changes something stated above or adds to it.

- **Replica choice is rendezvous-hashed, not random.** `routing.Router`'s
  default picker spreads a multi-replica range uniformly at random, which
  would scatter one session's requests across replicas and defeat KV-cache
  affinity. `ranger extproc` gives its Routers a rendezvous picker: a key
  sticks to one replica while the replica set holds, and losing a replica
  moves only the keys it won. The fallback list in the destination is the
  other replicas in assignment order. The one exception is a
  _load-replicated_ range (the job's `min_replicas` is known and the range has
  more routable replicas than it, i.e. the balancer replicated it because it
  was hot): there rendezvous would keep even a single hot key on one replica,
  defeating the replication, so the job's `hot_picker` applies, `random` by
  default and `rendezvous` for affinity-sensitive jobs (see
  [hot-range-replication.md](hot-range-replication.md), Decision 6).
- **A route without `match` matches every request**, so a one-route table
  needs no Envoy per-route metadata.
- **Fail-open under a subset hint stays inside the subset**: the protocol
  forbids picking outside it, so a `fallback` route picks a subset member
  itself (rendezvous on the key) instead of naming no destination.
- **Set, don't remove-then-set.** The routed response overwrites the
  destination header (`OVERWRITE_IF_EXISTS_OR_ADD`) rather than removing
  and setting it in one mutation, so the result does not depend on the order
  Envoy applies the two lists; fallback and passthrough responses remove it.
- **Both new commands use command-scoped typed config** (`ExtprocConfig`,
  `SidecarConfig` in `proto/ranger/config/v1/config.proto`), not the server's
  `AppConfig`, whose `DATABASE_URL` is required.
- **Metrics on the request path bypass the registry's per-call attribute
  guard** (attribute sets are prebuilt per route and outcome and the specs
  are `Describe`d into the registry), because the guard cost more than the
  rest of the decision.
- **The round-trip latency target was not met** (see Decision 5); the
  in-process decision is well inside its budget.

## Measured

Benchmarks: `go test -run '^$' -bench . -benchtime 200000x -count 3
./internal/extproc/`, AMD EPYC 7413, GOMAXPROCS 4, on a shared machine with
a load average of ~110 on 48 cores (so tails are pessimistic). Assignment of
100k ranges over 1,000 tasks; requests with ~10 headers; the route records
load (reported every 5s in the background).

| Benchmark          | What it covers                                                 | mean         | p50        | p99        | allocs |
| ------------------ | -------------------------------------------------------------- | ------------ | ---------- | ---------- | ------ |
| `Decide`           | route, key, hash, range lookup, resolve, record load           | 0.47–0.72 µs | —          | —          | 0      |
| `HandleHeaders`    | + metrics and building the ext_proc response                   | 2.8–4.8 µs   | 2.1–2.7 µs | 7.8–21 µs  | 21     |
| `ProcessRoundTrip` | one bidi stream per request over loopback TCP (grpc-go client) | 237–287 µs   | 190–195 µs | 1.1–2.6 ms | 257    |

e2e (`go test -tags e2e ./e2e/envoy/`, Envoy v1.40.2 in Docker, real server
and Postgres): all five subtests pass in ~50s. In the load subtest the
backends' request shares under Zipf traffic went from max/mean 1.39 to 1.08
after one router-load rebalance (generation 7: `total_load` 406 req/s). The
compose example, run for 70s, went from 62% / 7% / 31% of requests per
backend to 33% / 32% / 35% within 15s, cache hit rates 85–97%.

## Roadmap after v0.2

1. JSON body key extraction (BUFFERED body mode per route).
2. ~~Kubernetes membership source (EndpointSlices), retiring the sidecar on
   Kubernetes.~~ Done ([kubernetes-membership.md](kubernetes-membership.md)).
3. A WASM or native router once a second hash implementation exists.
4. Load signals beyond request counts from the proxy: response-time-weighted
   cost from the `x-gateway-destination-endpoint-served` response path.
