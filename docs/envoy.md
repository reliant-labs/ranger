# Ranger behind Envoy

Put Envoy in front of a service and it gets Ranger's key affinity **without a
line of Ranger code in the service**: each request goes to the replica that
owns its key, keys are spread by measured load (hot keys split, cold ranges
merge), and when replicas come and go or load shifts, few keys move.

Think of it as a drop-in replacement for Envoy's `RING_HASH` / `MAGLEV` load
balancers that balances by load, or as an endpoint picker that keeps an LLM
session on the replica holding its KV cache. Ranger speaks the
[Gateway API Inference Extension endpoint-picker protocol][epp] (v1.0.0), so
it can be the picker for an `InferencePool`.

[epp]: https://github.com/kubernetes-sigs/gateway-api-inference-extension/tree/main/docs/proposals/004-endpoint-picker-protocol

The design, with the alternatives considered, is
[docs/design/envoy.md](design/envoy.md). A runnable demo is
[`examples/envoy/`](../examples/envoy/).

## How it fits together

```
client ─► Envoy ──(ext_proc: request headers)──► ranger extproc ──watch──► Ranger
            │  ◄──(x-gateway-destination-endpoint)──┘      ▲   └─load reports─►
            │                                              │
            └──► replica owning the key ◄── ranger sidecar ┘ (membership)
```

Three pieces, all subcommands of the one `ranger` binary and image:

| Piece            | Runs                        | Does                                                                                                                                                                                                                         |
| ---------------- | --------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ranger extproc` | beside Envoy (a Deployment) | An Envoy external processor. Per request: extract the key, look it up in a local copy of the job's assignment (no network on the request path), name the owner's `IP:port`. Counts requests per key range as the job's load. |
| `ranger sidecar` | beside each replica         | Registers the replica as a task of the job, heartbeats, drains it on shutdown. Replaces the SDK's Rangelet for an app that links no SDK.                                                                                     |
| Envoy            | your proxy, v1.35 or newer  | Calls `ranger extproc` (ext_proc filter) and routes to the named endpoint (OverrideHost load-balancing policy).                                                                                                              |

The SDK path (a Router in each client, a Rangelet in each server) still works
and can be mixed in: Envoy is for the services you do not want to modify.

## Quick start

The demo brings up Postgres, Ranger, Envoy, `ranger extproc`, three unmodified
cache backends with sidecars, and a load generator:

```bash
docker compose -f examples/envoy/docker-compose.yml up --build
curl -i localhost:10000/kv/hello   # note X-Served-By; repeat: the same backend
```

The load generator prints, every 5s, each backend's share of the requests and
its cache hit rate.

## 1. Create the job and keys

```bash
curl -sS -X POST "$RANGER_URL/services.jobs.v1.JobsService/CreateJob" \
  -H "Content-Type: application/json" -H "X-API-Key: $ADMIN_KEY" \
  -d '{"name": "kvcache", "spec": {"load_source": "router", "rebalance_interval": "30s"}}'

# for the sidecars: may register and heartbeat tasks of this job
ranger apikey create --name kvcache-sidecars --role dataplane --job default/kvcache
# for ranger extproc: may read the assignment and report load, nothing else
ranger apikey create --name kvcache-extproc --role proxy --job default/kvcache
```

`load_source: router` makes the job balance on the load `ranger extproc`
measures (one unit per routed request). Reports for a job on any other load
source are acknowledged but not stored. If extproc logs that `ReportLoad` is
refused with PermissionDenied, its key is a `routing` key: use a `proxy` key,
or set `record_load: false` on the routes. Without it the job uses the default
`rangelet` source, which expects SDK servers to report load — an unmodified
app reports none, and the job is balanced by key-space width alone.

## 2. Run a sidecar beside each replica

```bash
RANGER_API_KEY=<dataplane key> ranger sidecar \
  --ranger https://ranger:8080 --job kvcache \
  --task-id "$POD_NAME" --address "$POD_IP:8000" \
  --app-ready-url http://127.0.0.1:8000/healthz
```

| Flag                                  | Environment                      | Default                   | Meaning                                                                                                |
| ------------------------------------- | -------------------------------- | ------------------------- | ------------------------------------------------------------------------------------------------------ |
| `--ranger`                            | `RANGER_URL`                     | required                  | Ranger's base URL                                                                                      |
| `--namespace`, `--job`                | `RANGER_NAMESPACE`, `RANGER_JOB` | `default`, required       | the job                                                                                                |
| `--task-id`                           | `TASK_ID`, then `POD_NAME`       | the hostname              | stable task identity (a pod name)                                                                      |
| `--address`                           | `ADVERTISE_ADDR`                 | `<--pod-ip>:<--app-port>` | where Envoy reaches the app: an IP, or a name resolving to the IP Envoy's cluster has for the endpoint |
| `--pod-ip`, `--app-port`              | `POD_IP`, `RANGER_APP_PORT`      |                           | compose the default address                                                                            |
| `--capacity`, `--zone`, `--label k=v` | `RANGER_CAPACITY`, `RANGER_ZONE` |                           | as for any task                                                                                        |
| `--app-ready-url`                     | `RANGER_APP_READY_URL`           | none                      | register only once the app answers 2xx here; `/readyz` follows it                                      |
| `--app-unready-drain`                 | `RANGER_APP_UNREADY_DRAIN`       | never                     | drain and exit after the app has been unready this long                                                |
| `--drain-timeout`                     | `RANGER_DRAIN_TIMEOUT`           | 30s                       | on SIGTERM, how long to wait for the task's ranges to move away                                        |
| `--linger`                            | `RANGER_LINGER`                  | 2s                        | then how long to keep the registration for routers still on the old generation                         |
| `--health-addr`                       | `RANGER_SIDECAR_HEALTH_ADDR`     | `:9004`                   | `/healthz`, `/readyz`                                                                                  |
| `--drain-allow-remote`                | `RANGER_DRAIN_ALLOW_REMOTE`      | false                     | let `/drain` be called from outside the pod (see below)                                                |
| (none)                                | `RANGER_API_KEY`                 | required                  | a `dataplane` key                                                                                      |

The sidecar leaves in steps: **drain** (the task's ranges move away while
the app still serves), **wait** until it owns none, **linger** so routers
still on the old generation finish, then **deregister**. Kubernetes cannot be
relied on to run that before the app stops: it sends SIGTERM to a pod's
regular containers at the same moment, and to a native sidecar (an init
container with `restartPolicy: Always`) only _after_ the main containers have
exited. So run `ranger sidecar` as a **regular container**, and have the
**app's** `preStop` hook call the sidecar's blocking drain endpoint:

```yaml
containers:
  - name: app
    lifecycle:
      preStop:
        exec:
          command:
            ["wget", "-qO-", "--post-data=", "http://127.0.0.1:9004/drain"]
  - name: ranger-sidecar
    args: ["sidecar", "--job", "kvcache", "--app-port", "8000"]
terminationGracePeriodSeconds: 90 # > drain-timeout (30s) + linger (2s) + the app's own shutdown
```

`POST /drain` (or `GET`) on `--health-addr` runs the drain and linger and
**blocks until they are done**, so the app receives SIGTERM only after its
ranges have moved away, and keeps serving throughout. It answers `200` when
drained, `504` if the ranges were not all released within `--drain-timeout`
(the task is still draining; the app may go ahead and stop), and `200` at once
if the task never registered. It is idempotent: concurrent or repeated calls
and the SIGTERM that follows share one drain, and the SIGTERM then only
deregisters.

Use `exec`, not `httpGet`: the kubelet sends `httpGet` hook requests from the
node, not from inside the pod, and by default the sidecar accepts `/drain`
only from loopback or the pod's own IP — an unauthenticated `/drain` reachable
by other peers would let any of them take the task out of service. If the app
image has neither `wget` nor `curl` (distroless), use
`preStop: {httpGet: {path: /drain, port: 9004}}`, start the sidecar with
`--drain-allow-remote`, and restrict port 9004 with a NetworkPolicy. The hook's
time counts against `terminationGracePeriodSeconds`. Outside Kubernetes,
SIGTERM to the sidecar runs the same sequence.

An app that turns unready after registering fails the sidecar's `/readyz` but
is not drained, so a blip does not move its ranges.

**LEASED jobs.** A [LEASED](concepts.md#consistency-mode) job promises each key
one exclusive owner, but only an app that checks `Owns` (or `WaitOwns`) before
acting on a key can keep that promise. The sidecar's Rangelet cannot check for
an app that never asks it, and would hold leases on behalf of an app that
ignores them: a false guarantee. So **`ranger sidecar` refuses LEASED jobs**.
Before registering it reads the job's consistency mode (a
`JobsService.GetJobStatus` call, which the sidecar's `dataplane` key may make)
and, if the job is LEASED, exits non-zero with `ErrLeasedJob`:

```
sidecar: refusing a LEASED job: job default/kvcache is LEASED; ranger sidecar
cannot provide exclusive ownership for an app that does not check Owns — use
the Go SDK (rangelet) in the app, or make the job EVENTUAL
```

It never registers, so no ranges are assigned to the task. If the job is
unreadable (not created yet, control plane down) the sidecar does not register
blind and does not crash-loop: it logs and retries with backoff until it can
read the job or is stopped. A key that is not valid for the job (401/403) is a
configuration error and exits at once. If a registered sidecar finds its job
turned LEASED (deleted and recreated under the same name), it deregisters and
exits without a drain.

**What Envoy-only deployments get.** `ranger extproc` plus `ranger sidecar` is
**EVENTUAL affinity**: requests for a key are steered to its owner, and during
a handoff two replicas may briefly both serve it. `ranger extproc` itself can
route a LEASED job whose backends embed the Rangelet (the Go SDK): it routes to
the key's ACTIVE replicas, else its PENDING ones, and never to REVOKING ones.
Requests for a range mid-handoff therefore go to its incoming (PENDING) task,
which waits out the handoff (`rangelet.WaitOwns`); a REVOKING replica is never
named in the destination, not even as a failover endpoint.
The exclusivity then comes from the backends' `Owns` checks, not from Envoy.

## 3. Run ranger extproc

The route table says which jobs to follow and, per route, where the key is:

```yaml
jobs: # every job is followed from startup (at most max_jobs, default 64)
  - name: default/kvcache
  # - name: default/sessions
  #   prehashed: true      # PREHASHED job: keys are 63-bit integers, decimal or 0x-hex
routes:
  - name: kv # Envoy selects a route by name (below)
    job: default/kvcache
    match: # optional, used when Envoy names no route; all conditions must hold
      path_prefix: /kv/
      # authority: kv.example.com
      # header: {name: x-tenant, value: acme}
    key: # tried in order; the first non-empty value is the key
      - header: x-session-id # any header; gRPC metadata are headers too
      - path_regex: "^/kv/([^/?]+)" # first capture group
      - path_segment: 1 # 0-based "/"-separated segment: /kv/{key}
      - query: key # ?key=...
    max_endpoints: 1 # >1 also lists the range's other replicas, for Envoy retries
    on_missing_key: fallback # fallback | reject
    on_unroutable: fallback # fallback | reject
    record_load: true # count each routed request toward the router load source
    clear_route_cache: false # true only if an Envoy route matches on the destination header
```

Path and query keys are percent-decoded, so `/kv/user%3A42` is the key
`user:42` — the same key an SDK client routes with `RouteString("user:42")`.

```bash
RANGER_API_KEY=<proxy key> ranger extproc --ranger https://ranger:8080 --routes routes.yaml
```

| Flag                       | Environment                             | Default                                                   |
| -------------------------- | --------------------------------------- | --------------------------------------------------------- |
| `--ranger`                 | `RANGER_URL`                            | `http://localhost:8080`                                   |
| `--routes`                 | `RANGER_EXTPROC_ROUTES`                 | required                                                  |
| `--listen-addr`            | `RANGER_EXTPROC_LISTEN_ADDR`            | `:9002` (gRPC: ext_proc + health)                         |
| `--admin-addr`             | `RANGER_EXTPROC_ADMIN_ADDR`             | `:9003` (`/healthz`, `/readyz`, `/metrics`)               |
| `--admin-pprof`            | `RANGER_EXTPROC_ADMIN_PPROF`            | false (`/debug/pprof` on the admin port; keep it private) |
| `--tls-cert`, `--tls-key`  | `RANGER_EXTPROC_TLS_CERT`, `_KEY`       | plaintext HTTP/2 (h2c)                                    |
| `--tls-client-ca`          | `RANGER_EXTPROC_TLS_CLIENT_CA`          | none; set it to require client certificates (mutual TLS)  |
| `--max-concurrent-streams` | `RANGER_EXTPROC_MAX_CONCURRENT_STREAMS` | 1024 per Envoy connection                                 |
| `--ready-timeout`          | `RANGER_EXTPROC_READY_TIMEOUT`          | 30s                                                       |
| `--resolve-interval`       | `RANGER_EXTPROC_RESOLVE_INTERVAL`       | 30s                                                       |
| `--log-level`              | `RANGER_EXTPROC_LOG_LEVEL`              | info                                                      |
| `--otlp-endpoint`          | `RANGER_EXTPROC_OTLP_ENDPOINT`          | none                                                      |
| (none)                     | `RANGER_API_KEY`                        | a `proxy` key                                             |

At startup every job in the route table is checked: a job that does not
exist, or that the key may not read, stops the process with an error — a
typo in the route table fails the rollout instead of routing nothing.
`/readyz` (and gRPC health `readiness`) turn ready once every job has an
assignment and the task addresses have been resolved once. A job still
without an assignment after `--ready-timeout` does not hold the others back:
the process becomes ready, logs an error naming the job, reports it in
`ranger_extproc_jobs_waiting`, `/readyz` says `degraded`, and that job's
routes fall back until it gets one. Run two or more replicas; each follows
the assignment on its own, so they agree within the propagation delay of a
generation.

With Helm, the chart deploys it:

```bash
helm upgrade --install ranger ./charts/ranger \
  --set database.existingSecret=ranger-db \
  --set extproc.enabled=true \
  --set extproc.apiKey.existingSecret=ranger-extproc-key \
  --set-file extproc.routes=routes.yaml   # or give extproc.routes in a values file
```

Lock the listener down: `extproc.networkPolicy` (`enabled: true` and
`grpcFrom` naming your Envoy pods) admits only them, and `extproc.tls`
(`existingSecret` with the server certificate, `clientCASecret` with the CA
that signs the Envoys' client certificates) makes it mutual TLS. Configure
Envoy's `ranger_extproc` cluster with a matching `UpstreamTlsContext`. See
[SECURITY.md](../SECURITY.md#envoy-integration-ranger-extproc-ranger-sidecar).

## 4. Configure Envoy

[`examples/envoy/envoy.yaml`](../examples/envoy/envoy.yaml) is a complete,
validated configuration (Envoy v1.40.2). The essentials:

```yaml
http_filters:
  - name: envoy.filters.http.ext_proc
    typed_config:
      "@type": type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExternalProcessor
      grpc_service:
        { envoy_grpc: { cluster_name: ranger_extproc }, timeout: 1s }
      failure_mode_allow: true # fail open: if ranger extproc is down, Envoy's fallback balancer picks
      message_timeout: 0.2s
      processing_mode: { request_header_mode: SEND, response_header_mode: SKIP }
      metadata_options: { receiving_namespaces: { untyped: ["envoy.lb"] } } # REQUIRED, or the metadata is dropped
  - name: envoy.filters.http.router
```

Per Envoy route, name the Ranger route — clients cannot set this — and strip
the destination header before requests leave Envoy (route configuration
header removal runs in the router, after ext_proc; the balancer reads the
metadata, so nothing upstream needs the header):

```yaml
request_headers_to_remove: [x-gateway-destination-endpoint] # on the route_config
routes:
  - match: { prefix: "/kv/" }
    route: { cluster: backends }
    typed_per_filter_config:
      envoy.filters.http.ext_proc:
        "@type": type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExtProcPerRoute
        overrides:
          { grpc_initial_metadata: [{ key: x-ranger-route, value: kv }] }
  - match: { prefix: "/" } # not Ranger's
    route: { cluster: backends }
    typed_per_filter_config:
      envoy.filters.http.ext_proc:
        "@type": type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExtProcPerRoute
        disabled: true
```

The `ranger_extproc` cluster must speak HTTP/2
(`typed_extension_protocol_options` → `explicit_http_config:
{http2_protocol_options: {}}`). The backends cluster lists every replica (EDS,
or a headless Service resolved with `STRICT_DNS`) and balances with
**OverrideHost** (Envoy ≥ 1.35):

```yaml
load_balancing_policy:
  policies:
    - typed_extension_config:
        name: envoy.load_balancing_policies.override_host
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.override_host.v3.OverrideHost
          override_host_sources:
            # Metadata ONLY. Never add `header: x-gateway-destination-endpoint`:
            # a client can send the header, and whenever ext_proc does not
            # run (disabled on a route, down, timed out with
            # failure_mode_allow) the header would pin the client's choice.
            - metadata:
                {
                  key: envoy.lb,
                  path: [{ key: x-gateway-destination-endpoint }],
                }
          fallback_policy:
            policies:
              - typed_extension_config:
                  name: envoy.load_balancing_policies.round_robin
                  typed_config:
                    "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.round_robin.v3.RoundRobin
```

OverrideHost only routes to members of the cluster, and with the metadata as
its only source a client cannot steer it at all: clients can send headers,
never dynamic metadata. It is marked _alpha_ in Envoy.

**Envoy older than 1.35** has no OverrideHost. Use an `ORIGINAL_DST` cluster
that reads the dynamic metadata (never the header, which a client can send if
ext_proc is skipped):

```yaml
- name: backends
  type: ORIGINAL_DST
  lb_policy: CLUSTER_PROVIDED
  connect_timeout: 1s
  original_dst_lb_config:
    metadata_key:
      { key: envoy.lb, path: [{ key: x-gateway-destination-endpoint }] }
```

An ORIGINAL_DST cluster takes one address (keep `max_endpoints: 1`), connects
to whatever it is given, and has no fallback: a request Ranger cannot route is
a 503, so `fallback` behaves like `reject` there.

## Failure behavior

| Situation                            | `fallback` (default)                                   | `reject`                |
| ------------------------------------ | ------------------------------------------------------ | ----------------------- |
| no key in the request                | Envoy's fallback balancer picks                        | 503 `missing_key`       |
| the job has no assignment yet        | fallback balancer                                      | 503 `no_assignment`     |
| Ranger unreachable                   | routing continues on the last assignment (fail static) | same                    |
| the owner's address does not resolve | next replica; none left → fallback balancer            | 503 `unresolvable`      |
| `ranger extproc` down or slow        | Envoy's `failure_mode_allow: true` → fallback balancer | `false` → Envoy 500/504 |

Ranger's 503s carry `x-ranger-reason` (and gRPC status UNAVAILABLE for gRPC
requests). A client-supplied `x-gateway-destination-endpoint` is always
removed or overwritten.

Routing through Envoy has the same consistency as Ranger's SDK router:
affinity holds except while a range moves, when requests may reach the old
owner for the propagation delay of the new generation (typically well under a
second). An app that must never serve a key it does not own needs the SDK's
`rangelet.Owns`.

## Inference gateways (endpoint-picker protocol)

`ranger extproc` follows the endpoint-picker protocol v1.0.0: the destination
is set in both the `x-gateway-destination-endpoint` header and the `envoy.lb`
dynamic metadata, with fallbacks comma-separated when `max_endpoints > 1`; a
subset hint (`envoy.lb.subset_hint` → `x-gateway-destination-endpoint-subset`)
restricts the pick to the listed endpoints (an empty subset is a 503); gRPC
health serves `liveness`, `readiness` and
`envoy.service.ext_proc.v3.ExternalProcessor`.

For session affinity, key on the session or conversation id
(`header: x-session-id`). Ranger does not parse request bodies yet (a JSON
body key is on the roadmap), score endpoints by live queue depth, or watch
`InferencePool` objects: membership comes from `ranger sidecar` beside each
model server.

## Observability

`ranger extproc` exports, on `/metrics` and over OTLP:

- `ranger_extproc_requests{job, outcome, reason}` — `routed`, `fallback`,
  `rejected`, `passthrough`, and why;
- `ranger_extproc_decision_duration{job}` — in-process decision time;
- `ranger_extproc_streams` — open ext_proc streams.

A rising `fallback` rate with reason `no_assignment` or `unresolvable` is the
first thing to alert on.
