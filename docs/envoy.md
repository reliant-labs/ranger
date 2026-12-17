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
[`examples/envoy/`](../examples/envoy/). On Kubernetes, Ranger can read the
replicas from their Service instead, and nothing Ranger-specific runs beside
the app at all: [On Kubernetes: no sidecar](#on-kubernetes-no-sidecar). In an
Istio mesh the chart wires the same picker into the mesh's own proxies:
[Ranger in an Istio mesh](istio.md).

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
| `ranger sidecar` | beside each replica         | Registers the replica as a task of the job, heartbeats, drains it on shutdown. Replaces the SDK's Rangelet for an app that links no SDK. Not needed on Kubernetes with `membership_source: "kubernetes"`.                    |
| Envoy            | your proxy, v1.35 or newer  | Calls `ranger extproc` (ext_proc filter) and routes to the named endpoint (OverrideHost load-balancing policy).                                                                                                              |

The SDK path (a Router in each client, a Rangelet in each server) still works
and can be mixed in: Envoy is for the services you do not want to modify.

On Kubernetes, a job with `membership_source: "kubernetes"` takes its tasks
from the EndpointSlices of the app's Service, so `ranger sidecar` drops out:
`ranger extproc` and Envoy are the only pieces
([below](#on-kubernetes-no-sidecar)).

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

**What Envoy-only deployments get.** `ranger extproc` plus `ranger sidecar`
(or Kubernetes membership, which refuses LEASED jobs too) is
**EVENTUAL affinity**: requests for a key are steered to its owner, and during
a handoff two replicas may briefly both serve it. `ranger extproc` itself can
route a LEASED job whose backends embed the Rangelet (the Go SDK): it routes to
the key's ACTIVE replicas, else its PENDING ones, and never to REVOKING ones.
Requests for a range mid-handoff therefore go to its incoming (PENDING) task,
which waits out the handoff (`rangelet.WaitOwns`); a REVOKING replica is never
named in the destination, not even as a failover endpoint.
The exclusivity then comes from the backends' `Owns` checks, not from Envoy.

## 3. Run ranger extproc

> **Note: `hot_picker` and key affinity.** When a job's `max_replicas` is above
> its `min_replicas`, Ranger replicates hot ranges, and `hot_picker: random`
> (the default) then spreads those ranges' requests per request, so a key on
> such a range no longer keeps to one replica. Jobs where affinity matters more
> than spreading (an LLM's per-session KV cache) should set
> `hot_picker: rendezvous` or keep `max_replicas = 1`.
>
> **Upgrading:** a job already running with `max_replicas > 1` before this
> release has replicas the old balancer added. They count as load-replicated, so
> their requests are spread until the new balancer's cooling step removes them,
> which takes a few rebalances (bounded by `move_churn` per round). Set
> `hot_picker: rendezvous` when you upgrade to avoid the transient.
>
> At startup `ranger extproc` logs each job's effective `picker` and
> `hot_picker`; `ranger_extproc_hot_routes{job}` counts the requests the hot
> picker routed.

The route table says which jobs to follow and, per route, where the key is:

```yaml
jobs: # every job is followed from startup (at most max_jobs, default 64)
  - name: default/kvcache
  # - name: default/sessions
  #   prehashed: true      # PREHASHED job: keys are 63-bit integers, decimal or 0x-hex
  #   hot_picker: random   # random (default) | rendezvous; see "Hot ranges" below
routes:
  - name: kv # Envoy selects a route by name (below)
    job: default/kvcache
    match: # optional; all conditions must hold (below)
      path_prefix: /kv/
      # authority: kv.example.com
      # header: {name: x-tenant, value: acme}
    # allowed_callers:       # optional: only these callers may use the route (below)
    #   namespaces: [shop]
    #   principals: ["cluster.local/ns/istio-system/sa/istio-ingressgateway-service-account"]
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

`match` decides which requests are the route's. When Envoy names no route,
routes are tried in order and the first whose `match` holds (a route with none
matches everything) is used. When Envoy names one (`x-ranger-route`), that route
is used only if its `match` also holds, and any other request is passed through
untouched (`no_route`), with no load recorded. This lets a route enabled on a
shared Envoy virtual host, such as a gateway's wildcard host, serve only its own
authority. Before this check, a named route ignored its own `match`; a route
table that relied on that must drop the `match` or make it hold.

`allowed_callers` restricts who may use a route. A caller is admitted by the
namespace of its SPIFFE ID (`namespaces`, matched in any trust domain, as Istio's
`source.namespaces` does) or by its whole `<trust domain>/ns/<ns>/sa/<sa>`
principal (`principals`, which pins the trust domain and the service account). A
caller that is not listed has its stream ended with `PermissionDenied` (counted
as reason `forbidden`), and Envoy then proceeds as if extproc were unavailable
(see [Failure behavior](#failure-behavior)). It needs an identity source
(`--caller-identity`, below); a route table with `allowed_callers` and no source
fails at startup. A route without it admits every caller that can reach extproc.
Anything that can open an ext_proc stream can name any route, so bind routes
whenever the callers are not all trusted equally
([Istio](istio.md#security) does this by default).

**Hot ranges.** A key keeps to one replica by rendezvous hashing of the key, so
the replicas of an ordinary range share its keys, not one key's requests. When
the job's balancer replicates a _hot_ range (a job with `max_replicas` above
`min_replicas`; see [hot-range replication](design/hot-range-replication.md)),
one key can carry more load than one replica serves, and rendezvous would keep
all of it on one replica. So for a range whose routable replicas outnumber the
job's `min_replicas` (a **load-replicated** range) the route picks per request
with the job's `hot_picker`: `random` (the default) spreads even a single hot
key over every replica of the range, `rendezvous` keeps each key on one
replica as for any other range. Every other range always uses rendezvous.
Replicas that exist for availability (`min_replicas > 1`) keep key affinity
unless the range was replicated for load.

> **LLM and KV-cache jobs.** A session whose requests reach a second replica
> recomputes its prefix there. For affinity-sensitive jobs set
> `hot_picker: rendezvous` on the job, or leave `max_replicas` at its default
> (equal to `min_replicas`), so no range is ever replicated for load.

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
| `--caller-identity`        | `RANGER_EXTPROC_CALLER_IDENTITY`        | `none`; where `allowed_callers` reads the caller (below)  |
| `--max-concurrent-streams` | `RANGER_EXTPROC_MAX_CONCURRENT_STREAMS` | 1024 per Envoy connection                                 |
| `--ready-timeout`          | `RANGER_EXTPROC_READY_TIMEOUT`          | 30s                                                       |
| `--resolve-interval`       | `RANGER_EXTPROC_RESOLVE_INTERVAL`       | 30s                                                       |
| `--log-level`              | `RANGER_EXTPROC_LOG_LEVEL`              | info                                                      |
| `--otlp-endpoint`          | `RANGER_EXTPROC_OTLP_ENDPOINT`          | none                                                      |
| (none)                     | `RANGER_API_KEY`                        | a `proxy` key                                             |

`--caller-identity` says where extproc learns who the caller is, for
`allowed_callers`. `none` (the default) identifies no one. `tls-client-cert`
takes the URI SAN (a SPIFFE ID) of the client certificate extproc verified, so it
needs `--tls-client-ca` (mutual TLS) and suits plain Envoy: give each Envoy a
certificate whose SPIFFE ID names it. A certificate with more than one URI SAN
identifies no one (a SPIFFE certificate has exactly one). `forwarded-client-cert`
reads the `x-forwarded-client-cert` header, so use it only behind an Istio
sidecar of extproc's own that sanitizes the header
(`proxyHeaders.forwardedClientCert: SANITIZE_SET`); the chart sets it up
([Istio](istio.md#security)). extproc trusts the header only on a connection from
a loopback address (the sidecar's own), accepts it only with exactly one element
holding a SPIFFE URI, and treats anything else as no identity; its readiness
waits for the sidecar's `127.0.0.1:15021/healthz/ready`. It is refused together
with `--tls-cert`. Refusals are counted in
`ranger_extproc_caller_identity_refused{reason}`.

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
that signs the Envoys' client certificates) makes it mutual TLS; with
`--caller-identity tls-client-cert` and `allowed_callers`, it also limits which
Envoy may use which route. Configure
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

## On Kubernetes: no sidecar

A job with `membership_source: "kubernetes"` takes its tasks from the
EndpointSlices of a Service instead of from heartbeats: the control-plane
replica leading the job watches the Service, every ready pod behind it is a
task, and a terminating pod is drained and dropped within about a second
([concepts](concepts.md#membership-sources),
[design](design/kubernetes-membership.md)). Step 2 goes away. An Envoy-only
deployment on Kubernetes is:

- the app's Deployment and Service, unmodified: no sidecar container, no
  `preStop` drain hook, no Ranger key in the pod;
- a job naming the Service, on the `router` load source;
- `ranger extproc` and Envoy, configured exactly as in steps 3 and 4.

The server must be allowed to watch the Service's namespace, with RBAC to read
its EndpointSlices; the chart's `kubernetesMembership` values set up both
([Install Ranger on Kubernetes](kubernetes.md#kubernetes-membership)). A
server without it refuses the job spec.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: kvcache, namespace: shop }
spec:
  replicas: 3
  selector: { matchLabels: { app: kvcache } }
  template:
    metadata: { labels: { app: kvcache } }
    spec:
      containers:
        - name: app
          image: registry.example.com/kvcache:1.0 # nothing Ranger-specific
          ports: [{ name: http, containerPort: 8000 }]
          readinessProbe: { httpGet: { path: /healthz, port: http } }
---
apiVersion: v1
kind: Service
metadata: { name: kvcache, namespace: shop }
spec:
  clusterIP: None # headless: Envoy's STRICT_DNS cluster resolves the pod IPs
  selector: { app: kvcache }
  ports: [{ name: http, port: 8000, targetPort: http }]
```

```bash
curl -sS -X POST "$RANGER_URL/services.jobs.v1.JobsService/CreateJob" \
  -H "Content-Type: application/json" -H "X-API-Key: $ADMIN_KEY" \
  -d '{"name": "kvcache", "spec": {
        "membership_source": "kubernetes",
        "membership_source_params": {"namespace": "shop", "service": "kvcache", "port": "http"},
        "load_source": "router", "rebalance_interval": "30s"}}'

# for ranger extproc, as in step 1; no dataplane key: nothing in the pods calls Ranger
ranger apikey create --name kvcache-extproc --role proxy --job default/kvcache
```

`membership_source_params.namespace` is the Service's Kubernetes namespace;
the job's own namespace (`default` here) is Ranger's and unrelated. `port`
names the Service port and may be omitted when the Service has only one;
`managed_by` (Kubernetes' own endpoint-slice controller by default) names
the controller whose slices are trusted, and `address_type` (`IPv4` by
default, or `IPv6`) picks the family on a
dual-stack Service.

Each ready pod becomes a task whose id is the pod name and whose address is
the pod IP and the endpoint port of the named Service port, i.e. the
container port it targets (`10.42.0.17:8000`), never the Service's virtual
IP. That is the `IP:port` both Envoy cluster kinds match: the endpoints
OverrideHost chooses among (EDS, or the headless Service resolved with
`STRICT_DNS`) and the address an `ORIGINAL_DST` cluster connects to. So the
route table and the Envoy configuration of steps 3 and 4 are unchanged, and
since the addresses are IP literals `ranger extproc` resolves nothing.

The pod spec already carries what the sidecar's flags did: the readiness
probe replaces `--app-ready-url` (a pod that is not ready is not a member),
and the endpoint's `terminating` condition replaces the `/drain` hook. A
rollout, a scale-down or `kubectl delete pod` marks the endpoint terminating;
while it is still serving, the task is DRAINING and its ranges move away at
once, then it leaves. The same moment starts the pod's shutdown (its
`preStop` hook, then SIGTERM), so an app that exits on SIGTERM straight away
can still be sent requests for its keys until the new generation reaches
`ranger extproc` (typically well under a second) — the window every load
balancer in front of a Service has. If that matters, give the app a short
`preStop` sleep, or have it keep serving for a moment after SIGTERM.

**Not for LEASED jobs.** `membership_source: "kubernetes"` with
`consistency: LEASED` is refused (InvalidArgument): a LEASED task's leases are
granted and renewed by its own heartbeats, and an EndpointSlice says nothing
about what a process may still serve. Envoy-only deployments on Kubernetes
get EVENTUAL affinity, as with the sidecar.

Backends that embed a Rangelet anyway (to call `Owns`, or to report load per
key on the `rangelet` load source) can join such a job if their task id is
the pod name (`TASK_ID` from the downward API's `metadata.name`); Kubernetes
stays the only membership authority, and their heartbeats carry only load.
Off Kubernetes, or in a namespace Ranger may not watch, use `ranger sidecar`.

## Failure behavior

| Situation                            | `fallback` (default)                                   | `reject`                |
| ------------------------------------ | ------------------------------------------------------ | ----------------------- |
| no key in the request                | Envoy's fallback balancer picks                        | 503 `missing_key`       |
| the job has no assignment yet        | fallback balancer                                      | 503 `no_assignment`     |
| Ranger unreachable                   | routing continues on the last assignment (fail static) | same                    |
| the owner's address does not resolve | next replica; none left → fallback balancer            | 503 `unresolvable`      |
| `ranger extproc` down or slow        | Envoy's `failure_mode_allow: true` → fallback balancer | `false` → Envoy 500/504 |
| caller not in `allowed_callers`      | stream ends `PermissionDenied`; as extproc failing     | same                    |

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
model server or, on Kubernetes, from the model servers' Service
([no sidecar](#on-kubernetes-no-sidecar)).

Gateways that stream bodies to the picker work too: in Envoy's
`FULL_DUPLEX_STREAMED` mode (which Istio's `InferencePool` support uses) Envoy
forwards only the body chunks the processor sends back, so `ranger extproc`
echoes each chunk unchanged as it arrives and never buffers it. Istio's
`InferencePool` gateways, with `ranger extproc` as the `endpointPickerRef`, are
covered in [Ranger in an Istio mesh](istio.md#gateway-api-inferencepool).

## Observability

`ranger extproc` exports, on `/metrics` and over OTLP:

- `ranger_extproc_requests{job, outcome, reason}` — `routed`, `fallback`,
  `rejected`, `passthrough`, and why;
- `ranger_extproc_hot_routes{job}` — routed requests whose replica the job's
  `hot_picker` chose (a load-replicated range); a subset of `routed`;
- `ranger_extproc_decision_duration{job}` — in-process decision time;
- `ranger_extproc_streams` — open ext_proc streams;
- `ranger_extproc_caller_identity_refused{reason}` — callers whose identity
  was not accepted (`no_header`, `invalid_header`, `non_loopback_peer`,
  `invalid_certificate`); see `--caller-identity`.

A rising `fallback` rate with reason `no_assignment` or `unresolvable` is the
first thing to alert on.
