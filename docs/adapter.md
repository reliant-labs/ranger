# Ranger from any language: `ranger adapter`

`ranger adapter` runs Ranger's Go router and rangelet next to your
application and serves them over a local gRPC API, `ranger.adapter.v1`. An
application in any language then routes keys to their owners, or owns keys
itself, through stubs generated from a proto Ranger publishes. It needs no
Ranger SDK in its own language. A thin Python client ships in
[`clients/python`](../clients/python); every other language uses its own
gRPC toolchain on [`proto/ranger/adapter/v1`](../proto/ranger/adapter/v1).

Design and rejected alternatives: [design/adapter.md](design/adapter.md).

| You want to…                                    | Use                                                                    |
| ----------------------------------------------- | ---------------------------------------------------------------------- |
| route through a proxy, with no Ranger code      | Envoy + `ranger extproc` ([envoy.md](envoy.md))                        |
| route keys yourself (any language)              | `ranger adapter --mode router`                                         |
| own keys: `Owns`, handles, ownership changes    | `ranger adapter --mode rangelet`                                       |
| membership only, for an app that checks nothing | `ranger sidecar` ([envoy.md](envoy.md#2-run-a-sidecar-beside-each-replica)) |
| a Go application                                | the Go SDK ([sdk-go.md](sdk-go.md)): no process hop                    |

## How it works

```
   ┌──────────────── pod ─────────────────────────────────────────┐
   │  app (Python, Java, …)  ── gRPC over unix socket ──►  ranger adapter ──► Ranger
   │     stubs from proto/ranger/adapter/v1     /run/ranger/adapter.sock     (dataplane / routing key)
   └──────────────────────────────────────────────────────────────┘
```

- **Router mode** (`--mode router`) follows the job's assignment and answers
  `RouterService`. `Route` and `RouteBatch` say where a key goes.
  `WatchAssignment` streams the routing table, so a client can route in its
  own process. `RecordLoad` reports load to the `router` load source.
- **Rangelet mode** (`--mode rangelet`) makes the application a task of the
  job. The adapter registers it, heartbeats, reports load and drains it on
  shutdown, and answers `RangeletService`: `Owns`, `AcquireHandle` and
  `CheckHandle` (continuity, fencing tokens), `OwnedRanges`,
  `WatchOwnership`, `RecordLoad` and `Drain`. It serves `RouterService` too,
  so a server can redirect a misrouted request to the key's owner.

Answers come from the adapter's in-memory copy of the assignment, so no call
waits on the control plane. Like the SDKs, the adapter **fails static**: if
Ranger is unreachable, it keeps answering from the last assignment. LEASED
ownership is the exception, because a lease lapses when it cannot be renewed.

## Running it

```bash
# Router: route keys for a client. A routing key (or proxy, with --report-load).
RANGER_API_KEY=$ROUTING_KEY ranger adapter --mode router \
    --ranger https://ranger:8080 --job kvcache

# Rangelet: this app is a task of the job. A dataplane key.
RANGER_API_KEY=$DATAPLANE_KEY ranger adapter --mode rangelet \
    --ranger https://ranger:8080 --job kvcache \
    --task-id "$POD_NAME" --address "$POD_IP:8000"
```

| Flag                                          | Env                                                 | Default                    | Meaning                                                                                                |
| --------------------------------------------- | --------------------------------------------------- | -------------------------- | ------------------------------------------------------------------------------------------------------ |
| `--mode`                                      | `RANGER_ADAPTER_MODE`                               | (required)                 | `router` or `rangelet`                                                                                 |
| `--ranger`, `--namespace`, `--job`            | `RANGER_URL`, `RANGER_NAMESPACE`, `RANGER_JOB`      | —, `default`, —            | the control plane and the job                                                                          |
| (none)                                        | `RANGER_API_KEY`                                    |                            | the key; environment only, so it never shows in a process listing                                     |
| `--socket`                                    | `RANGER_ADAPTER_SOCKET`                             | `/run/ranger/adapter.sock` | the API's unix socket (path under 108 bytes); empty for none                                           |
| `--socket-mode`                               | `RANGER_ADAPTER_SOCKET_MODE`                        | `0660`                     | the socket's permissions: the access control                                                           |
| `--listen-tcp`                                | `RANGER_ADAPTER_LISTEN_TCP`                         | (off)                      | also serve on TCP, loopback only (e.g. `127.0.0.1:9006`)                                               |
| `--listen-tcp-allow-remote`                   | `RANGER_ADAPTER_LISTEN_TCP_ALLOW_REMOTE`            | `false`                    | allow a non-loopback TCP address                                                                       |
| `--admin-addr`                                | `RANGER_ADAPTER_ADMIN_ADDR`                         | `:9005`                    | `/healthz`, `/readyz`, `/metrics`                                                                      |
| `--picker`                                    | `RANGER_ADAPTER_PICKER`                             | `rendezvous`               | replica choice: `rendezvous` (a key keeps to one replica) or `random`                                  |
| `--report-load`, `--reporter-id`              | `RANGER_ADAPTER_REPORT_LOAD`, `…_REPORTER_ID`       | `false`, hostname          | router mode: report `RecordLoad` to the router load source (proxy key)                                 |
| `--task-id`                                   | `TASK_ID`, then `POD_NAME`                          | hostname                   | rangelet mode: the task's stable id                                                                    |
| `--address`, or `--pod-ip` + `--app-port`     | `ADVERTISE_ADDR`, `POD_IP`, `RANGER_APP_PORT`       |                            | rangelet mode: where clients reach the **app**                                                         |
| `--capacity`, `--zone`, `--label k=v`         | `RANGER_CAPACITY`, `RANGER_ZONE`                    | 1, —, —                    | rangelet mode: task metadata                                                                           |
| `--auto-start`                                | `RANGER_ADAPTER_AUTO_START`                         | `false`                    | rangelet mode: register at once instead of on the app's `Start`                                        |
| `--drain-timeout`, `--linger`                 | `RANGER_DRAIN_TIMEOUT`, `RANGER_LINGER`             | `30s`, `2s`                | rangelet mode: shutdown drain bounds                                                                   |
| `--handle-ttl`, `--max-handles`               | `RANGER_ADAPTER_HANDLE_TTL`, `…_MAX_HANDLES`        | `10m`, `65536`             | rangelet mode: handle table bounds                                                                     |
| `--max-watchers`                              | `RANGER_ADAPTER_MAX_WATCHERS`                       | `64`                       | most open streams of each kind                                                                         |

At startup the adapter reads the job (`GetJobStatus`) to learn its hash
function. Until that read succeeds, every call answers `UNAVAILABLE` (`adapter
starting`) except `GetStatus`. If the key may not read the job, the process
exits, because no retry fixes that. Any other failure, such as the control
plane being unreachable or the job not created yet, is retried.

## Keys

Every call takes a `Key`, which holds exactly one of these:

- `text` — a string, hashed as its UTF-8 bytes;
- `raw` — bytes, hashed as they are;
- `slice_key` — a key-space position you computed yourself, below 2^63.

The adapter hashes `text` and `raw` with the job's hash (XXH64_63, specified
in [concepts.md](concepts.md#how-keys-become-positions)), so your client
needs no hash implementation. A PREHASHED job accepts only `slice_key`. A
`slice_key` at or above 2^63 is refused, not masked, so a hashing bug in
your client shows up as an error instead of a wrong route.

## Routing (Python)

```python
from ranger_adapter import RouterClient, LocalRouter

with RouterClient("unix:///run/ranger/adapter.sock") as router:
    router.wait_ready(timeout=30)
    route = router.route("user:42")      # route.address, route.task_id, route.replicas
    routes = router.route_batch(keys)    # up to 10,000 keys in one call

# Or route in process: no RPC per key.
local = LocalRouter("unix:///run/ranger/adapter.sock")
local.wait_ready(30)
local.route("user:42").address
```

`LocalRouter` subscribes to `WatchAssignment` and applies the routing rule
itself: hash, find the range, then rendezvous over its replicas. The rule is
specified in [design/adapter.md](design/adapter.md#decision-5--the-routing-rule-spec)
and a conformance test holds both sides to it, so `LocalRouter` and `Route`
agree for every key. Use `LocalRouter` when you route on a hot path or route
many keys per request. Use `RouterClient` when one local call per request is
cheap next to the request itself (see [Performance](#performance)).

## Owning keys (Python)

```python
from ranger_adapter import RangeletClient

rl = RangeletClient("unix:///run/ranger/adapter.sock")
rl.on_change(lambda acquired, released, initial: drop_cache(released))
start_http_server()          # bind first, then register:
rl.start()
rl.wait_ready(timeout=30)

def handle(key):
    if not rl.owns(key):
        return redirect_to(rl.router.route(key).address)   # 421 + owner
    with rl.handle(key) as h:
        value = compute(key)
        if not h.continuous():       # the key moved away (and maybe back) meanwhile
            return retry()
    rl.record_load(key)              # buffered; sent in batches
    return value

# On SIGTERM: drain while still serving, then exit.
rl.drain(wait=True)
```

- **`Start`.** Call `start()` once the application can serve: the task
  registers only then, so traffic never reaches an app that is not
  listening. If the application serves as soon as the pod runs, run the
  adapter with `--auto-start` instead.
- **Handles** live in the adapter, which returns an id for each. The table
  is bounded: `--max-handles`, the oldest evicted first, and `--handle-ttl`.
  A handle the adapter no longer holds is never `continuous`: it was
  released, expired, evicted, or taken before an adapter restart. Release
  handles; `continuous(release=True)` checks and releases in one call.
- **Ownership changes** stream from `WatchOwnership`. The first message
  lists everything owned. If your callback is slow, the changes in between
  are combined into one net difference.
- **Load:** `RecordLoad` takes batches of up to 10,000 samples. A cost of 0
  counts as one request. The Python client flushes every 50 ms or 512
  samples.
- **Drain:** `Drain(wait=true)` returns once the ranges have moved away and
  the linger has passed. A SIGTERM to the adapter starts the same drain and
  then deregisters, and the API keeps answering until then.

### LEASED jobs

In a LEASED job the adapter is fully supported. The lease belongs to the
adapter's rangelet:

- `Owns` and `CheckHandle` are true only under a covering lease.
- `AcquireHandle{wait: true}` waits out a handoff to this task (`WaitOwns`),
  bounded by your call's deadline.
- A handle carries the **fencing token** `(job_id, generation)`. Send it
  with every write to shared storage, and have the storage refuse a lower
  token.

Because the lease is the adapter's, **an application that cannot reach its
adapter must treat itself as owning nothing.** The Python client raises
`AdapterUnavailableError` from every ownership call. It never answers
"owned" by default.

## Other languages

Generate stubs from `proto/ranger/adapter/v1/*.proto`. The files import only
Google's well-known types, so any protoc toolchain compiles them:

```bash
# Go: github.com/reliant-labs/ranger/gen/ranger/adapter/v1 (published in the gen module)
# Java / Kotlin / C# / Rust / Node: your usual gRPC plugin, e.g.
buf generate --template buf.gen.yaml proto/ranger/adapter/v1
```

Point the channel at `unix:///run/ranger/adapter.sock`. The adapter also
speaks the Connect protocol, so plain HTTP with JSON works for scripts and
debugging:

```bash
curl --unix-socket /run/ranger/adapter.sock -H 'Content-Type: application/json' \
  -d '{"key": {"text": "user:42"}}' http://adapter/ranger.adapter.v1.RouterService/Route
```

## Kubernetes

Run the adapter as a **regular** container in the application's pod, with
the socket on a shared `emptyDir`. Do not make it a native sidecar: a native
sidecar receives SIGTERM only after the app has exited, so it could not
drain first. Both containers must be able to open the socket: run them as the
same UID, or share a group through `fsGroup`, and keep `--socket-mode 0660`.

```yaml
spec:
  terminationGracePeriodSeconds: 60 # > drain timeout + linger + the app's own shutdown
  securityContext: { fsGroup: 65532 }
  volumes:
    - name: ranger-socket
      emptyDir: { medium: Memory }
  containers:
    - name: app
      image: example/my-python-app
      ports: [{ name: http, containerPort: 8000 }]
      volumeMounts: [{ name: ranger-socket, mountPath: /run/ranger }]
      readinessProbe: { httpGet: { path: /healthz, port: http } }
    - name: ranger-adapter
      image: ghcr.io/reliant-labs/ranger:v0.6.0
      args: ["adapter", "--mode", "rangelet", "--app-port", "8000"]
      envFrom:
        - secretRef: { name: cart-ranger-dataplane } # RANGER_URL, RANGER_JOB, RANGER_API_KEY (a RangerJob credential)
      env:
        - { name: POD_NAME, valueFrom: { fieldRef: { fieldPath: metadata.name } } }
        - { name: POD_IP, valueFrom: { fieldRef: { fieldPath: status.podIP } } }
      volumeMounts: [{ name: ranger-socket, mountPath: /run/ranger }]
      ports: [{ name: adapter-admin, containerPort: 9005 }]
      readinessProbe: { httpGet: { path: /readyz, port: adapter-admin } }
      livenessProbe: { httpGet: { path: /healthz, port: adapter-admin } }
      resources: { requests: { cpu: 50m, memory: 32Mi } }
```

The adapter's `/readyz` succeeds once the task is started, registered and
holds an assignment, and fails while it drains. With the probe on the adapter
container, a pod receives Service traffic only while it is a member of the
job. A [`RangerJob`](../examples/kubernetes/rangerjob-cart.yaml) mints the
`dataplane` and `routing` keys into Secrets that `envFrom` can use directly.
On shutdown the adapter and the app receive SIGTERM together. The adapter
drains while the app keeps serving, as long as the app does not exit at once.
An app that handles SIGTERM itself calls `drain(wait=True)` before exiting.

## Security

- **Application → adapter:** the socket's file permissions are the only
  access control. Whoever can open the socket can route, read ownership,
  record load and drain the task. Nothing else is reachable through the
  adapter: no job, key or assignment writes. Keep the socket in a directory
  that only the pod's containers mount. TCP is off by default, loopback-only
  when on, and remote only with `--listen-tcp-allow-remote` (put a
  NetworkPolicy in front of it).
- **Adapter → Ranger:** a job-scoped key held only by the adapter: a
  `dataplane` key for rangelet mode, `routing` for router mode, and `proxy`
  when it reports load. The application never sees it.

See [SECURITY.md](../SECURITY.md).

## Performance

The adapter's work for one `Route` is a binary search, well under a
microsecond. The cost is the local RPC around it. These numbers are from a
shared 48-core machine at a load average of about 75, with 3 cores for the
benchmark. Tails on a quiet host are lower.

| Call (unix socket)                                 | p50    | p99    |
| -------------------------------------------------- | ------ | ------ |
| `Route`, Go gRPC client, one at a time             | 219 µs | 0.94 ms |
| `Route`, 8 concurrent callers, one connection      | 535 µs | 2.2 ms (≈ 12.8k calls/s) |
| `RouteBatch` of 100 keys                           | 0.92 ms | 2.4 ms |
| `Route`, Connect protocol + JSON (curl-style)      | 320 µs | 1.8 ms |

Python numbers (`clients/python/scripts/bench.py`) are in
[design/adapter.md](design/adapter.md#measured). Routing from the streamed
table in process (`LocalRouter`) costs no RPC: microseconds per key in Python
with the `xxhash` extra installed.

## Observability

Metrics on `--admin-addr` `/metrics`: `ranger_adapter_requests` (by method and
code), `ranger_adapter_handles`, `ranger_adapter_handle_evictions` (a steady
rate means the app leaks handles) and `ranger_adapter_watchers`, plus the SDK
logs. `GetStatus` gives the application's view: ready, generation, owned
fraction, lease expiry, misrouted requests and draining.
