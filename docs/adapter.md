# Ranger from any language: `ranger adapter`

`ranger adapter` runs Ranger's Go router and rangelet next to your
application and serves them over a local gRPC API, `ranger.adapter.v1`. An
application in any language then routes keys to their owners, or owns keys
itself, through stubs generated from a proto Ranger publishes. It needs no
Ranger SDK in its own language. A thin Python client is on PyPI
(`pip install 'ranger-adapter[fast]'`, source in
[`clients/python`](../clients/python)); every other language uses its own
gRPC toolchain on [`proto/ranger/adapter/v1`](../proto/ranger/adapter/v1).

Design and rejected alternatives: [design/adapter.md](design/adapter.md).

| You want to…                                    | Use                                                                         |
| ----------------------------------------------- | --------------------------------------------------------------------------- |
| route through a proxy, with no Ranger code      | Envoy + `ranger extproc` ([envoy.md](envoy.md))                             |
| route keys yourself (any language)              | `ranger adapter --mode router`                                              |
| own keys: `Owns`, handles, ownership changes    | `ranger adapter --mode rangelet`                                            |
| membership only, for an app that checks nothing | `ranger sidecar` ([envoy.md](envoy.md#2-run-a-sidecar-beside-each-replica)) |
| a Go application                                | the Go SDK ([sdk-go.md](sdk-go.md)): no process hop                         |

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

| Flag                                      | Env                                            | Default                    | Meaning                                                                                    |
| ----------------------------------------- | ---------------------------------------------- | -------------------------- | ------------------------------------------------------------------------------------------ |
| `--mode`                                  | `RANGER_ADAPTER_MODE`                          | (required)                 | `router` or `rangelet`                                                                     |
| `--ranger`, `--namespace`, `--job`        | `RANGER_URL`, `RANGER_NAMESPACE`, `RANGER_JOB` | —, `default`, —            | the control plane and the job                                                              |
| (none)                                    | `RANGER_API_KEY`                               |                            | the key; environment only, so it never shows in a process listing                          |
| `--socket`                                | `RANGER_ADAPTER_SOCKET`                        | `/run/ranger/adapter.sock` | the API's unix socket (path under 108 bytes); empty for none                               |
| `--socket-mode`                           | `RANGER_ADAPTER_SOCKET_MODE`                   | `0660`                     | the socket's permissions: the access control                                               |
| `--listen-tcp`                            | `RANGER_ADAPTER_LISTEN_TCP`                    | (off)                      | also serve on TCP, loopback only (e.g. `127.0.0.1:9006`)                                   |
| `--listen-tcp-allow-remote`               | `RANGER_ADAPTER_LISTEN_TCP_ALLOW_REMOTE`       | `false`                    | allow a non-loopback TCP address                                                           |
| `--allow-shared-socket-dir`               | `RANGER_ADAPTER_ALLOW_SHARED_SOCKET_DIR`       | `false`                    | allow a socket directory others may write without the sticky bit (an `emptyDir`)           |
| `--admin-addr`                            | `RANGER_ADAPTER_ADMIN_ADDR`                    | `:9005`                    | `/healthz`, `/readyz`, `/metrics`                                                          |
| `--picker`                                | `RANGER_ADAPTER_PICKER`                        | `rendezvous`               | replica choice: `rendezvous` (a key keeps to one replica) or `random`                      |
| `--hot-picker`                            | `RANGER_ADAPTER_HOT_PICKER`                    | `random`                   | replica choice for a load-replicated range: `random` (spreads one hot key) or `rendezvous` |
| `--report-load`, `--reporter-id`          | `RANGER_ADAPTER_REPORT_LOAD`, `…_REPORTER_ID`  | `false`, hostname          | router mode: report `RecordLoad` to the router load source (proxy key)                     |
| `--task-id`                               | `TASK_ID`, then `POD_NAME`                     | hostname                   | rangelet mode: the task's stable id                                                        |
| `--address`, or `--pod-ip` + `--app-port` | `ADVERTISE_ADDR`, `POD_IP`, `RANGER_APP_PORT`  |                            | rangelet mode: where clients reach the **app**                                             |
| `--capacity`, `--zone`, `--label k=v`     | `RANGER_CAPACITY`, `RANGER_ZONE`               | 1, —, —                    | rangelet mode: task metadata                                                               |
| `--auto-start`                            | `RANGER_ADAPTER_AUTO_START`                    | `false`                    | rangelet mode: register at once instead of on the app's `Start`                            |
| `--drain-timeout`, `--linger`             | `RANGER_DRAIN_TIMEOUT`, `RANGER_LINGER`        | `30s`, `2s`                | rangelet mode: shutdown drain bounds                                                       |
| `--handle-ttl`, `--max-handles`           | `RANGER_ADAPTER_HANDLE_TTL`, `…_MAX_HANDLES`   | `10m`, `65536`             | rangelet mode: handle table bounds                                                         |
| `--max-watchers`                          | `RANGER_ADAPTER_MAX_WATCHERS`                  | `64`                       | most open streams of each kind                                                             |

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
itself: hash, find the range, then rendezvous over its replicas (or, for a
range the balancer replicated because it was hot, the `hot_picker`: below). The rule is
specified in [design/adapter.md](design/adapter.md#decision-5--the-routing-rule-spec)
and a conformance test holds both sides to it, so `LocalRouter` and `Route`
agree for every key. Use `LocalRouter` when you route on a hot path or route
many keys per request. Use `RouterClient` when one local call per request is
cheap next to the request itself (see [Performance](#performance)).

> **Note: `--hot-picker` and key affinity.** When the job's `max_replicas` is
> above its `min_replicas`, Ranger replicates hot ranges, and `--hot-picker
random` (the default) then spreads those ranges' requests per request, so a
> key on such a range no longer keeps to one replica. Jobs where affinity
> matters more than spreading (an LLM's per-session KV cache) should run with
> `--hot-picker rendezvous` or keep `max_replicas = 1`. The adapter logs its
> effective `picker` and `hot_picker` once at startup.
>
> **Upgrading:** a job already running with `max_replicas > 1` before this
> release has replicas the old balancer added. They count as load-replicated, so
> their requests are spread until the new balancer's cooling step removes them,
> which takes a few rebalances (bounded by `move_churn` per round). Run with
> `--hot-picker rendezvous` when you upgrade to avoid the transient.

**Hot ranges.** A range is _load-replicated_ when the table's `min_replicas`
is positive and the range lists more replicas than that: the extras exist
because the range was hot. `Route` picks among a load-replicated range's
replicas with `--hot-picker` (`random` by default, so even one hot key's
requests spread over all of them) and among every other range's with
`--picker`. `GetStatus` reports both. `min_replicas` 0 on the wire (an older
control plane) means unknown: no range is load-replicated. Affinity-sensitive
jobs (an LLM's KV cache) run with `--hot-picker rendezvous`, or keep
`max_replicas` at 1. A `LocalRouter` must be given the adapter's
`--hot-picker` too (`hot_picker=`), exactly as for `--picker`.

**A route says where to send a key, not what a task may serve.** In a LEASED
job, a range that is being handed off routes to its incoming `PENDING`
replica, which does not own the key yet. Between generations, any route can
also be stale. A server must never decide what it serves from `Route`,
`LocalRouter` or the routing table: only `Owns` or a handle answer that.

## Owning keys (Python)

```python
from ranger_adapter import RangeletClient

rl = RangeletClient("unix:///run/ranger/adapter.sock")
rl.on_change(lambda acquired, released, initial: drop_cache(released))  # cache upkeep only
start_http_server()          # bind first, then register:
rl.start()
rl.wait_ready(timeout=30)

def handle(key):
    with rl.handle(key) as h:                       # one RPC: AcquireHandle
        if not h.owned:
            # Not ours: tell the client where to go. A route is a redirect
            # hint, never proof of ownership.
            return redirect_to(rl.router.route(key).address)   # 421 + owner
        value = compute(key)
        if not h.continuous(release=True):          # one RPC: CheckHandle + release
            return retry()                          # the key moved away (and maybe back)
    rl.record_load(key)                             # buffered; sent in batches
    return value

# On SIGTERM: drain while still serving, then exit.
rl.drain(wait=True)
```

Taking the handle answers "do I own this key?" and starts the continuity
check at once, so a request costs two local calls. A separate `owns()` first
would add a third and decide nothing more.

`rl.wait_ready()` waits for the task's assignment, not the router's. The
adapter follows each on its own stream, so just after a job's first assignment
`rl.router.route()` can still raise `AdapterUnavailableError` ("no assignment
yet"). Call `rl.router.wait_ready()` as well before relying on it; `/readyz`
already checks both.

**Every ownership answer can be stale by the time you act on it.** `Owns`,
`AcquireHandle` and `CheckHandle` describe the moment the adapter answered.
The key can move away after that, and in a LEASED job the lease can lapse in
the gap if the process pauses, the adapter dies or a renewal is lost. Checking
`continuous()` just before you externalize a result narrows that window but
cannot close it. Only a write fenced with the handle's token closes it, with
the token checked by the storage that receives the write
([fencing tokens](#leased-jobs)).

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
  are combined into one net difference. Use `on_change` to keep caches
  clean, never to decide what you serve: a callback always arrives after the
  fact. If the stream drops (the adapter died or restarted), the Python client
  at once reports everything it owned as released, and reports acquisitions
  again once the stream is back.
- **Adapter restarts.** After `start()`, the Python client polls the
  adapter's status about once a second. When the adapter restarts (it has a
  new incarnation, or it reports not started), the client calls `Start`
  again, unless it has drained. A restarted adapter has forgotten every
  handle, so those handles are never continuous.
- **Load:** `RecordLoad` takes batches of up to 10,000 samples. A cost of 0
  counts as one request. The Python client flushes every 50 ms or 512
  samples.
- **Drain:** `Drain(wait=true)` returns once the ranges have moved away and
  the linger has passed. A SIGTERM to the adapter starts the same drain and
  then deregisters, and the API keeps answering until then. Draining is
  final: the adapter refuses `Start` afterwards, and the Python client
  refuses `start()` and does not re-register after an adapter restart.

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

Routes in a LEASED job name the incoming `PENDING` replica during a handoff.
That is where requests should go, because the new owner can wait out the
handoff with `handle(key, wait=True)`. A route still does not mean that
replica may serve the key yet; see [Routing](#routing-python).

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
the socket on a shared `emptyDir`. A complete manifest is
[examples/kubernetes/python-adapter.yaml](../examples/kubernetes/python-adapter.yaml). Do not make it a native sidecar: a native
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
      # An emptyDir is world-writable but mounted only by this pod's containers.
      args:
        [
          "adapter",
          "--mode",
          "rangelet",
          "--app-port",
          "8000",
          "--allow-shared-socket-dir",
        ]
      envFrom:
        - secretRef: { name: cart-py-ranger-dataplane } # RANGER_URL, RANGER_JOB, RANGER_API_KEY (a RangerJob credential)
      env:
        - {
            name: POD_NAME,
            valueFrom: { fieldRef: { fieldPath: metadata.name } },
          }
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
job. A [`RangerJob`](../examples/kubernetes/python-adapter.yaml) mints the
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
  NetworkPolicy in front of it). On loopback TCP the adapter also refuses any
  `Host` that is not a loopback name or address, so a web page cannot reach
  it through DNS rebinding.
- **The socket's directory.** The adapter creates the socket in a private
  directory, sets its mode, and only then moves it into place, so it is never
  reachable with wider permissions. It refuses a parent directory that others
  can write to without the sticky bit, because anyone there could replace the
  socket. A Kubernetes `emptyDir` is world-writable but mounted only by the
  pod, so pass `--allow-shared-socket-dir` for it.
- **Adapter → Ranger:** a job-scoped key held only by the adapter: a
  `dataplane` key for rangelet mode, `routing` for router mode, and `proxy`
  when it reports load. The application never sees it.

See [SECURITY.md](../SECURITY.md).

## Performance

The adapter's work for one `Route` is a binary search, well under a
microsecond. The cost is the local RPC around it. These numbers are from a
shared 48-core machine at a load average of about 70, with 3 cores for the
benchmark. Tails on a quiet host are lower.

| Call (unix socket)                            | p50     | p99                      |
| --------------------------------------------- | ------- | ------------------------ |
| `Route`, Go gRPC client, one at a time        | 193 µs  | 0.66 ms                  |
| `Route`, 8 concurrent callers, one connection | 573 µs  | 2.2 ms (≈ 11.9k calls/s) |
| `RouteBatch` of 100 keys                      | 0.79 ms | 4.9 ms                   |
| `Route`, Connect protocol + JSON (curl-style) | 264 µs  | 1.3 ms                   |

From Python (grpcio), measured under the same load: `RouterClient.route` has
a p50 of 426 µs and a p99 of 1.8 ms. `LocalRouter.route` makes no RPC and
takes 8 µs at p50 (with the `xxhash` extra installed) and 15 µs at p99. Full
tables are in [design/adapter.md](design/adapter.md#python-client).

## gzip and grpcio

The adapter never compresses its responses. Over a local socket compression
only costs CPU. grpcio, which accepts gzip by default, also occasionally
hands a compressed message to the application without decompressing it
(about 1 call in 10^5 with grpcio 1.86), even though the frame and the
stream headers on the wire are correct ([grpc/grpc#44267](https://github.com/grpc/grpc/issues/44267)). The Python client asks for no
compression as well.

The same grpcio bug can reach clients of Ranger's own API: the control plane
gzips assignment responses of 1 KiB or more. If you call Ranger's API
directly from grpcio, turn compression off on the channel:

```python
grpc.insecure_channel(target, options=[("grpc.compression_enabled_algorithms_bitset", 1)])
```

## Observability

Metrics on `--admin-addr` `/metrics`: `ranger_adapter_requests` (by method and
code), `ranger_adapter_handles`, `ranger_adapter_handle_evictions` (a steady
rate means the app leaks handles), `ranger_adapter_watchers` and
`ranger_adapter_hot_routes` (keys `Route` and `RouteBatch` sent to a replica
the `--hot-picker` chose), plus the SDK
logs. `GetStatus` gives the application's view: ready, generation, owned
fraction, lease expiry, misrouted requests and draining.
