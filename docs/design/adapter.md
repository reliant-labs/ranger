# The language-neutral adapter (`ranger adapter`)

Status: v0.6 (this change). User guide: [docs/adapter.md](../adapter.md).

## Goal

Ranger's client libraries — the Router (`pkg/routing`, the Slicer paper's
Clerk) and the Rangelet (`pkg/rangelet`, the Slicelet) — are Go. They are not
thin: the Router follows a long-lived watch stream, fails static, builds an
allocation-free range table and reports load per range; the Rangelet
heartbeats, tracks incarnations, computes ownership deltas, holds LEASED
leases with fencing, and aggregates load into windows the balancer can
compare. Reimplementing that per language is a maintenance multiplier and a
correctness risk (every SDK must agree with the control plane bit for bit).

Envoy integration (`ranger extproc`, [envoy.md](envoy.md)) covers
applications that route through a proxy and never check ownership. This
design covers the rest: an application in any language that wants to **route
keys itself** or **own keys itself** (Owns, handles, ownership changes, load).

`ranger adapter` is a local process beside the application — a sidecar
container in the same pod, or a daemon on the same host — that runs the Go
Router and/or Rangelet on the application's behalf and exposes them over a
local gRPC API, `ranger.adapter.v1`. Any language with a gRPC (or plain HTTP)
client uses stubs generated from a proto Ranger publishes. A thin Python
client, `clients/python/ranger_adapter`, is the proof.

Non-goals: proxying the application's traffic (that is Envoy's job), and
replacing the Go SDK for Go applications (it stays the fastest path).

## Decision 1 — the mechanism: the Go SDK behind a local RPC API

Alternatives, and why not:

- **A native SDK per language.** The best per-request latency, but each one
  re-derives watch/backoff/fail-static, the lease state machine and the load
  window algorithm, and must be kept in lockstep with the Go SDK's semantics
  forever. Rejected as the first step; the hash and routing rule are spec'd
  (below, and [concepts.md](../concepts.md)) so a native _router_ remains
  possible, and the adapter's routing-table stream already makes one a ~100
  line client (Decision 6).
- **A C shared library (cgo `c-shared`) with per-language FFI bindings.** One
  implementation, no hop, but a Go runtime inside every host process (signal
  handling, thread and memory accounting fights with the host runtime:
  CPython's GIL and fork, the JVM), a C ABI to version, and per-platform
  binaries to ship. Rejected.
- **REST/JSON only.** Universally callable, but no streaming for ownership
  changes beyond SSE, and every client hand-writes types. Not needed as a
  separate surface: the server below also speaks the Connect protocol, so
  `curl` with JSON works against the same API (Decision 3).
- **A data-plane proxy** (the adapter forwards the app's requests to owners).
  That is a service mesh; Envoy already does it with `ranger extproc`, and it
  cannot give an owning application Owns/handles/leases.

The cost of the adapter is one local RPC per call that is not answered in the
client (measured in Decision 6), and one more process per pod.

## Decision 2 — the API surface

Package `ranger.adapter.v1`, under `proto/ranger/adapter/v1/`, one service
per file (`router.proto`, `rangelet.proto`) and shared messages in
`types.proto`. The files import only well-known types — no forge or
protovalidate options — so a user can copy them into any repository and
compile them with any protoc toolchain. Generated Go lands in
`gen/ranger/adapter/v1` (published with the `gen` module); Python stubs ship
inside the Python package.

**Two services, by role.** `RouterService` (every adapter) routes;
`RangeletService` (`--mode rangelet`) owns. A routing-only client never sees
ownership calls it cannot use. Rejected: one service with every method
(half of it UNIMPLEMENTED in router mode) and a separate status/health
service (each service's `GetStatus` answers for its own role).

`RouterService`:

| RPC               | What                                                                                                                                           |
| ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| `Route`           | key → chosen replica (task id, address), every routable replica, generation, slice key. UNAVAILABLE before the first assignment.               |
| `RouteBatch`      | ≤ 10,000 keys per call, answered in order.                                                                                                     |
| `WatchAssignment` | server stream of the routing table (or generation-only summaries): the current one at once, then the newest after every change.                |
| `RecordLoad`      | batched load samples for the `router` load source (needs `--report-load` and a `proxy` key).                                                   |
| `GetStatus`       | ready, job, job id, generation, leased, prehashed, picker, hot picker; `wait_ready` blocks (bounded by the deadline) for the first assignment. |

`RangeletService`:

| RPC              | What                                                                                                                                |
| ---------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `Start`          | register and begin heartbeating; idempotent.                                                                                        |
| `GetStatus`      | started, registered, ready, draining, superseded, generation, leased, lease expiry, owned fraction, misrouted, adapter incarnation. |
| `Owns`           | ≤ 10,000 keys → owned flags, one generation.                                                                                        |
| `AcquireHandle`  | proof of ownership (handle id, generation, fencing token); `wait` = `WaitOwns`.                                                     |
| `CheckHandle`    | `Continuous()`; `release` forgets it in the same call.                                                                              |
| `ReleaseHandles` | forget handles.                                                                                                                     |
| `OwnedRanges`    | the ranges served now, merged.                                                                                                      |
| `WatchOwnership` | server stream of acquired/released ranges (`OnChange`), the first message being everything owned.                                   |
| `RecordLoad`     | batched load samples, reported with the heartbeats.                                                                                 |
| `Drain`          | `Drain`, optionally waiting until nothing is owned; shared with the adapter's own SIGTERM drain.                                    |

**Keys: raw, text or pre-hashed — the client chooses.** `Key` is a oneof of
`raw` (bytes), `text` (a string, hashed as its UTF-8 bytes) and `slice_key`
(a position in `[0, 2^63)`). The adapter hashes `raw` and `text` with the
job's hash, so a client needs no hash implementation at all; a client that
hashes for itself (or a PREHASHED job's client) sends `slice_key`. A
`slice_key` at or above 2^63 is refused rather than masked (masking would
hide a client's hashing bug), and a PREHASHED job refuses `raw`/`text`
(INVALID_ARGUMENT) where the Go SDK would panic. `text` exists because bytes
are base64 in JSON and awkward in some languages; it costs one oneof arm.

**Batches, not per-key calls, for anything high-volume.** `RouteBatch`,
`Owns` and both `RecordLoad`s take up to 10,000 entries (bounded so one call
cannot pin unbounded memory; the adapter's read limit is 4 MiB). `RecordLoad`
is a batched _unary_ call: the Python client buffers samples and flushes every
50 ms or 512 samples, so a server doing 10k req/s makes ~20 calls/s. Rejected:
a client-streaming `StreamLoad` — the batching already amortizes the call,
and a long-lived client stream drags threading and reconnect logic into every
client for no measurable gain. A sample's `cost` of 0 counts as 1 (a request),
so the common case sends no cost at all.

**Handles are held in the adapter, bounded.** A Go `rangelet.Handle` captures
the generation, the replica's `Since`, the lease epoch and the job id, and
`Continuous` compares them with the newest view — state that lives only in
the adapter. `AcquireHandle` stores the Handle under a random 64-bit id and
returns the id (plus generation and fencing token); `CheckHandle` answers
`Continuous` (`release: true` folds in the release, so a request costs two
calls: acquire at the start, check-and-release before externalizing).
Bounded: at most `--max-handles` (default 65,536) live handles, each
forgotten after `--handle-ttl` (default 10m) unless released; when full, the
oldest is evicted. A forgotten handle answers `continuous: false, known:
false` — the safe direction: an application never externalizes on a handle
the adapter cannot vouch for. Ids are random, never sequential, so a handle
id held across an adapter restart cannot alias a new handle (the restarted
adapter forgets everything, and `adapter_incarnation` changes).

Rejected: **stateless handles** — returning the Handle's fields to the client
as an opaque token and rebuilding the Handle from it. No table, no bounds,
no eviction, but it needs a stable public encoding of the Rangelet's private
state (the lease epoch is a process-local counter), and after an adapter
restart a forged-by-accident or stale token would be judged against a new
Rangelet whose epoch counter restarted — continuity across processes is
exactly what must never be claimed. Held handles fail safe by construction.

**LEASED is supported, not deferred.** The Rangelet does the work; the
adapter only exposes it: `Owns` and `Continuous` honour the lease,
`AcquireHandle{wait: true}` is `WaitOwns` (the incoming owner waits out a
handoff, bounded by the call deadline), and the handle carries the fencing
`Token`. `ranger sidecar` refuses LEASED jobs because its app cannot check
ownership; an adapter's app can. What the process boundary adds, stated in
the user guide and the proto: (1) the adapter's lease is the application's,
so an application that cannot reach its adapter must treat itself as owning
nothing (the Python client's ownership calls raise; they never default to
true); (2) the window between the adapter answering and the application
acting is a few hundred microseconds longer than in process — which is what
the fencing token is for, in process too.

**Ownership changes are a stream.** `WatchOwnership` subscribes the stream to
`Rangelet.OnChange`: the first message is everything owned (`initial: true`),
then net changes. A slow reader gets changes combined by the Rangelet (it
calls a subscriber with the net difference since its previous call), so a
stalled client costs one blocked goroutine, never a queue. A redialing client
gets a fresh first message, which is the right resynchronization. At most
`--max-watchers` (default 64) streams of each kind.

**Status, not grpc.health.** Each service's `GetStatus` answers for its role
and can block for readiness (`wait_ready`, bounded by the deadline), which is
what an application needs at startup. Kubernetes probes use the admin HTTP
listener (`/healthz`, `/readyz`), because kubelet gRPC probes need a TCP port
and the API lives on a unix socket. Rejected: `grpc.health.v1` on the socket
— a second schema to say less, and an extra dependency for Connect v2.

## Decision 3 — protocol, library and where the proto lives

**Connect-go v2 over HTTP/2 cleartext (h2c) on a unix socket.** The adapter
mounts the generated `adapterv1connect` handlers on a `connect.Server` and
serves them with `net/http` (HTTP/1.1 and unencrypted HTTP/2). Connect-go
serves the gRPC, gRPC-Web and Connect protocols from one handler, so:

- gRPC clients (Python `grpcio`, Java, C#, Rust `tonic`, Node `@grpc/grpc-js`)
  call it with stubs generated from the proto (`unix:///run/ranger/adapter.sock`);
- anything with an HTTP client calls it with JSON, e.g.
  `curl --unix-socket /run/ranger/adapter.sock -H 'Content-Type: application/json' -d '{"key":{"text":"user:42"}}' http://adapter/ranger.adapter.v1.RouterService/Route`.

Rejected: **grpc-go**, the `ranger extproc` precedent. extproc uses it because
Envoy's ext_proc client is exercised against grpc-go and go-control-plane
ships grpc-go stubs; neither applies here. grpc-go would need a second Go
codegen plugin (`protoc-gen-go-grpc`) for one package, and would serve only
the gRPC protocol. Connect is Ranger's own API protocol, so the adapter's
handlers, errors and interceptors look like the server's.

**Proto location: `proto/ranger/adapter/v1`, marked `// forge:unmanaged`.**
It is not an API of `ranger server`, so it does not belong under
`proto/services/` (which forge scaffolds handlers for and mounts in the
server). forge's `// forge:unmanaged` marker on each service keeps buf's
codegen (`gen/ranger/adapter/v1/...`, connect stubs included) and turns off
everything service-scoped forge would generate (handler stubs, mocks,
compose wiring, frontend hooks), which is exactly a service served by a
different process. It sits beside `ranger.config.v1`, the other proto that is
not a server API.

## Decision 4 — process model

**One adapter per pod (or per host process), serving one job.** It is a
subcommand of the one binary, `ranger adapter`, like `extproc` and `sidecar`.
Rejected: one adapter serving many jobs (a multi-tenant local daemon) — the
Rangelet is one task of one job by construction, the credentials are
job-scoped, and a pod rarely talks to more than one job. An application
that routes to several jobs runs several adapters (cheap: ~15 MB RSS each).

**Modes.** `--mode router` runs a `routing.Router` and serves `RouterService`.
`--mode rangelet` runs a `rangelet.Rangelet` and serves `RangeletService`,
and also a Router and `RouterService`, so a server can forward a misrouted
request to the owner without a second adapter. That Router follows its own
watch stream with the same key (a `dataplane` key may read assignments):
one more stream per pod, accepted. Rejected: deriving routes from the
Rangelet's assignment inside the adapter, which would fork the Router's
routing rule; and a public SDK constructor for a Router over a Rangelet's
watcher, a new SDK surface for one internal consumer.

**Configuration** is a command-scoped typed config, `AdapterConfig` in
`proto/ranger/config/v1/config.proto`, like `SidecarConfig` and
`ExtprocConfig`: flags with environment defaults, the API key from
`RANGER_API_KEY` only (no flag, so it never shows in a process listing), and
the sidecar's task-identity fallbacks (task id → `TASK_ID`, `POD_NAME`, the
hostname; address → `ADVERTISE_ADDR`, else `POD_IP:--app-port`) shared with
`ranger sidecar` rather than copied.

**Credentials to Ranger, by mode:** `rangelet` needs a `dataplane` key scoped
to the job (heartbeat, deregister, reads); `router` needs a `routing` key, or
a `proxy` key with `--report-load`. The keys are the existing roles; the
adapter adds none.

**The job is read once at startup** (`JobsService.GetJobStatus`) to learn its
hash function (PREHASHED or XXH64), so the adapter can refuse raw keys for a
PREHASHED job instead of routing them wrongly. Until that read succeeds the
socket answers UNAVAILABLE ("adapter starting"); a key the server refuses
(unauthenticated, permission denied) exits the process, since no retry fixes
it; anything else (the control plane unreachable, the job not created yet)
is retried with backoff, as `ranger sidecar` does.

**Application → adapter authentication is the socket's file permissions.**
The default listener is a unix socket, `--socket /run/ranger/adapter.sock`,
created with mode `0660` (`--socket-mode`) in a directory the pod shares
between the two containers (an `emptyDir`). Whoever can open the socket can
use the adapter — the same trust boundary as a library linked into the app.
Both containers run as the same UID, or share a group through `fsGroup`. A
stale socket file from a crashed adapter is removed at startup only if
nothing answers on it. Socket paths are limited to 107 bytes by the kernel;
the adapter refuses longer ones with that explanation.

**TCP is an explicit opt-in, loopback only by default.** `--listen-tcp
127.0.0.1:9006` adds a TCP listener for runtimes without unix-socket support
(and for Windows hosts). A non-loopback address is refused unless
`--listen-tcp-allow-remote` is also set, because the API has no
authentication of its own: anyone who can reach it can drain the task. The
check is on the address actually bound (`l.Addr()`), not on the name
configured, and a loopback TCP listener also refuses requests whose `Host`
(`:authority`) is not a loopback name or address. Without that, a web page
could reach the adapter through DNS rebinding: a browser lets a page on
`evil.example` talk to `127.0.0.1` once the name re-resolves there, but it
still sends `Host: evil.example`.

**The socket is never exposed with wider permissions than asked.** Listening
creates the socket file with the process umask, and a `chmod` afterwards
leaves a window in which a permissive umask exposes it. So the adapter binds
inside a fresh `0700` directory next to the target, sets the socket's mode
there, and renames it into place; closing removes the final path, and only
if it is still this adapter's socket (same inode). It also refuses a parent
directory that group or others may write to without the sticky bit: anyone
who can write there could replace the socket with their own and receive the
application's calls. A Kubernetes `emptyDir` is such a directory, but only
the pod's containers mount it, so `--allow-shared-socket-dir` accepts it.
Rejected: setting the umask around `Listen`, which is process-wide and races
every other goroutine that creates files.

**Fail static, like the SDKs.** Routing and ownership answers come from the
last assignment received for as long as the process lives (LEASED ownership
excepted: leases lapse). The adapter adds no new failure mode beyond its own
death, which a supervisor restarts.

**Lifecycle (rangelet mode).** The application calls `Start` once it can
serve (or the adapter starts at boot with `--auto-start`, for applications
that want no lifecycle code). On SIGTERM the adapter runs the sidecar's
shutdown sequence — readiness fails, `Drain`, wait until nothing is owned
(`--drain-timeout`), linger (`--linger`, so routers still on the old
generation finish), deregister — while it keeps answering on the socket, so
the application can keep serving and checking ownership during the handoff.
`Drain` over the API joins the same drain, so an application that handles
SIGTERM itself calls `Drain(wait=true)` and shuts down after it returns; the
adapter's own SIGTERM then only deregisters. If Ranger reports that a newer
process registered under the task id, the task owns nothing, `GetStatus`
reports `superseded`, and the adapter exits non-zero (no drain, no
deregistration), like the SDK and the sidecar.

The Kubernetes shape: the adapter as a regular container (not a native
sidecar, which is SIGTERMed only after the app exits and so cannot drain
first), `terminationGracePeriodSeconds` above drain timeout + linger + the
app's shutdown, the socket on a shared `emptyDir`, probes on the admin
listener. The user guide has the pod spec, and
`examples/kubernetes/python-adapter.yaml` a complete manifest. The Helm
chart deploys Ranger, not applications, so it has no adapter values: the
adapter belongs in the application's own chart.

**Readiness passthrough.** The admin listener's `/readyz` is 200 when the
adapter can serve its role: router mode, an assignment is held; rangelet mode,
the task is started, registered and has an assignment, and is not draining.
The application reads the same facts from `GetStatus`, and a pod can gate on
the adapter's `/readyz` to keep traffic away until the task is a member.

## Decision 5 — the routing rule (spec)

For a client that routes from the `WatchAssignment` table, and for the
conformance tests that hold the adapter to the Go Router:

1. **Hash.** `slice_key = XXH64(key bytes, seed 0) & (2^63 − 1)`
   ([concepts.md](../concepts.md#how-keys-become-positions) has the vectors).
2. **Find.** The range is the last `i` with `starts[i] <= slice_key`.
3. **Replicas.** `replica_tasks[replica_offsets[i] : replica_offsets[i+1]]`
   (with each replica's `Since` in the parallel `replica_since`),
   already filtered by the Router's rule (`routing.RoutableReplicas`: every
   replica outside LEASED; in LEASED the ACTIVE ones, or the PENDING ones when
   none is ACTIVE; never REVOKING). All replicas of a range are therefore in
   one state, `range_states[i]`.
4. **Pick** (`--picker rendezvous`, the default): the replica with the highest
   `score(slice_key, task_id) = mix64(XXH64(task_id UTF-8, seed 0) XOR
slice_key)` as an unsigned 64-bit integer, the earliest on a tie, where
   `mix64` is splitmix64's finalizer:

   ```
   x ^= x >> 30; x *= 0xbf58476d1ce4e5b9
   x ^= x >> 27; x *= 0x94d049bb133111eb
   x ^= x >> 31      (all arithmetic mod 2^64)
   ```

   Vectors (`pkg/routing/picker_test.go`, `TestRendezvousScoreGolden`):

   | key (hashed with XXH64_63) | task id     | score                |
   | -------------------------- | ----------- | -------------------- |
   | `""`                       | `a`         | `0xf6541d4d6d1f5bc2` |
   | `user:42`                  | `a`         | `0xa2c2211cda2564f5` |
   | `user:42`                  | `b`         | `0x347bbf73f9c35872` |
   | `user:42`                  | `c`         | `0x5d472a26f839d7bf` |
   | `hello`                    | `backend-0` | `0xae33b8646eacbed9` |

   With `--picker random` any replica will do (uniformly at random is the
   Go SDK's default).

5. **Hot ranges.** Before step 4, the range is _load-replicated_ when
   `RoutingTable.min_replicas > 0` and the range lists more than
   `min_replicas` replicas (`routing.LoadReplicated`; `min_replicas` 0 is
   "unknown", so never). Such a range is picked with `--hot-picker`
   (`random`, the default, or `rendezvous`, scored exactly as above) instead
   of `--picker`. The reasoning is
   [hot-range-replication.md, Decision 6](hot-range-replication.md#decision-6-routers-spread-load-replicated-ranges-uniformly);
   `GetStatus` reports `hot_picker`, and the conformance vectors mark each
   case's `load_replicated`.

**Why rendezvous is the adapter's default** although the Go Router's default
is uniformly random: it is deterministic, so a client routing locally from
the table picks exactly the replica the adapter would (`Route` and the local
router agree for every key, multi-replica ranges included); it gives a key
replica affinity, which is what caches want (and what `ranger extproc`
chose); and losing a replica moves only the keys it won. Applications that
replicate a hot range for throughput pass `--picker random`. The
implementation moved from `internal/extproc` to `pkg/routing.Rendezvous`
(with `RendezvousScore`) so the extproc, the adapter and Go applications
share one specified function.

## Decision 6 — performance, and routing in the client

A `Route` through the adapter is one local RPC: the client's
serialization and HTTP/2 framing, a unix-socket round trip, and the adapter's
lookup (well under a microsecond, `pkg/routing`'s binary search). The RPC
dominates; see "Measured" for the numbers.

That is fine for an application that makes a network call per routed request
anyway (it adds a fraction of a cross-host round trip), and too much for one
that routes many keys per request or routes in a tight loop. So **v1 includes
client-side routing**: `WatchAssignment` streams the table (column-wise,
filtered by the routing rule), and the Python client's `LocalRouter` routes
in-process — hash, binary search, rendezvous — with no RPC per key; the
adapter is then only a distributor that holds the credentials and the watch
connection. It costs the client a copy of the table (≈ 20 bytes per range
plus the task table: 2 MB for 100k ranges) and a hash implementation (the
Python client carries a pure-Python XXH64 and uses the `xxhash` package when
installed). Because the rule is specified and deterministic, the local router
and `Route` agree exactly; a conformance test holds them to it.

Rejected for v1: deltas on the table stream (full tables, coalesced to the
newest, are what the control plane's own watch sends too; deltas are on the
architecture roadmap for both) and client-side ownership (LEASED ownership
cannot be decided without the lease, which only the adapter holds; EVENTUAL
`Owns` could be, but handles could not, and one ownership path is simpler).

## Decision 6b — what clients may and may not infer

The adapter answers, and clients act later. A thin client must not invent
guarantees the adapter does not give. These rules bind every client, and the
Python client implements them:

- **Routes are for sending, never for serving.** A route, the streamed
  table and `LocalRouter` say where to send a key. In a LEASED job a range
  mid-handoff routes to its PENDING replica, which does not own the key yet.
  Only `Owns` or a handle decide what a task serves. The routing-table proto,
  the client docstrings and the user guide say so.
- **Ownership callbacks are for cache upkeep, never for gating.** A
  callback arrives after the fact. A request is gated by a handle taken at
  its start and checked (`CheckHandle`) before its result leaves. If the
  ownership stream drops, the client reports everything it owned as released
  at once, before the stream is redialled, and reports acquisitions again from
  the new stream's first message. A dropped stream on a local socket means
  the adapter died or restarted. After a death, a LEASED lease lapses within
  its duration, and an EVENTUAL task is dropped after its TTL. After a
  restart, the adapter runs a new rangelet incarnation that owns nothing
  until it registers again. In every case the application's view of what
  it owns must be empty, and that is the safe direction. This is uniform
  across consistency modes. Rejected: releasing only for LEASED jobs. An
  EVENTUAL cache would then keep entries for ranges that may have moved
  while the adapter was gone, and a fresh initial message is cheap.
- **Every answer can be stale by the time it is used.** `Owns`,
  `AcquireHandle` and `CheckHandle` describe the moment the adapter answered.
  The canonical request makes two calls: `AcquireHandle` (which answers
  owned or not) at the start, and `CheckHandle{release}` before
  externalizing. Only token-fenced writes close the remaining window
  (process pauses, a lapsed lease).
- **Registration follows the adapter, not the stream.** After `Start`, the
  client polls `GetStatus` about once a second. When it sees a new
  `adapter_incarnation`, or `started: false`, it sends `Start` again, whether
  or not it watches ownership. A drained client never re-registers, and
  `start()` after `drain()` fails in the client.
- **`Owns` answers come from one generation.** The adapter re-reads a batch
  that straddled an assignment change (`ABORTED` if the assignment keeps
  changing), so `OwnsResponse.generation` describes every answer.
  `WatchOwnership` reports the generation each change was computed
  against (`rangelet.OnChangeAt`), not whatever is newest when the message
  is sent.

## Decision 7 — relationship to `ranger sidecar` and `ranger extproc`

Share code; never fork logic.

- `ranger sidecar` is a Rangelet for an application that never asks anything
  (membership only, no LEASED). `ranger adapter --mode rangelet` is a
  Rangelet for an application that does ask. They share the shutdown
  sequence (drain → wait released → linger → deregister) through
  `internal/drain`, the job read through `internal/jobinfo`, and the
  task-identity resolution in `cmd/ranger/cmd`. The sidecar is not folded
  into the adapter: its HTTP `/drain` contract and app-ready probing are a
  different product for unmodified apps, and an adapter with no app talking
  to it would be a sidecar with an unused socket.
- `ranger extproc` is a Router for Envoy. It and the adapter share
  `routing.Rendezvous` and `routing.RoutableReplicas`.

## Security

- The socket is the boundary: mode `0660` by default, in a directory only
  the pod's containers mount. Anyone with access can route, read ownership,
  record load and drain the task; nothing else (no key, job or assignment
  writes) is reachable through the adapter.
- The adapter holds the job-scoped API key; the application never sees it.
  `rangelet` mode needs `dataplane`, `router` mode `routing` (or `proxy` to
  report load). See [SECURITY.md](../../SECURITY.md).
- TCP is opt-in and loopback-only unless `--listen-tcp-allow-remote`.
- Every request is bounded: 4 MiB read limit, 10,000 keys or samples per
  batch, `--max-handles`, `--max-watchers`.
- The admin listener serves `/healthz`, `/readyz` and `/metrics` only;
  draining is not reachable over it (unlike `ranger sidecar`'s `/drain`,
  the application drains through the socket).

## Observability

Metrics (`internal/metrics/adapter_metrics.go`), on the admin listener's `/metrics`:
`ranger_adapter_requests` by method and code, `ranger_adapter_handles`
(gauge), `ranger_adapter_handle_evictions`, `ranger_adapter_watchers` by
stream, and the SDKs' own logs. `GetStatus` is the application's view.

## Testing

- **Unit** (`internal/adapter`): every RPC against `rangertest` through
  Connect's in-process transport — keys of each kind and their validation,
  PREHASHED refusal, batches and their bounds, handles (continuity across a
  move away and back, TTL, eviction, release, unknown ids), ownership stream
  (initial message, changes, slow reader), drain (shared with shutdown),
  LEASED (`wait`, tokens), status, socket permissions and stale-socket
  handling, TCP loopback enforcement.
- **Conformance:** the adapter's `Route` and a table-driven local router
  (built from `WatchAssignment` exactly as the spec above) agree with
  `routing.Router` + `routing.Rendezvous` for the hash test vectors and for
  random keys over multi-replica and LEASED assignments; the Python client
  runs the same vectors.
- **Integration** (`internal/app`, real Postgres): the adapter against a real
  control plane — register, route, own, drain.
- **Python** (`clients/python`, pytest, in CI with `setup-python`): hash and
  rendezvous vectors, the table router, the wrappers against an in-process
  fake adapter, and (when a `ranger` binary is available) against the real
  adapter on rangertest.
- **e2e** (`e2e/adapter`, `-tags e2e`): a real server and Postgres, three
  Python backends each behind `ranger adapter --mode rangelet`, a Python
  client routing through a router-mode adapter: keys land on owners,
  ownership changes stream, a drain moves keys, load reports rebalance.

## Settled during implementation

- **Streams send their headers at once.** A connect-go client's server-stream
  call returns only after the response headers arrive, so `WatchAssignment`
  and `WatchOwnership` send them before waiting for the first message
  (grpcio does not wait, which is why only the Go tests noticed).
- **The streamed table carries `prehashed` and per-replica `Since`**
  (`WatchAssignmentResponse.prehashed`, `RoutingTable.replica_since`), so a
  client routing in process needs no `GetStatus` call and its routes equal
  `Route`'s field for field — found writing the Python client.
- **Responses are never compressed.** connect-go gzips every response a
  client accepts gzip for. grpcio does accept it by default, and on a local
  socket compression only costs CPU. While benchmarking, the Python client
  also hit about one response in 10^5 delivered to the application as raw
  gzip bytes. That is a **grpcio bug, not a server one**:

  - A frame-decoding proxy between grpcio 1.86.1 and a standalone connect-go
    v2.0.2 server checked 240,010 responses. Every one had the
    compressed-flag bit set, a gzip payload, and `grpc-encoding: gzip` on its
    stream. Over the same run grpcio still handed 2 of them to the
    application undecompressed. Reported upstream as grpc/grpc#44267.
  - `TestConnectGzipFramingUnderLoad` drives 10^6 calls over raw h2c,
    advertising gzip as grpcio does, and finds the flag consistent with the
    payload on every frame.

  The adapter now mounts its handlers with a compression minimum no message
  reaches, so it still accepts compressed requests but answers uncompressed
  (`TestResponsesAreNeverCompressed`). The Python client asks for identity
  only. The user guide warns grpcio users of Ranger's main API, which gzips
  assignment responses of 1 KiB or more.

- **The job read is a seam** (`Config.JobInfo`): `rangertest` serves no
  `JobsService`, so the unit tests inject the job's facts and the
  integration test (`internal/app`) exercises the real `GetJobStatus`.
- **`Drain` before `Start`** answers released at once and refuses a later
  `Start` (FAILED_PRECONDITION): a task that never registered has nothing to
  hand off, and starting a task that is shutting down would register it for
  nothing.
- **Router-mode `RecordLoad` without `--report-load`** is FAILED_PRECONDITION
  rather than a silent drop, and in rangelet mode it names
  `RangeletService.RecordLoad` (a job uses one load source).

## Measured

Go benchmarks (`go test -run '^$' -bench . -benchtime 20000x
./internal/adapter/`): a router-mode adapter on a unix socket, an assignment
of 100k ranges over 1,000 tasks with 3 replicas each, connect-go speaking
the gRPC protocol (as grpcio does). On a shared 48-core AMD EPYC at a load
average of ~70, the benchmark limited to 3 cores, so tails are pessimistic:

| Benchmark                 | What                                      | p50     | p99     | throughput      |
| ------------------------- | ----------------------------------------- | ------- | ------- | --------------- |
| `RouteUnixSocket`         | one `Route` at a time                     | 193 µs  | 0.66 ms | ≈ 4.5k calls/s  |
| `RouteUnixSocketParallel` | 8 concurrent callers, one connection      | 573 µs  | 2.2 ms  | ≈ 11.9k calls/s |
| `RouteBatch100`           | 100 keys per call                         | 0.79 ms | 4.9 ms  | ≈ 100k keys/s   |
| `RouteConnectJSON`        | Connect protocol + JSON (what curl sends) | 264 µs  | 1.3 ms  | ≈ 3.1k calls/s  |

The lookup itself is the Router's (well under a microsecond, see
`pkg/routing`); the rest is HTTP/2 framing, protobuf and the socket. That
is the cost the design accepts for a per-request `Route`, and the reason
`LocalRouter` exists. Python numbers are in "Python client", below.

### Python client

`clients/python/scripts/bench.py`, grpcio 1.86 in a container against a
router-mode adapter beside a real `ranger server`, over the unix socket,
20,000 calls after a 2,000-call warmup, the same loaded machine (load
average 60–100), so an upper bound:

| Scenario                                | p50     | p99     | p99.9  | Throughput           |
| --------------------------------------- | ------- | ------- | ------ | -------------------- |
| `RouterClient.route`, 1 thread          | 426 µs  | 1.76 ms | 3.7 ms | ≈ 2.1k calls/s       |
| `RouterClient.route`, 8 threads         | 1.94 ms | 5.28 ms | 7.4 ms | ≈ 3.7k calls/s (GIL) |
| `RouterClient.route_batch` (100 keys)   | 1.72 ms | 4.86 ms | 7.0 ms | 17 µs per key at p50 |
| `LocalRouter.route`, `xxhash` installed | 8.0 µs  | 14.9 µs | 30 µs  | no RPC               |
| `LocalRouter.route`, pure-Python XXH64  | 12.1 µs | 22.5 µs | 32 µs  | no RPC               |

Python's own call path (protobuf, grpcio's GIL-bound completion queue)
doubles the Go client's cost, and threads add little. Routing in process
is about 50× cheaper than a `Route` call, which is why `LocalRouter` is
part of v1 rather than a later optimization.

Binary size: `go build -trimpath ./cmd/ranger` grows from 83,903,901 to
84,378,744 bytes (+0.46 MB, +0.6%). No new module: connect-go, protobuf and
xxhash were already in the graph.

## Roadmap

1. Delta-encoded table streams (with the control plane's own deltas).
2. Tie registration to an application session (deregister when the app's
   stream has been gone for a grace period), for daemons that outlive their
   apps.
3. More thin clients (TypeScript, Java) — generated stubs plus the routing
   rule; publish the Python client to PyPI.
