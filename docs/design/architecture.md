# Ranger architecture

Ranger is an open-source auto-sharding service modeled on Google's Slicer
(Adya et al., OSDI 2016). Applications hash their keys into a 64-bit space;
Ranger partitions that space into **ranges**, assigns ranges to the
application's server **tasks**, and keeps the assignment balanced against
measured load while bounding how many keys move (**churn**). Clients route
each key to the task that owns it; servers learn which keys they own.

This document is the durable design. The paper digest it builds on is
[`docs/research/slicer-paper.md`](../research/slicer-paper.md). Decisions
that are hard to reverse carry their rejected alternatives inline.

## Vocabulary

| Term           | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                |
| -------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Job**        | One sharded application (e.g. `kvcache`). Owns a config (`JobSpec`) and an assignment history. Scoped by `namespace` so a hosted, multi-tenant Ranger later is a column, not a migration.                                                                                                                                                                                                                                              |
| **Task**       | One server process of a job, identified by `task_id` (stable, e.g. a pod name) plus an `incarnation` (random per process start, so a restart is distinguishable from a heartbeat). Has an `address` and a relative `capacity`.                                                                                                                                                                                                         |
| **SliceKey**   | A 63-bit value in `[0, 2^63)`, carried as `uint64` — the hash of an application key. Default hash (`XXH64_63`, versioned) is the low 63 bits of XXH64 (seed 0) over the key bytes, specified with test vectors so non-Go SDKs compute identical values. 63 bits (as in Slicer) keeps every key a non-negative int64 for Postgres and lets `2^63` be a representable exclusive end. Apps may supply pre-hashed SliceKeys (`PREHASHED`). |
| **Range**      | A contiguous interval of the key space.                                                                                                                                                                                                                                                                                                                                                                                                |
| **Assignment** | For one job, at one **generation**: a partition of the full key space into ranges, each mapped to one or more task replicas. Generations increase by exactly 1 per published assignment.                                                                                                                                                                                                                                               |
| **Churn**      | Fraction of key space (or of load) whose owner set changed between two consecutive generations.                                                                                                                                                                                                                                                                                                                                        |
| **Imbalance**  | `max(task load / task capacity) / mean(task load / task capacity)` over live tasks.                                                                                                                                                                                                                                                                                                                                                    |

### Wire representation of an assignment

An assignment is a sorted list of range **start** points; range _i_ covers
`[start_i, start_{i+1})` and the last range runs to `2^63` exclusive. The
first start is always 0. Gaps and overlaps are therefore unrepresentable —
an invariant held by construction rather than by validation (starts must be
strictly increasing and below `2^63`; that is the only check). Lookup is a
binary search. Each range carries its replica list as indexes into the
assignment's task table, which keeps the encoding compact (an assignment of
1,000 tasks × ~100 ranges each is ~100k ranges; a few MB uncompressed).

Rejected: `[start, end)` pairs per range (needs a gap/overlap validator);
consistent-hash ring
tokens (cannot express load-driven split/merge).

## Components

```
                 ┌──────────────────────── ranger server (N replicas) ───────────────────────┐
  admin/CLI ───► │ JobsService        (job CRUD: JobSpec)                                     │
                 │ APIKeysService     (mint / list / revoke scoped keys; admin only)          │
                 │ TasksService       (Heartbeat: membership + per-range load reports)        │
  Rangelet ────► │ AssignmentsService (GetAssignment, WatchAssignment server-stream)          │
  Router ───────► │                                                                            │
                 │ Distributor  — every replica: in-memory latest assignment per job,         │
                 │                fed by Postgres LISTEN/NOTIFY + poll; fans out to watchers  │
                 │ Assigner     — per-job leader (Postgres lease w/ fencing epoch): gathers   │
                 │                membership + load, runs the job's Balancer, publishes gen+1 │
                 └───────────────────────────────┬────────────────────────────────────────────┘
                                                 ▼
                                             Postgres
                   jobs · tasks · task_load_reports · router_load_reports · assignments · job_leases · api_keys
```

- **Assigner** (`internal/assigner`). Paper: the Assigner. Every replica runs
  one; per job, a replica that holds the job's lease drives it. Lease =
  row in `job_leases` with `holder`, `epoch`, `expires_at`; acquired/renewed
  with a conditional UPDATE. Writes of a new generation are fenced on the
  epoch (`INSERT … SELECT … WHERE lease.epoch = $mine`) so a deposed leader
  can never publish. Per-job leases, not one global leader, so jobs spread
  across replicas and a hot job cannot starve others.
  The loop per led job: (1) on membership change (a task joins, misses its
  TTL, or drains; for a `kubernetes` job, its Service's endpoints change)
  reassign immediately — only orphaned ranges move;
  (2) every `rebalance_interval`, run the Balancer over current load; publish
  only if the result differs. The lease is renewed on its own goroutine, and
  losing it cancels the job's in-flight step; each step is bounded by the
  lease's remaining time, and a membership-only step waits on the load source
  for at most a short timeout (load is advisory: a slow Prometheus must never
  block failover). A panic in a balancer, its result check or a load source
  is recovered, counted (`ranger_component_panics`) and skips that job's step;
  it never takes the process down.
  Generations strictly increase but may skip ahead: a replica taking a job
  over (or noticing the stored history went backwards under it, e.g. after a
  database restore) publishes above both the latest stored generation and the
  highest generation any task reports having applied, so clients always see
  the number move forward. Generations that only change the task table (an
  address, an incarnation) are rate-limited per job
  (`ranger.min_membership_publish_interval`), and an assignment whose encoding
  exceeds `ranger.max_assignment_bytes` is never published
  (`ranger_assignments_oversize`).
- **Distributor** (`internal/distributor`). Paper: Distributors. Every
  replica serves watches from an in-memory cache of the latest assignment
  per job, refreshed by Postgres `LISTEN ranger_assignments` (payload: job id +
  generation) with a periodic poll as the correctness backstop (NOTIFY is
  lossy across reconnects; the poll is one batched query for every cached
  job). Watchers send the job id and generation they hold; the stream sends
  the full assignment at once when the job id differs (the job was deleted
  and recreated under its name) or the generation is newer, then whenever
  the stored latest changes — including backwards, after a restore. A quiet
  stream carries a `Keepalive` every `ranger.watch_keepalive_interval`
  (default 15s) so clients can detect a dead stream; a watch of a deleted job
  ends with NotFound. Refreshes are serialized per job and run on a bounded
  worker pool with a timeout on every read, so one slow job never stalls the
  others. Unwatched jobs read by `GetAssignment` are cached too (for
  `ranger.distributor_evict_after`). Each credential may hold at most
  `ranger.max_watches_per_principal` streams per replica. Assignments are
  sent gzip-compressed to clients that accept it, under the assignments
  service's own send cap (`ranger.assignments_send_max_bytes`, 64 MiB).
  A watcher that sets `accept_deltas` (every Go SDK watcher, by default) is
  sent the changes since the assignment it holds instead
  ([delta-watch.md](delta-watch.md)): the distributor computes the delta from
  the previous generation once per publish and keeps a short chain of them,
  each identified by a SHA-256 digest of the assignment's content, so a
  delta applies only to the exact assignment it was computed against and the
  client verifies the result against the server's digest. At 1–9% churn of a
  150,000-range job a delta is 0.5–4% of the gzip-compressed full
  assignment. A watcher whose base the chain does not hold, a delta over half
  the full size, every 64th update and `ranger.disable_watch_deltas` fall back
  to the full assignment (`ranger_watch_delta_fallbacks`).
- **Balancer** (`pkg/balancer`). A pure, deterministic function
  `(previous assignment, tasks, load, params) → new assignment + stats`.
  Public so users can plug in their own. Built-ins: `weighted-move` (the
  paper's algorithm, default) and `uniform` (equal key-space split, no load —
  a baseline and the bootstrap for a brand-new job). Selected per job by
  name in `JobSpec.balancer`, with free-form parameters in
  `JobSpec.balancer_params`. Pure functions make every balancer testable in
  a simulator (`ranger sim`, `pkg/balancer/sim`) without a database.
- **Load sources** (`internal/loadsource`). Interface returning per-range
  load for a job. `rangelet` (default): the per-range reports tasks send with
  every heartbeat (table `task_load_reports`, a short history), summed over a
  window — the job's `rebalance_interval`, or `load_source_params.window` —
  with one window anchor common to all tasks (the oldest of their newest
  reports, so no task is compared over a different time span) and one common
  divisor, so keys that moved mid-window add up. Rejected: measuring one
  heartbeat (5s) of load, as v0.1 did — at modest request rates its sampling
  noise exceeds `min_imbalance` and weighted-move chases it forever
  (`docs/simulation.md`); and a rangelet-side sliding window, which every
  client SDK would have to reimplement. `prometheus`: per-task utilization from a
  PromQL query, spread over that task's ranges proportionally to key-space
  width — coarser, cannot find a hot range, useful when apps will not
  report. `none`: every range weighs its key-space width. `router`: the
  per-range reports routers send through `LoadService.ReportLoad` (table
  `router_load_reports`) for jobs whose servers run no Rangelet — an Envoy
  `ranger extproc`, or an SDK client with `routing.Config.ReportLoad`. It runs
  the `rangelet` window algorithm unchanged, with one series per router
  incarnation instead of per task, and sums across routers; an incarnation
  counts while its newest report is younger than `reporter_ttl` (default 15s),
  since a router is not a task and has no membership. A job picks one of the
  two (`docs/design/envoy.md`, Decision 6).
  Rejected as the default: Prometheus — per-key-range load would require a
  label per range, which is unbounded cardinality.
- **Membership sources** (`JobSpec.membership_source`). `heartbeat`
  (default): a task is live while its Rangelet heartbeats within `task_ttl`;
  works anywhere. `kubernetes`: the job's leader watches the EndpointSlices of
  a named Service (one shared informer per Service per replica) and mirrors
  its pods into the job's `tasks` rows in one transaction fenced on the job
  lease (`store.SyncMembers`), on every change and every heartbeat interval;
  the assigner and every other reader of the rows are unchanged. Task id =
  pod name, incarnation = pod UID, address = endpoint `IP:port`; `ready` is
  ACTIVE and `terminating`+`serving` is DRAINING, so a deleted pod's ranges
  move within about a second rather than after `task_ttl`, and an unmodified
  app needs no Rangelet or sidecar. Heartbeats on such a job record only load
  and applied generations. Fail static: no balancing before the first sync,
  the cache kept through watch errors, and a mass departure without draining
  (judged over one `task_ttl`) held for one `task_ttl`. Refused for LEASED jobs. Rejected: Pods
  by label selector (re-derives readiness, needs `pods` RBAC) and a watch on
  every replica. Design: [`kubernetes-membership.md`](kubernetes-membership.md).
- **SDK** (`pkg/routing`, `pkg/rangelet`, `pkg/keyspace`). The router and the
  rangelet (the Slicer paper's Clerk and Slicelet) keep the last good assignment
  and keep serving from it when Ranger is unreachable (**fail static**).
  - `keyspace`: hash function, `Key`, the immutable `Assignment` model
    with O(log n) lookup, diffing and churn computation. No network, no proto
    dependency beyond conversion helpers.
  - `routing`: `Route(key)` gives the chosen task, the generation and the other
    replicas. The router watches the job's assignment and notifies on changes.
  - `rangelet`: registers the task, heartbeats, receives the assignment,
    exposes `Owns(key)`, `OwnedRanges()`, acquire/release callbacks, and
    `RecordLoad(key, cost)` which aggregates load per owned range into the
    next heartbeat's report.
- **Envoy integration** (`internal/extproc`, `internal/sidecar`; v0.2,
  [envoy.md](envoy.md)). `ranger extproc` is an Envoy external processor
  (ext_proc, and the Gateway API Inference Extension endpoint-picker
  protocol): it extracts a key per request, routes it through a
  `pkg/routing.Router` per job with a rendezvous picker (affinity within a
  range's replicas, ACTIVE before PENDING, never REVOKING) and names the
  destination to Envoy's OverrideHost; it can report the load it routes to the
  `router` load source with a `proxy` key. `ranger sidecar` is a heartbeat-only
  Rangelet for an unmodified app: membership, readiness gating and drain. It
  refuses LEASED jobs, because exclusivity needs the app's own `Owns` checks.
  In an Istio mesh the same picker runs inside the clients' sidecars and the
  gateways, wired by chart-rendered `EnvoyFilter`s (or by Gateway API
  `InferencePool` natively), with mesh mTLS and an `AuthorizationPolicy` in
  place of extproc's own TLS ([istio.md](istio.md)).
- **Language-neutral adapter** (`internal/adapter`; [adapter.md](adapter.md)).
  `ranger adapter` runs the Go Router (`--mode router`) and/or Rangelet
  (`--mode rangelet`) beside an application in any language and serves them
  over a local gRPC API, `ranger.adapter.v1` (connect-go: gRPC, gRPC-Web and
  Connect on a unix socket whose file permissions are the access control).
  Keys are hashed in the adapter or pre-hashed by the client; handles are
  held in the adapter, bounded; ownership changes and the routing table are
  streams, and the replica choice (`routing.Rendezvous`) is specified so a
  client can route in process from the table. It shares the drain sequence
  (`internal/drain`) and the job read (`internal/jobinfo`) with `ranger
sidecar`, and supports LEASED jobs, since its application can check
  ownership. Rejected: per-language SDKs, a cgo shared library, grpc-go.
- **Kubernetes operator** (`internal/operator`; [operator.md](operator.md)).
  `ranger operator` reconciles `RangerJob` custom resources
  (`ranger.reliantlabs.io/v1alpha1`) into Ranger jobs, and mints job-scoped
  `dataplane`, `routing` and `proxy` keys into Secrets in the resource's
  namespace. It is a client of the public API with an admin key — never the
  database — so every write goes through the same validation and
  authorization as a human admin's, and the server stays Kubernetes-optional.
  Level-based: the resource is the source of truth, and an out-of-band change
  to the job is reverted at the next resync. Jobs it creates carry
  `ranger.reliantlabs.io/owner-uid` (`Job.labels`); it never touches a job
  another resource owns and adopts an unowned one only when annotated to.
  Deleting the resource deletes the job (`deletionPolicy: Delete`, the
  default) or releases it (`Retain`), and revokes its keys either way. Built
  on client-go's dynamic client, informers and work queue, with its own
  Lease-based leader election; controller-runtime (+19.5 MB) and forge's
  operator scaffold (which joins `ranger server`) were rejected.

## Data model (Postgres)

| Table                 | Purpose                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| --------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `jobs`                | forge entity. `namespace`, `name` (unique together), `spec JSONB` (`JobSpec`), `labels JSONB` (automation metadata, e.g. the operator's owner marker), managed timestamps. Deleting a job deletes it (no soft delete) and cascades to its tasks, load reports, assignments and lease; recreating the name makes a new job id whose generations restart.                                                                                                                                                                                                                                                                                                                                                                     |
| `tasks`               | `(job_id, task_id)` PK, `incarnation`, `started_at` (orders incarnations: an older process heartbeating under a newer one's task id is refused as superseded), `address`, `capacity`, `zone`, `labels JSONB`, `state` (`ACTIVE`/`DRAINING`), `applied_generation`, `registered_at`, `last_heartbeat_at`, and for LEASED jobs `lease_fence` (the `min_generation` the next lease grant carries; only rises), `fence_heartbeat_at` (the heartbeat the last grant that could still cover a pre-fence generation came from) and `predecessor_heartbeat_at` (the previous incarnation's last heartbeat). Liveness = `last_heartbeat_at > now() - task_ttl` (a LEASED job: younger than `min(task_ttl, lease_duration + 500ms)`). |
| `task_load_reports`   | `(job_id, task_id, window_end)` PK — one row per reported window, pruned by the task's next heartbeat after `ranger.load_report_max_age`; a report replaces earlier ones of its task whose window it overlaps, and a task keeps at most its newest `min(ceil(load_report_max_age/1s), 600)` windows. `generation` the report was measured against, `window_start`, `window_end`, `payload BYTEA` (proto `LoadReport`).                                                                                                                                                                                                                                                                                                      |
| `router_load_reports` | `(job_id, reporter_id, incarnation, window_end)` PK, `job_id` cascades — the router twin of `task_load_reports`: one row per reported window, a report replaces its incarnation's overlapping ones, reports older than `ranger.load_report_max_age` are pruned on write (of the whole job, since a crashed router never writes again), and at most `ranger.max_load_reporters` (256) incarnations may hold reports per job. `generation`, `window_start`, `window_end`, `payload BYTEA` (proto `LoadReport`).                                                                                                                                                                                                               |
| `assignments`         | `(job_id, generation)` PK, `payload BYTEA` (proto `Assignment`, ranges encoded column-wise in a `RangeTable`), stats (`imbalance`, `key_churn`, `total_load`, `range_count`, `task_count`, `balancer`, `reason`), `leader`, `epoch`, `created_at`. History is pruned to the last `history_limit` generations.                                                                                                                                                                                                                                                                                                                                                                                                               |
| `job_leases`          | `job_id` PK, `holder`, `epoch BIGINT`, `expires_at`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `api_keys`            | hashed keys with a role and an optional job scope, `last_used_at`, `created_by` (the CLI, or the credential that minted it through `APIKeysService`) (see Security). No foreign key to `jobs`: a scoped key outlives its job and then authorizes nothing.                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |

Assignments are stored as one proto blob per generation because they are
always read whole and their shape will evolve faster than a relational
projection could. Rejected: one row per range (100k-row writes per
generation, no query needs it).

Storage is Postgres behind `internal/store` (a forge contract package). The
interface is the seam for etcd or Kubernetes-object stores later; nothing
outside `internal/store` writes SQL.

## Consistency

- **v0.1 — eventual (paper's default).** A range may briefly be believed
  owned by two tasks (old and new owner) during propagation. Applications
  that need more check `rangelet.Owns(key)` and reject/forward.
- **v0.2 — leased (strong) mode.** `JobSpec.consistency = LEASED` (fixed at
  creation): at most `max_replicas` tasks serve a key at any instant. No lock
  service and no per-key leases: each task holds one **lease**, granted by its
  heartbeats (`lease_duration`, default ⅔ `task_ttl`, measured on the task's
  monotonic clock from when it sent the heartbeat, so clock offsets do not
  matter), and may serve only an `ACTIVE` replica of an assignment at or above
  the lease's fence. Ranges move in **two phases** through the replica states
  already on the wire: generation _G_ makes the old owner `REVOKING` and the
  new one `PENDING`; a later generation drops the old and activates the new,
  once the old owner is released (it acknowledged the revocation, its lease
  expired, or it is dead). One pure function, `keyspace.Reconcile`, computes
  this from the published assignment, the balancer's target and per-task
  facts, so it is unit-, property- and simulation-testable without a database;
  the publish transaction raises the revoked tasks' fences under their row
  locks. A leader that takes a LEASED job waits one lease before promoting or
  dropping anything. Servers are not fail static (a task that cannot renew
  stops serving); routers are. Design, rejected alternatives (Slicer's
  three leases, per-range lease rows) and the safety argument:
  [`leased-consistency.md`](leased-consistency.md). Side effects that must be
  exclusive across a process pause need the fencing token the SDK exposes.
  LEASED needs the server to check `Owns`: routers (the Go Router, `ranger
extproc`) send a range's traffic to its ACTIVE replicas or, mid-handoff, to
  the incoming PENDING one, but only the server's lease check makes ownership
  exclusive. `ranger sidecar`, whose app cannot check, refuses LEASED jobs, so
  Envoy-only deployments get eventual affinity.
- **Server-ignorant mode.** Tasks never talk to Ranger; Ranger derives
  membership from Kubernetes (`membership_source: kubernetes`) and load from
  routers or Prometheus (`router`, `prometheus`), and only routers consume
  assignments. Consistency is then the routers' alone: EVENTUAL.

## Replication

`JobSpec.min_replicas`/`max_replicas` (default 1/1). The wire format is
replica-list-per-range from day one so asymmetric replication of hot ranges
(the paper's design) is a balancer change, not a protocol change — and it
was: weighted-move replicates a range only while it is hotter than any task
can hold, and a cooling step with a hysteresis band removes the replicas when
it cools ([hot-range-replication.md](hot-range-replication.md)). The one wire
addition is `Assignment.min_replicas`, which tells routers which ranges are
**load-replicated** (more replicas than `min_replicas`). Routers pick among a
load-replicated range's replicas per request with a hot picker, uniformly at
random by default, and among other ranges' replicas with their usual picker:
uniform random in the Go Router, rendezvous hashing of the key (affinity) in
`ranger extproc`, `ranger adapter` and the Python `LocalRouter`.

## Configuration (`JobSpec`)

Everything tunable lives in the job's spec, editable through
`JobsService.UpdateJob`; server-wide defaults come from the typed app config.
Notable fields: `balancer`, `balancer_params`, `hash` (`XXH64` | `PREHASHED`),
`min_replicas`, `max_replicas`, `rebalance_interval`, `task_ttl`,
`min_ranges_per_task`, `max_ranges_per_task`, `max_churn` (fraction of key
space per rebalance), `load_source`, `membership_source`, `consistency`.

## Security

Every RPC is authenticated (forge fails closed). Data-plane callers
(Rangelets, Routers) and operators use API keys (`X-API-Key`), stored hashed in
`api_keys` with a role and an optional job scope: `admin` (everything),
`dataplane` (tasks: heartbeat and deregister, plus reads), `routing`
(read-only: assignments and job status) and `proxy` (`routing` plus
`LoadService.ReportLoad`, for routers that measure load; it cannot register,
heartbeat or evict a task). Only admins see task incarnations: assignments
carry `keyspace.IncarnationDigest` of each, so no reader of an assignment
learns the value `Deregister` takes.
A JWT issuer can be configured for human admins. The trust boundary (what a
dataplane key can do to other tasks of its job) is spelled out in
[SECURITY.md](../../SECURITY.md).

## Deployment

One binary, `ranger server`, runs every service plus the assigner and
distributor, N replicas behind one Service; Postgres is the only dependency.
Kubernetes is first-class through the Helm chart (`charts/ranger`,
[docs/kubernetes.md](../kubernetes.md)), with an optional operator that turns
`RangerJob` resources into jobs and credential Secrets, but nothing requires it — heartbeat membership works on VMs, Nomad,
or a laptop; on Kubernetes a job can take its members from a Service instead.
In an Istio mesh the chart can also wire `ranger extproc` into the sidecars and
gateways that call the app ([istio.md](istio.md)).

## Roadmap beyond v0.1

1. ~~Leased (strong) consistency with two-phase moves.~~ Done in v0.2 (see Consistency).
2. ~~Asymmetric replication of hot ranges.~~ Done (see Replication and
   [hot-range-replication.md](hot-range-replication.md)); zone-aware replica
   placement is deferred.
3. ~~Kubernetes membership source.~~ Done (see Components and
   [kubernetes-membership.md](kubernetes-membership.md)). ~~Operator +
   `RangerJob` CRD.~~ Done (see Components and [operator.md](operator.md)).
4. ~~Delta-encoded watch streams.~~ Done (see Distributor and
   [delta-watch.md](delta-watch.md)). Hierarchical distributors for very
   large fan-out remain.
5. ~~Envoy integration: an `ext_proc` route-by-key endpoint picker fed by a
   router, load reported by the proxy, and a membership sidecar.~~ Done in
   v0.2 (see Components and [envoy.md](envoy.md)).
   ~~Istio: key-affinity routing for mesh clients, Istio gateways and Gateway
   API `InferencePool`.~~ Done (see Components and [istio.md](istio.md));
   ambient waypoints are deferred.
6. ~~Router SDKs in other languages (spec'd hash makes them interoperable).~~
   Done through `ranger adapter` and generated stubs, with a thin Python
   client ([adapter.md](adapter.md)); more thin clients next.
7. Hosted multi-tenant Ranger (namespaces already in the schema).
8. A strongly consistent cache front end on LEASED jobs, `ranger kvshim`:
   design proposed in [consistent-cache.md](consistent-cache.md).
