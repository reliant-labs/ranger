# Ranger architecture

Ranger is an open-source auto-sharding service modeled on Google's Slicer
(Adya et al., OSDI 2016). Applications hash their keys into a 64-bit space;
Ranger partitions that space into **slices**, assigns slices to the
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
| **Slice**      | A contiguous range of the SliceKey space.                                                                                                                                                                                                                                                                                                                                                                                              |
| **Assignment** | For one job, at one **generation**: a partition of the full key space into slices, each mapped to one or more task replicas. Generations increase by exactly 1 per published assignment.                                                                                                                                                                                                                                               |
| **Churn**      | Fraction of key space (or of load) whose owner set changed between two consecutive generations.                                                                                                                                                                                                                                                                                                                                        |
| **Imbalance**  | `max(task load / task capacity) / mean(task load / task capacity)` over live tasks.                                                                                                                                                                                                                                                                                                                                                    |

### Wire representation of an assignment

An assignment is a sorted list of slice **start** points; slice _i_ covers
`[start_i, start_{i+1})` and the last slice runs to `2^63` exclusive. The
first start is always 0. Gaps and overlaps are therefore unrepresentable —
an invariant held by construction rather than by validation (starts must be
strictly increasing and below `2^63`; that is the only check). Lookup is a
binary search. Each slice carries its replica list as indexes into the
assignment's task table, which keeps the encoding compact (an assignment of
1,000 tasks × ~100 slices each is ~100k slices; a few MB uncompressed).

Rejected: `[start, end)` pairs per slice (needs a gap/overlap validator);
consistent-hash ring
tokens (cannot express load-driven split/merge).

## Components

```
                 ┌──────────────────────── ranger server (N replicas) ───────────────────────┐
  admin/CLI ───► │ JobsService        (job CRUD: JobSpec)                                     │
                 │ TasksService       (Heartbeat: membership + per-slice load reports)        │
  Slicelet ────► │ AssignmentsService (GetAssignment, WatchAssignment server-stream)          │
  Clerk ───────► │                                                                            │
                 │ Distributor  — every replica: in-memory latest assignment per job,         │
                 │                fed by Postgres LISTEN/NOTIFY + poll; fans out to watchers  │
                 │ Assigner     — per-job leader (Postgres lease w/ fencing epoch): gathers   │
                 │                membership + load, runs the job's Balancer, publishes gen+1 │
                 └───────────────────────────────┬────────────────────────────────────────────┘
                                                 ▼
                                             Postgres
                   jobs · tasks · task_load_reports · assignments · job_leases · api_keys
```

- **Assigner** (`internal/assigner`). Paper: the Assigner. Every replica runs
  one; per job, a replica that holds the job's lease drives it. Lease =
  row in `job_leases` with `holder`, `epoch`, `expires_at`; acquired/renewed
  with a conditional UPDATE. Writes of a new generation are fenced on the
  epoch (`INSERT … SELECT … WHERE lease.epoch = $mine`) so a deposed leader
  can never publish. Per-job leases, not one global leader, so jobs spread
  across replicas and a hot job cannot starve others.
  The loop per led job: (1) on membership change (a task joins, misses its
  TTL, or drains) reassign immediately — only orphaned slices move;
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
  Deltas are a later optimization; the message has room for them.
- **Balancer** (`pkg/balancer`). A pure, deterministic function
  `(previous assignment, tasks, load, params) → new assignment + stats`.
  Public so users can plug in their own. Built-ins: `weighted-move` (the
  paper's algorithm, default) and `uniform` (equal key-space split, no load —
  a baseline and the bootstrap for a brand-new job). Selected per job by
  name in `JobSpec.balancer`, with free-form parameters in
  `JobSpec.balancer_params`. Pure functions make every balancer testable in
  a simulator (`ranger sim`, `pkg/balancer/sim`) without a database.
- **Load sources** (`internal/loadsource`). Interface returning per-slice
  load for a job. `slicelet` (default): the per-slice reports tasks send with
  every heartbeat (table `task_load_reports`, a short history), summed over a
  window — the job's `rebalance_interval`, or `load_source_params.window` —
  with one window anchor common to all tasks (the oldest of their newest
  reports, so no task is compared over a different time span) and one common
  divisor, so keys that moved mid-window add up. Rejected: measuring one
  heartbeat (5s) of load, as v0.1 did — at modest request rates its sampling
  noise exceeds `min_imbalance` and weighted-move chases it forever
  (`docs/simulation.md`); and a slicelet-side sliding window, which every
  client SDK would have to reimplement. `prometheus`: per-task utilization from a
  PromQL query, spread over that task's slices proportionally to key-space
  width — coarser, cannot find a hot slice, useful when apps will not
  report. `none`: every slice weighs its key-space width.
  Rejected as the default: Prometheus — per-key-range load would require a
  label per slice, which is unbounded cardinality.
- **Membership sources**. `heartbeat` (default): a task is live while its
  Slicelet heartbeats within `task_ttl`; works anywhere. `kubernetes`
  (planned): watch EndpointSlices / pods by label selector so a deleted pod
  is evicted immediately rather than after a TTL.
- **SDK** (`pkg/clerk`, `pkg/slicelet`, `pkg/keyspace`). Paper: Clerk and
  Slicelet. Both keep the last good assignment and keep serving from it when
  Ranger is unreachable (**fail static** — Ranger being down must never take
  the application down).
  - `keyspace`: hash function, `SliceKey`, the immutable `Assignment` model
    with O(log n) lookup, diffing and churn computation. No network, no proto
    dependency beyond conversion helpers.
  - `clerk`: `Lookup(key) → (task address, generation)`, `LookupAll(key)` for
    replicas, change notifications. A clerk watches the job's assignment.
  - `slicelet`: registers the task, heartbeats, receives the assignment,
    exposes `Owns(key)`, `OwnedSlices()`, acquire/release callbacks, and
    `RecordLoad(key, cost)` which aggregates load per owned slice into the
    next heartbeat's report.

## Data model (Postgres)

| Table               | Purpose                                                                                                                                                                                                                                                                                                                                                     |
| ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `jobs`              | forge entity. `namespace`, `name` (unique together), `spec JSONB` (`JobSpec`), managed timestamps. Deleting a job deletes it (no soft delete) and cascades to its tasks, load reports, assignments and lease; recreating the name makes a new job id whose generations restart.                                                                             |
| `tasks`             | `(job_id, task_id)` PK, `incarnation`, `started_at` (orders incarnations: an older process heartbeating under a newer one's task id is refused as superseded), `address`, `capacity`, `zone`, `labels JSONB`, `state` (`ACTIVE`/`DRAINING`), `applied_generation`, `registered_at`, `last_heartbeat_at`. Liveness = `last_heartbeat_at > now() - task_ttl`. |
| `task_load_reports` | `(job_id, task_id, window_end)` PK — one row per reported window, pruned by the task's next heartbeat after `ranger.load_report_max_age`; a report replaces earlier ones of its task whose window it overlaps. `generation` the report was measured against, `window_start`, `window_end`, `payload BYTEA` (proto `LoadReport`).                            |
| `assignments`       | `(job_id, generation)` PK, `payload BYTEA` (proto `Assignment`, slices encoded column-wise in a `SliceTable`), stats (`imbalance`, `key_churn`, `total_load`, `slice_count`, `task_count`, `balancer`, `reason`), `leader`, `epoch`, `created_at`. History is pruned to the last `history_limit` generations.                                               |
| `job_leases`        | `job_id` PK, `holder`, `epoch BIGINT`, `expires_at`.                                                                                                                                                                                                                                                                                                        |
| `api_keys`          | hashed keys with a role and an optional job scope, `last_used_at` (see Security). No foreign key to `jobs`: a scoped key outlives its job and then authorizes nothing.                                                                                                                                                                                      |

Assignments are stored as one proto blob per generation because they are
always read whole and their shape will evolve faster than a relational
projection could. Rejected: one row per slice (100k-row writes per
generation, no query needs it).

Storage is Postgres behind `internal/store` (a forge contract package). The
interface is the seam for etcd or Kubernetes-object stores later; nothing
outside `internal/store` writes SQL.

## Consistency

- **v0.1 — eventual (paper's default).** A slice may briefly be believed
  owned by two tasks (old and new owner) during propagation. Applications
  that need more check `slicelet.Owns(key)` and reject/forward.
- **Planned — leased (strong) mode.** `JobSpec.consistency = LEASED`: a task
  may serve a slice only while holding a lease for `(slice, generation)`;
  Ranger moves a slice in two phases (revoke from the old owner and wait for
  its ack or lease expiry, then grant). Data-model hooks already present:
  every slice replica records `since_generation`, and `SliceReplica.state`
  (`ACTIVE` now; `PENDING`/`REVOKING` reserved) exists on the wire.
- **Planned — server-ignorant mode.** Tasks never talk to Ranger; Ranger
  derives membership from Kubernetes and load from Prometheus, and only
  clerks consume assignments.

## Replication

`JobSpec.min_replicas`/`max_replicas` (default 1/1). The wire format is
replica-list-per-slice from day one so asymmetric replication of hot slices
(the paper's design) is a balancer change, not a protocol change. Clerks
pick among replicas uniformly at random unless told otherwise.

## Configuration (`JobSpec`)

Everything tunable lives in the job's spec, editable through
`JobsService.UpdateJob`; server-wide defaults come from the typed app config.
Notable fields: `balancer`, `balancer_params`, `hash` (`XXH64` | `PREHASHED`),
`min_replicas`, `max_replicas`, `rebalance_interval`, `task_ttl`,
`min_slices_per_task`, `max_slices_per_task`, `max_churn` (fraction of key
space per rebalance), `load_source`, `membership_source`, `consistency`.

## Security

Every RPC is authenticated (forge fails closed). Data-plane callers
(Slicelets, Clerks) and operators use API keys (`X-API-Key`), stored hashed in
`api_keys` with a role and an optional job scope: `admin` (everything),
`dataplane` (tasks: heartbeat and deregister, plus reads) and `clerk`
(read-only: assignments and job status). Only admins see task incarnations.
A JWT issuer can be configured for human admins. The trust boundary (what a
dataplane key can do to other tasks of its job) is spelled out in
[SECURITY.md](../../SECURITY.md).

## Deployment

One binary, `ranger server`, runs every service plus the assigner and
distributor, N replicas behind one Service; Postgres is the only dependency.
Kubernetes is first-class (forge renders the manifests; a Helm chart and an
operator with a `RangerJob` CRD are planned) but nothing requires it —
heartbeat membership works on VMs, Nomad, or a laptop.

## Roadmap beyond v0.1

1. Leased (strong) consistency with two-phase moves.
2. Asymmetric replication of hot slices.
3. Kubernetes membership source; operator + `RangerJob` CRD.
4. Delta-encoded watch streams; hierarchical distributors for very large fan-out.
5. Envoy integration: an xDS / `ext_proc` route-by-key filter fed by a clerk.
6. Clerk SDKs in other languages (spec'd hash makes them interoperable).
7. Hosted multi-tenant Ranger (namespaces already in the schema).
