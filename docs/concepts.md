# Concepts

The vocabulary and the exact rules Ranger runs on. For the system design and
the reasons behind it, see [`design/architecture.md`](design/architecture.md);
for the paper this is modeled on, see
[`research/slicer-paper.md`](research/slicer-paper.md).

## Jobs and tasks

A **job** is one sharded application (`kvcache`). It is identified by
`(namespace, name)`; an empty namespace means `default`. A job owns a
configuration (`JobSpec`) and a history of assignments.

A **task** is one server process of a job. It is identified by a `task_id` that
must stay the same across restarts of the same logical task (a pod name, a
hostname), plus an **incarnation**, a random value the Rangelet picks at every
process start. The incarnation lets Ranger tell a restarted task from a live
one, and makes a late `Deregister` from a dead process harmless to its
successor. A task has an `address` (where clients reach it, `host:port`), a
relative `capacity` (default 1), and optionally a zone and labels.

Incarnations of one `task_id` are **ordered by when the process started**:
the Rangelet sends its start time with every heartbeat, and a heartbeat from
an incarnation that started before the registered one is refused with
`superseded = true` — nothing about the task changes. A zombie process (an
old container still running on a partitioned node, a copy-pasted `task_id`)
therefore cannot flip the task back and forth; its Rangelet stops serving and
reports the error. Once the registered incarnation has been silent for
`task_ttl`, any incarnation may take the `task_id` over, so a replacement
whose clock runs behind its dead predecessor's is not locked out.

With the default membership source, tasks join a job by heartbeating. A task
that stays silent for the job's `task_ttl` is dropped and its ranges are
reassigned. When a control-plane replica takes over a job (after a restart, a
deploy, or the previous leader dying), every task serving the current
assignment gets one full `task_ttl` from the takeover to heartbeat before it
can be dropped: if the whole control plane was down, the tasks could not
heartbeat to anyone, and they kept serving. A task that died just before a
takeover is therefore noticed up to one `task_ttl` later than usual.

### Membership sources

`JobSpec.membership_source` says where a job's task set comes from.

**`heartbeat`** (the default) works anywhere. A task is a member while its
Rangelet (or `ranger sidecar`) heartbeats within `task_ttl`, as above. It
leaves by draining and calling `Deregister`, or by falling silent for
`task_ttl`.

**`kubernetes`** takes the task set from the EndpointSlices of one Service, so
a pod needs no Rangelet and no sidecar to be a member. The server must be
configured for it (`ranger.kubernetes_namespaces`, see
[kubernetes.md](kubernetes.md#kubernetes-membership)); a server that is not,
or that may not watch the named namespace, refuses the spec when it is
written.

```json
{
  "membershipSource": "kubernetes",
  "membershipSourceParams": {
    "namespace": "shop",
    "service": "cart",
    "port": "http"
  }
}
```

| Parameter      | Required | Meaning                                                                                                                                             |
| -------------- | -------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `namespace`    | yes      | the Service's Kubernetes namespace (unrelated to the job's own namespace); must be one the server may watch                                         |
| `service`      | yes      | the Service; its EndpointSlices (label `kubernetes.io/service-name`) are the members                                                                |
| `port`         | no       | name of the Service port whose endpoint port goes into each task's address; may be omitted when the Service has exactly one port                    |
| `address_type` | no       | `IPv4` (default) or `IPv6`: which EndpointSlices to read on a dual-stack Service                                                                    |
| `managed_by`   | no       | the `endpointslice.kubernetes.io/managed-by` label a slice must carry: Kubernetes' controller by default, another controller's name, or `*` for any |

Any other parameter is refused. Every endpoint backed by a pod is a task: its
`task_id` is the pod name, its incarnation the pod's UID (a StatefulSet pod
deleted and recreated under the same name is a restart, like a restarted
Rangelet), its address the endpoint IP and the selected port (`IP:port`, IPv6
bracketed), its zone the endpoint's zone, and its capacity 1. Endpoints with
no pod behind them are skipped. The endpoint's conditions, which Kubernetes
derives from readiness probes and pod deletion, give the state (an unset
`ready` counts as true; an unset `serving` counts as `ready`):

| Endpoint                          | Task                                                                    |
| --------------------------------- | ----------------------------------------------------------------------- |
| `serving`, not `terminating`      | ACTIVE: eligible for ranges                                             |
| `terminating` and still `serving` | DRAINING: still serves; its ranges move away now                        |
| anything else                     | not a member (starting, failing readiness, terminating and not serving) |

ACTIVE follows `serving`: on a Service with `publishNotReadyAddresses` every
endpoint is reported `ready`, and only `serving` tracks the pod's Ready
condition.

The replica leading the job watches the Service and writes the members into
the job's task rows on every change (coalesced over 200ms) and again every
heartbeat interval, fenced on its leadership, so `GetJobStatus` shows them as
it shows heartbeating tasks, and "live within `task_ttl`" means "the leader
confirmed it recently". A deleted, evicted or scaled-down pod's endpoint
turns `terminating` first: the task is DRAINING at once and gone when the pod
stops serving, so its ranges move within about a second of the EndpointSlice
changing, not `task_ttl` after a missed heartbeat. A new leader replaces its
predecessor's rows at its first sync.

It fails static, as everything else does:

- A leader that has never synced the Service (API server unreachable, RBAC
  missing) does not balance; the assignment stands. A replica that may not
  watch the namespace at all (no Kubernetes source, or the namespace outside
  its `ranger.kubernetes_namespaces`) does not lead the job, so a replica
  that can takes it.
- A watch that fails after syncing keeps its cache, and the leader keeps
  syncing from it: the last known membership stands, never "everyone is gone
  because the API server is". `ranger_membership_source_last_sync_age{job}`
  (seconds since the watch last heard from the API server, bookmarks
  included; within a few minutes when healthy) is the alert; failures count in
  `ranger_membership_source_errors{source="kubernetes"}`. Once the watch has
  been failing and silent for longer than `task_ttl`, the leader keeps the
  rows but stops balancing (the assignment stands) until it recovers: a
  frozen cache is not a membership to balance on.
- A Service that empties (a selector typo) leaves no eligible task, and the
  last assignment stands.
- **The guard.** Departures are judged over one `task_ttl`, not sync by sync:
  a fleet-wide readiness failure takes pods out one at a time over tens of
  seconds. A member that was ACTIVE and leaves without draining is remembered
  for one `task_ttl`; when those recent departures (plus any already held)
  are more than half of the peak membership in that window, and at least
  two, they are all restored and held as members for one `task_ttl` (logged,
  and counted in `ranger_membership_guard_holds`), and removed only if they
  are still gone then. Rollouts, scale-downs and `kubectl delete pod` pass
  through `terminating` and never count; a selector edited to match nothing
  or a readiness probe failing fleet-wide does, and a genuine mass failure is
  then handled at heartbeat speed.
- More than 10,000 members in one Service is an error, handled the same way.

Kubernetes is the job's only membership authority. A Rangelet may still run
in the pods (to call `Owns`, or to report load per key on the `rangelet` load
source) if its task id is the pod name (`TASK_ID` from the downward API's
`metadata.name`). Its heartbeats record only its load report and applied
generation, and only for a task the leader has made a member; they never add
a task or change its address, zone, state or incarnation, and the Rangelet's
drain and `Deregister` do nothing (the `terminating` condition is the drain).
With the `router` load source (`ranger extproc`) the app needs no Ranger code
at all ([Envoy](envoy.md#on-kubernetes-no-sidecar)).

A `kubernetes` job cannot be [LEASED](#consistency-mode) (InvalidArgument): a
LEASED task's leases are granted and renewed by its own heartbeats, and an
EndpointSlice says nothing about what a process may still serve. The source
and its parameters may be changed by `UpdateJob`; the leader resubscribes at
its next step, and after a switch back to `heartbeat` the leader's rows are
replaced by the first heartbeats or age out. The design and its rejected
alternatives are in
[`design/kubernetes-membership.md`](design/kubernetes-membership.md).

## The first assignment

A job's first assignment is published as soon as it has one eligible task, so
tasks that start a moment apart do not all share it: the first takes every
range and the others get theirs from later rebalances, which move little at a
time. `min_tasks` holds the first assignment until that many tasks are
eligible, and `min_tasks_timeout` (default 30s, at most 10m) is the longest it
is held. It is off by default (0).

- Only a job that has never been assigned waits. A job that later has fewer
  tasks than `min_tasks` is assigned over the tasks it has.
- The timeout runs from when the job's leader first sees an eligible task.
  Tasks leaving or restarting do not restart it. A new leader starts its own.
- When the timeout passes, the assignment is published over whoever is there,
  the leader logs a warning and `ranger_assigner_min_tasks_timeouts` counts it.
- While it waits, `GetJobStatus` shows `leader_status.awaiting_tasks`: the
  count waited for, the eligible tasks, and `publish_by`.
- With the `kubernetes` membership source, a task is eligible once its endpoint
  is ready. An application whose Pods only turn Ready once they own ranges
  never reaches the count, so its first assignment waits out the whole timeout.

Set `min_tasks` to a count that the application's tasks reach on every start,
not to its largest size.

**Upgrading from v0.8.0.** Do not set `min_tasks` until every server runs the
new release. A v0.8.0 server ignores it in a write it handles, and once a newer
one has stored it, v0.8.0 fails `ListJobs`, and `GetJob` and `UpdateJob` of that
job.

**Rolling the server back to v0.8.0** has the same limit: that release cannot
read a stored spec with a field it does not know. A job that does not set
`min_tasks` is stored without it, so there is nothing to do unless some job
does. If one does, before rolling back:

1. Remove `minTasks` and `minTasksTimeout` from every `RangerJob` that has
   them. The operator writes them back over a change made only in the database.
2. Unset them with `UpdateJob` on jobs managed through the API.
3. Check that this returns no rows:

   ```sql
   SELECT namespace, name FROM jobs
   WHERE spec ?| array['min_tasks', 'min_tasks_timeout'];
   ```

If you have rolled back already and `ListJobs` answers `internal`, run this on
the database:

```sql
UPDATE jobs SET spec = spec - 'min_tasks' - 'min_tasks_timeout'
WHERE spec ?| array['min_tasks', 'min_tasks_timeout'];
```

## JobSpec bounds

Every `JobSpec` knob has a floor and a ceiling, checked when the spec is
written (`CreateJob`, `UpdateJob`; an out-of-range value is InvalidArgument),
so a typo cannot become an outage. The server-wide defaults in the `ranger`
config block are held to the same ceilings at startup.

| Field                                                                               | Bound                                                                                         | Why                                                                                     |
| ----------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `rebalance_interval`                                                                | 1s to 24h                                                                                     | below 1s the leader would rebalance (and fan out a full assignment) almost continuously |
| `task_ttl`                                                                          | above twice the server's heartbeat interval, at most 1h                                       | a dead task must lose its ranges within the hour                                        |
| `lease_duration` (LEASED only)                                                      | at least twice the heartbeat interval, at most `task_ttl` − 500ms; fixed at creation          | every lease gets two renewals, and a task past its TTL has already lost its lease       |
| `min_tasks_timeout` (needs `min_tasks`)                                             | above 0, at most 10m; default 30s                                                             | a new job must not stay unassigned for long                                             |
| `history_limit`                                                                     | at most 10,000                                                                                | history is kept in Postgres, one full assignment per generation                         |
| `min_replicas`, `max_replicas`                                                      | at most 16                                                                                    | each replica multiplies the assignment's size and every task's work                     |
| `balancer_params` ranges per task (`merge_`, `split_`, `bootstrap_ranges_per_task`) | at most 10,000; total ranges at most `max_total_ranges`                                       | bounds the balancer's memory and the assignment's size                                  |
| `load_source_params.window` (rangelet)                                              | 1s to the server's `ranger.load_report_max_age` (default 5m)                                  | reports older than that are pruned, so a longer window would read nothing               |
| `load_source_params.window` (router)                                                | 1s to the server's `ranger.load_report_max_age` (default 5m)                                  | as for `rangelet`: reports older than that are pruned                                   |
| `load_source_params.reporter_ttl` (router)                                          | 2s to the server's `ranger.load_report_max_age` (default 15s)                                 | how long a router incarnation counts after its newest report; it has no task membership |
| `load_source_params.timeout` (prometheus)                                           | below half the server's `lease_ttl` (default 3s)                                              | a slow load source must not cost the leader its lease                                   |
| `load_source_params.url` (prometheus)                                               | the host of the server's `prometheus_url`, or one listed in `ranger.prometheus_allowed_hosts` | the control plane is not a proxy to arbitrary internal addresses                        |

An `UpdateJob` mask may name `spec` (replacing the whole spec, which is then
validated) but not a path inside it such as `spec.task_ttl`: send the whole
spec.

## How keys become positions

Ranger shards a 63-bit key space, `[0, 2^63)`. A `keyspace.Key` is a position in
that space, carried as a `uint64`. The application never sends keys to Ranger;
it hashes them locally (the routing and rangelet SDKs do it for you), and Ranger
works only with ranges of positions.

**The default hash, `XXH64_63`, is specified exactly:**

> `position(key) = XXH64(key bytes, seed = 0) & (2^63 − 1)`

That is the low 63 bits of the 64-bit xxHash ([spec][xxh]) of the key's raw
bytes. Strings are hashed as their UTF-8 bytes, with no length prefix, no
terminator and no normalization. Any SDK, in any language, must produce
identical values for identical bytes, or its routing will route keys to tasks
that do not own them. Verify an implementation against these vectors (from
`pkg/keyspace/keyspace_test.go`, `TestHashGolden`):

| Key (UTF-8 bytes)                               | Position (hex)       |
| ----------------------------------------------- | -------------------- |
| `""` (empty)                                    | `0x6f46db3751d8e999` |
| `"a"`                                           | `0x524ec4f1a98c6e5b` |
| `"hello"`                                       | `0x26c7827d889f6da3` |
| `"user:42"`                                     | `0x5c1fea7da8d2d1c2` |
| `"The quick brown fox jumps over the lazy dog"` | `0x0b242d361fda71bc` |

The first two are the published XXH64 (seed 0) values for `""` and `"a"`,
`0xef46db3751d8e999` and `0xd24ec4f1a98c6e5b`, with the top bit cleared
(`& 0x7fffffffffffffff`). Compare the _masked_ value, not the raw 64-bit hash.

Why 63 bits: every key is then a non-negative `int64` (Postgres `BIGINT`,
proto `int64`), and `2^63` itself fits in a `uint64`, so the last range's
exclusive end is representable. Slicer made the same choice.

A job can instead declare `HASH_FUNCTION_PREHASHED`: the application computes
keyspace positions itself and passes them to the `*Key` methods
(`Router.RouteKey`, `Rangelet.OwnsKey`, …); `keyspace.FromUint64` masks an
arbitrary `uint64` into the space. On a prehashed job, set
`rangerclient.Config.Prehashed` and the raw-bytes methods panic.

[xxh]: https://github.com/Cyan4973/xxHash/blob/dev/doc/xxhash_spec.md

## Ranges and assignments

A **range** is a contiguous interval of the key space (`keyspace.Range` in Go).
An **assignment** partitions the whole space for one job at one **generation**.
Each `keyspace.RangeAssignment` records the start of an interval and its replicas.

On the wire a `RangeTable` stores range **start** points and replica data in
columns. Range _i_
covers `[start_i, start_{i+1})` and the last range runs to `2^63` exclusive.
The first start is always 0. Because only starts are stored, gaps and overlaps
cannot be expressed. The one rule to check is that starts strictly increase and
stay below `2^63`. Lookup is a binary search (`keyspace.Assignment.Find`).

Each replica of a range is a `(task, since)` pair; see below.

## Generations

Every published assignment of a job has a **generation**. Generations start at
1 and **strictly increase**, normally by exactly 1 per published assignment, so
a client that holds generation _g_ knows it is behind if it hears of any
larger one. They may skip ahead: a control-plane replica taking a job over, or
finding that the stored history went backwards (the database was restored
from a backup), publishes above both the latest stored generation and the
highest generation any task reports having applied, so no client ever sees
the number go back. Compare generations; never count them. The control plane
stores the last `history_limit` generations.

A generation belongs to one job **id**. Deleting a job and creating one with
the same name makes a new job id whose generations start again at 1; clients
holding the old job's assignment accept the new job's even though its
generation is lower.

Clients and servers keep only the newest assignment they have received. Watch
streams carry the job id and generation the client already holds; the server
sends the full assignment at once when the job id differs or a newer
generation exists, then every new one. A client that accepts deltas (the Go
SDK does by default) is sent most of them as the changes since the
assignment it holds, which it applies and verifies against the server's
digest of the result; anything it cannot verify is replaced by the full
assignment, never guessed at ([design](design/delta-watch.md)). A quiet stream carries a keepalive
every 15 seconds (`ranger.watch_keepalive_interval`), and a client that hears
nothing for three intervals redials. A watch of a deleted job ends with
NotFound.

Generations that change only the task table — an address or an incarnation,
with every key staying where it was — are published at most once per
`ranger.min_membership_publish_interval` (2s) per job; a faster change is
deferred, not lost.

## `Since` and continuity handles

Each replica carries `Since`: **the generation from which this task has
continuously held this range's keys.** The control plane stamps it after every
balancer run (`keyspace.StampSince`): a replica that held the same keys across
the whole range in the previous generation keeps its earlier `Since`; any other
replica gets the new generation. Splitting or merging ranges around keys that
stay on the same task does not reset it. Losing a range and getting it back
does.

`Since` is what makes the Rangelet's **handle** work. A cache or a counter
that keeps state per key has a hazard that plain `Owns(key)` cannot see: the
key may leave this task and return between the start and the end of a request,
and the state in between was written by someone else. `Rangelet.Handle(key)`
captures `(generation, owned)` at the start of the request;
`Handle.Continuous()` later answers "has this key stayed with me, without
interruption, since?". It is true only if the task was serving the key when the
handle was taken and, in the newest assignment, is still a replica of the key's
range with `Since` no later than the handle's generation. This is the paper's
`getSliceKeyHandle` / `isAssignedContinuously`. See
[`sdk-go.md`](sdk-go.md#guarding-externalized-results-with-handles).

## Imbalance and churn

**Imbalance** measures how uneven the load is over live tasks:

```
utilization(t) = load(t) / capacity(t)
imbalance      = max over tasks of utilization / mean over tasks of utilization
```

A perfectly balanced job has imbalance 1. A range's load is split equally among
its replicas (matching a Router's uniform-random replica choice). Idle tasks
count toward the mean. With no load at all, imbalance is 1. See
`balancer.Imbalance`.

A generation produced **without measured load** (a bootstrap, a membership
change before any report, or a load source that failed) publishes
`imbalance = 1` and `total_load = 0`: the balancer had nothing to measure, so
it claims nothing. Its reason carries the suffix `[no load measured: …]` in
`ListGenerations`, followed by the key-space-width figure the balancer did
compute. Non-finite or negative loads are refused at the heartbeat, so one
task's report cannot poison a job's totals.

**Churn** measures how much changed between two consecutive generations:

> `churn` = the fraction of the key space (a number in [0, 1]) whose replica
> set differs between the two assignments.

A key that gains or loses any replica counts once. From no previous assignment,
everything moved (churn 1). See `keyspace.KeyChurn`.

Churn is what rebalancing costs. Every key that moves must be loaded cold on
its new task (a cache miss, a state transfer). A balancer therefore trades
imbalance against churn and takes a **churn budget**.

## The weighted-move balancer

`weighted-move` is the default balancer (`balancer.Default`), the algorithm of
Slicer §4.4.1. It is a pure function of the previous assignment, the eligible
tasks and measured load. It works in five phases:

1. **Reassign** ranges away from tasks that are no longer eligible (gone or
   draining), onto the coldest eligible task. These repairs are free (no budget).
2. **Replicate**: raise or lower each range's replica count into
   `[min_replicas, max_replicas]`. Also free.
3. **Merge** adjacent cold ranges while there are more than
   `merge_ranges_per_task` ranges per task, spending at most `merge_churn` of
   the key space.
4. **Weighted moves**: greedily apply the move (reassign, add replica or remove
   replica) off the hottest task with the best ratio of imbalance reduction to
   key churn, until `move_churn` of the key space is spent. A replica is only
   added to a _hot_ range (see [Hot-range replication](#hot-range-replication)).
5. **Split** ranges at least `split_hot_factor` times as hot as the mean range,
   without changing owners, while there are fewer than `split_ranges_per_task`
   ranges per task. Splitting is what lets the next round's phase 4 move _part_
   of a hot range.

Parameters go in `JobSpec.balancer_params`; an unknown name is rejected when the
job is created or updated, not silently ignored.

| Parameter                   | Default | Meaning                                                                                                                            |
| --------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `merge_ranges_per_task`     | 50      | phase 3 runs while ranges/tasks exceeds this                                                                                       |
| `split_ranges_per_task`     | 150     | phase 5 runs while ranges/tasks is below this                                                                                      |
| `merge_churn`               | 0.01    | phase 3 budget, fraction of key space                                                                                              |
| `move_churn`                | 0.09    | phase 4 budget, fraction of key space                                                                                              |
| `split_hot_factor`          | 2.0     | split a range this many times hotter than the mean range                                                                           |
| `bootstrap_ranges_per_task` | 50      | ranges per task for a brand-new job                                                                                                |
| `min_imbalance`             | 1.05    | minimum trigger for phases 3–5; with sample counts, phase 4 aims halfway from the effective trigger to 1                           |
| `noise_aware`               | true    | when load reports carry sample counts, raise the trigger above what sampling noise alone produces, and skip moves decided on noise |
| `noise_margin`              | 1.5     | how many times the expected noise excess the trigger sits above 1 (0 turns noise awareness off)                                    |
| `min_improvement`           | 0.01    | minimum relative improvement to keep paid work above the trigger; a move can also reduce overall spread at an unchanged peak       |
| `max_total_ranges`          | 300,000 | cap on the job's total range count, whatever the per-task parameters say (at most `keyspace.MaxWireRanges`)                        |
| `replicate_above`           | 1.0     | a range may gain a replica while its load per replica exceeds this × a task's fair load (0: any range, the paper's phase 4)        |
| `unreplicate_below`         | 0.5     | a range above `min_replicas` loses replicas while its load per replica after a removal is at most this × that load (0: never)      |

The per-task range parameters (`merge_`, `split_`, `bootstrap_ranges_per_task`)
are capped at 10,000 (`balancer.MaxRangesPerTask`); a spec outside the bounds
is refused when it is written (`CreateJob`/`UpdateJob`), never discovered by the
running balancer.

The first five are the paper's constants; the rest are Ranger's additions.
The trigger for load-driven work is `max(min_imbalance, 1 + noise_margin ×
√(2 ln N) × σ)`, σ being the relative sampling noise of one task's load
(1/√λ for λ requests per task per window). When sample counts are available,
phase 4 works halfway from the trigger toward 1, so the next round's sampling
wobble is less likely to trigger it again. A round whose churn-costing work would not improve
the projected imbalance by `min_improvement` — a job held up by a hot key it
cannot split — is undone, keeping only free merges and splits.
The balancer is deterministic (ties break by task ID and key order, never map
order), which is what makes it testable in the simulator.

The other built-in is `uniform`: equal-width ranges, no load input. It is the
baseline the simulator measures `weighted-move` against, and it **never
rebalances**: ranges are dealt out at the job's first assignment, and afterwards
only those of departed tasks move. **A task that joins later gets nothing until
another one leaves**, so scaling up adds no capacity. Choose it only for a job
whose task set does not grow. If your load cannot be measured, keep
`weighted-move` with `load_source: "none"`: it then weighs ranges by key-space
width and still gives a joiner ranges.

Balancers are pluggable: a third-party balancer is a package that calls
`balancer.Register` from `init` and is blank-imported into the server. To try
one without a database, drive it with `pkg/balancer/sim` (see
[`sdk-go.md`](sdk-go.md#testing-balancers-in-the-simulator)).

How fast does a skew balance, and where does it stop? `ranger sim` throws
load skews at a balancer and reports rounds to equilibrium, the plateau against
its theoretical lower bound, churn and oscillation:
[`simulation.md`](simulation.md).

### Hot-range replication

One key can be hotter than any task can serve: a celebrity's timeline, a
viral object, the system prompt every request shares. No split can divide a
key, so with exclusive ownership (`max_replicas = 1`, the default) the task
holding it sets the job's imbalance: a key carrying _p_ of the load pins one of
_N_ tasks at _p·N_ times the mean.

With `max_replicas > min_replicas`, weighted-move replicates such ranges —
Slicer's _asymmetric key redundancy_ — and only those:

- A range is **hot** when its load per replica exceeds `replicate_above` (1.0)
  times the **fair load** of the largest task: total load × that task's share
  of the capacity (total / N for equal tasks). No task could hold it alone
  without standing above the mean, so reassigning it cannot help; more
  replicas can. On every load-driven round a **replicate step** raises each
  hot range to the replica count that makes it not hot (up to
  `max_replicas`), placing each new replica on the coldest task; phase 4 then
  moves that task's other ranges away.
- Every rebalance, a **cooling step** removes replicas above `min_replicas`
  from ranges whose load per replica _after_ a removal would be at most
  `unreplicate_below` (0.5) times that fair load. The band between the two
  thresholds is the hysteresis: a range gains a replica only when one fewer
  leaves it hot, loses one only when it stays well under, and load must change
  2× (by default) to reverse a decision, so replica counts do not flap. With
  sample counts a replica is added on the lower end of the range's measured
  load and removed on the upper end, so a range measured from a handful of
  requests is neither replicated nor unreplicated on one lucky draw.
- Adding a replica costs the range's width in churn (the new replica loads
  every key in it); removing one of _R_ costs width / _R_ (the share of routing
  that moves). Both come out of `move_churn`, cooling first.
- Membership-only rounds and rounds without measured load (a load source that
  is down) neither replicate nor cool: a hot key keeps its replicas (fail
  static).

Replicas help only if the requests for a range really are spread over them:
the balancer assumes each of _R_ replicas carries 1/_R_ of the range's load.
Routers therefore pick among a **load-replicated** range's replicas — one with
more replicas than the assignment's `min_replicas` — uniformly at random per
request, even when they otherwise pick by rendezvous hashing for key affinity
(`ranger extproc`, `ranger adapter`, the Python `LocalRouter`). Each router can
be told to keep affinity instead (`hot_picker`, `--hot-picker`; the Go Router
follows its `Picker` unless `HotPicker` is set); a job whose replicas cannot
share a key's work (an LLM session's KV cache) should do that, or keep
`max_replicas = 1`. The balancer cannot see how routers actually split a
range; the gauge `ranger_measured_imbalance{job}` (and
`AssignmentStats.measured_imbalance`) is the imbalance of what tasks reported
serving, so a value well above `ranger_assignment_imbalance` means a
replicated range is not being spread. In a LEASED job every replica is a
lease holder, so up to `max_replicas` tasks serve a hot key at once: a new
replica is `ACTIVE` at once unless a replica of its range is still
`REVOKING` (then `PENDING` until it releases), and removing one revokes it.
Replicas suit read-mostly and cache-style data, where any replica may
answer.

In the simulator one key carrying 30% of the load of 100 tasks pins the job at
30× the mean with one replica, 10× with three and 3.75× with eight, its bound
in each case; when it cools, its replicas are gone the next round
([`simulation.md`](simulation.md#hot-range-replication)). The design and the
alternatives it rejects are in
[`design/hot-range-replication.md`](design/hot-range-replication.md).

## Load

A Rangelet counts the cost you give `RecordLoad(key, cost)` per range and sends
it with its next heartbeat. The unit is yours: pass 1 per request for request
rate, or bytes, or CPU-seconds. Only keys the task owns count; a request for a
key it does not own is counted in `Rangelet.Misrouted()` instead, because its
load belongs to whoever owns the key and charging it here would make the range
look hot on the wrong task.

Load is reported against range boundaries of the generation the task measured
under, and the control plane re-projects it onto the current ranges (uniform
density inside a reported range; unreported keys assume the mean density).
After a split the window still holds reports on the old, wider range; where
newer reports have measured its parts, `weighted-move` divides the old load the
way they did instead of by width.

The balancer sees load **over a window**, not one heartbeat. Every heartbeat's
report is kept (pruned after `ranger.load_report_max_age`, 5m by default), and
the default `rangelet` load source sums each task's reports over the job's
`rebalance_interval` — what the next rebalance acts on — divided by one
common duration, so keys that moved mid-window add up correctly. Set
`load_source_params.window` (e.g. `"3m"`) to measure over longer than the
rebalance interval: a longer window averages measurement noise down, at the
price of reacting to a shift later.

The window matters because a load measurement is a sample. With `RecordLoad(key,
1)` per request, a task that serves λ requests in a window reports λ ± √λ, so
even a perfectly even job measures an imbalance of about 1 + √(2 ln N / λ) over
N tasks — 1.10 at λ = 1,000 for 100 tasks, above `min_imbalance`. Each report
therefore carries, per range, how many `RecordLoad` calls its load sums
(`Range.samples`), and the noise-aware balancer will not act on imbalance
it cannot tell from that noise. The price is that a job measured from few
requests is balanced less tightly: at λ = 100 the trigger is about 1.45 for
100 tasks. A longer window (more requests per window) tightens it. Reports
from SDKs older than the sample count, and the `prometheus` and `none` load
sources, carry no counts; for them the trigger is `min_imbalance`.
[`simulation.md`](simulation.md) has the measurements and tuning guidance.

## Fail static

The control plane being down must never take the application down. Both SDK
halves keep the last assignment they received and keep answering from it
**indefinitely**, however long Ranger is unreachable, while redialing in the
background with jittered exponential backoff (500ms to 30s by default). There is
no expiry in the default mode. A Router keeps routing; a Rangelet keeps
answering `Owns` (in a [LEASED](#consistency-mode) job a Rangelet instead stops serving when its lease runs out; routers stay fail static). A restarted application with Ranger still down starts with no
assignment (`Owns` is false, `Route` is not ok), so decide what your service
does then. The kvcache example answers 421 for everything until the first
assignment arrives.

## Consistency mode

A job picks its mode with `JobSpec.consistency`, **at creation**: `UpdateJob`
refuses to change it (FailedPrecondition), because converting a live job would
need a step that fences every task at once.

**`CONSISTENCY_MODE_EVENTUAL` (the default) is Slicer's production default.**
Assignments propagate asynchronously, so during a move the old and new owner
may briefly _both_ believe they own a range, and a router may route to either.
Ranger narrows the window and gives you tools (`Owns`, `Handle.Continuous`,
the `OnChange` release callback), but cannot close it. In exchange a server
never stops serving because the control plane is unreachable (see
[fail static](#fail-static)). Choose it for caches and anything that tolerates
or detects a short overlap.

**`CONSISTENCY_MODE_LEASED` closes the window.** Its guarantee: **at most
`max_replicas` tasks serve any key at any instant**, so with the default
`max_replicas = 1` at most one. "Serves" means `Rangelet.Owns(key)` is true
and `Handle.Continuous()` holds; an application that acts on a key only then
gets exclusive ownership of it, with one caveat below (fencing tokens). Pick it
when two owners would corrupt state: a single-writer log, a counter held in
memory, a lock or leader per key. The full mechanism and safety argument are in
[`design/leased-consistency.md`](design/leased-consistency.md).

**LEASED needs the application to check `Owns`.** The guarantee is only as
strong as the check: the task must ask its Rangelet (`Owns`, `Handle`,
`WaitOwns`) before acting on a key. An application that cannot, because it
does not link the SDK, cannot use a LEASED job. `ranger sidecar` (membership
for an unmodified app, see [Envoy](envoy.md)) therefore **refuses LEASED
jobs**, and an Envoy-only deployment (`ranger extproc` + `ranger sidecar`)
gets EVENTUAL affinity. `ranger extproc` can still route a LEASED job whose
backends embed the Rangelet. A job whose membership comes from Kubernetes
cannot be LEASED either ([membership sources](#membership-sources)).

### How it works

Three things combine. **Per-task leases** are granted by heartbeats: each
`HeartbeatResponse` carries a `Lease{valid_for, min_generation, job_id}`, and
the Rangelet may serve only while the lease is unexpired, only from an
assignment of at least `min_generation`, and only for that job id. The task
measures `valid_for` on its own monotonic clock from the moment it _sent_ the
heartbeat (less 1% for clock-rate drift), so clock offsets between task and
server do not matter and the task's lease always ends before the control
plane's view of it does. **Replica states** say who may serve now. Every
LEASED assignment carries `RangeTable.replica_states`, even when all replicas
are active:

| State      | Task serves?                                    | Router sends traffic?                                                                    |
| ---------- | ----------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `ACTIVE`   | yes, under a covering lease                     | yes                                                                                      |
| `PENDING`  | not yet; becomes `ACTIVE` in a later generation | only if the range has no `ACTIVE` replica (the task will own the key within one handoff) |
| `REVOKING` | no                                              | never                                                                                    |

**Two-phase moves** keep a range from ever having two owners. At generation
_G_ the old owner becomes `REVOKING` and the new owner `PENDING`; at a later
generation _G+k_ the old replica is dropped and the new one becomes `ACTIVE`,
but only once the old owner is **released**: it acknowledged by installing an
assignment at or past _G_ (a Rangelet heartbeats at once after its own
replicas change, so this takes well under a second when the owner is healthy),
or its lease ran out (`lease_duration + 500ms` after the last heartbeat that
could still have covered the old assignment), or it is dead (silent for longer
than that). A range that does not move never pauses, and a pure addition (a
replica added within `max_replicas`, nothing leaving) is `ACTIVE` at once.
A range with a move in flight stays on its current owners until the move
completes (as do the other ranges of a task that is still `REVOKING`
somewhere), so moves never pile up on one range; the rest of the job keeps
rebalancing, and membership repairs (a dead owner's ranges) always run. A task
that restarts three times within five lease gaps is treated as flapping and
gets no ranges until it has been stable for five gaps.

### What it costs

- **Servers are not fail static.** A task that cannot renew its lease (the
  control plane is down, or the task is partitioned from it) stops serving when
  the lease runs out: `Owns` turns false. This is the price of exclusivity, and
  the same one Slicer pays. Routers stay fail static in both modes and keep
  routing from the last assignment; the requests they send bounce or wait at
  servers that no longer serve. Size `lease_duration` against the control-plane
  outages you must ride out, and alert on `LeaseRenewalFailures()`
  ([`sdk-go.md`](sdk-go.md#leased-jobs)).
- **A moving range is unavailable for one handoff.** Sub-second (watch
  propagation, one heartbeat round trip, one publish) when the old owner is
  healthy; up to `lease_duration + 500ms` after its last heartbeat when it is
  dead or unreachable. Failover of a dead owner therefore completes within that
  bound, not within `task_ttl`: for a LEASED job a task counts as live only
  while its last heartbeat is younger than `min(task_ttl, lease_duration +
500ms)`.
- **Quarantine.** A leader that has just taken a LEASED job (a new job, or a
  failover) or detected a history regression publishes no promotion and no drop
  for `(lease_duration + 500ms) × 1.01`. A new job's first assignment is
  therefore all `PENDING` for about one lease before its replicas turn
  `ACTIVE`, and a handoff in flight across a leader failover waits one extra
  lease. **A job recreated under the name of a deleted LEASED job** stays
  quarantined until every lease of the deleted job has run out (a tombstone
  the deletion leaves, valid for the _old_ job's `lease_duration + 500ms`,
  stretched by 1%), however short the new job's lease.
- **A restarted task is `PENDING`** (same `TaskID`, new incarnation) until its
  predecessor's last heartbeat is older than `lease_duration + 500ms`, because
  the dead process may still be serving on a partitioned node. Only a
  predecessor that was ever `ACTIVE` counts: a process that crashed before
  being promoted served nothing and is not waited out. `Deregister` of
  a task whose predecessor may still hold a lease keeps the row (`DRAINING`)
  until it expires.
- **Every control-plane replica must run v0.2 before you create a LEASED
  job.** A v0.1 replica rejects the spec, so a LEASED job stalls whenever one
  leads it (the database refuses its deletes of LEASED task rows, so it
  cannot do worse).
- **v0.2 SDKs required, for Routers and Rangelets.** The Rangelet always sends
  `lease_aware`; a LEASED job refuses (FailedPrecondition) heartbeats without
  it. LEASED assignments encode active replicas as
  `REPLICA_STATE_LEASED_ACTIVE` and so carry only states v0.1 readers refuse:
  a v0.1 Rangelet cannot register or decode one, and a v0.1 Router cannot route
  a LEASED job. EVENTUAL jobs are unchanged on the wire.

### `lease_duration`

`JobSpec.lease_duration` (field 14) is how long one heartbeat lets a task
serve. It applies to LEASED jobs only (InvalidArgument on EVENTUAL). The
default is two thirds of `task_ttl` (10s of the default 15s). A longer lease
rides out longer control-plane blips but lengthens every unplanned failover; a
shorter one fails over faster but gives a task fewer chances to renew before
it stops serving. Validation, at `CreateJob`/`UpdateJob`:

| Bound                                                | Why                                                                                             |
| ---------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| at least twice the heartbeat interval tasks are told | every lease gets two renewals, so one lost heartbeat does not cost the lease                    |
| at most `task_ttl` − 500ms                           | a task that missed its TTL has already lost its lease, so its ranges can be granted in one step |
| at least 1s                                          | heartbeats run every half lease at most                                                         |

**It is fixed at creation.** `CreateJob` writes the resolved `lease_duration`
and `task_ttl` into the stored spec, and an `UpdateJob` that would change the
effective duration is FailedPrecondition; omitting the field keeps the stored
one. The server judges expiry by the stored duration, so shortening it would
make grants already handed out outlive what the server assumes. `task_ttl` may
still be changed within the bound above. Because both are stored, a later
change of the server's defaults never invalidates a LEASED job: the "two
renewals" check runs when a spec is written, and afterwards the heartbeat
interval tasks are told is capped at half the lease instead.

### Fencing tokens and what the guarantee assumes

A lease cannot stop a process that is paused (a long GC, a frozen VM) between
checking `Continuous()` and acting: it wakes up after its lease ended and
writes. For side effects that must be exclusive, pass `Handle.Token()`, the job
id and the generation from which the task has held the range continuously, to
storage that rejects a write carrying a lower token than it has seen for the
key. Within one job a later holder always has a larger generation
([`sdk-go.md`](sdk-go.md#fencing-tokens)).

The guarantee assumes:

- **The database never loses a committed write.** After restoring the
  control-plane database to an earlier point, restart every control-plane
  replica (none may keep pre-restore assignments in memory) and keep the
  control plane unreachable to tasks for at least `lease_duration + 500ms`
  from when it last served before the restore, or stop the LEASED jobs' tasks
  first. The
  restored rows have forgotten fences raised after the snapshot, so otherwise a
  task holding a generation inside the restored history can be granted a lease
  on a range that another task still serves under its pre-restore lease, for
  up to `lease_duration`. Ranger narrows the rest: a task reporting a
  generation above the stored history, or an assignment the store does not
  hold under that generation (every LEASED publish carries a random
  `publish_id`, so a generation number reused after a restore is told
  apart), gets no lease (and drops its own), and a
  leader that sees the regression republishes every replica `PENDING` with
  every fence raised and waits out a lease.
- **Clock rates, not offsets, are bounded.** Task and database clocks may differ
  in rate by at most 1% over a lease, and the database clock does not jump.
- **Credentials are trusted** as described in [SECURITY.md](../SECURITY.md#leased-consistency-trust-model).

Three metrics show it working: `ranger_handoffs_in_flight` (gauge per job:
replicas currently `PENDING` or `REVOKING`), `ranger_handoff_duration`
(histogram, seconds from the generation that started a move to the one that
completed it, labeled `released_by` = `ack`, `expiry` or `dead`; mostly `ack`
when healthy) and `ranger_lease_publish_stale` (publishes refused because a
task judged dead had heartbeated since; the leader recomputes at once). The
generations a move publishes carry the reason `handoff`.
