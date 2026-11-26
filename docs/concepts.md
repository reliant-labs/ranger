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
hostname), plus an **incarnation**, a random value the Slicelet picks at every
process start. The incarnation lets Ranger tell a restarted task from a live
one, and makes a late `Deregister` from a dead process harmless to its
successor. A task has an `address` (where clients reach it, `host:port`), a
relative `capacity` (default 1), and optionally a zone and labels.

Incarnations of one `task_id` are **ordered by when the process started**:
the Slicelet sends its start time with every heartbeat, and a heartbeat from
an incarnation that started before the registered one is refused with
`superseded = true` — nothing about the task changes. A zombie process (an
old container still running on a partitioned node, a copy-pasted `task_id`)
therefore cannot flip the task back and forth; its Slicelet stops serving and
reports the error. Once the registered incarnation has been silent for
`task_ttl`, any incarnation may take the `task_id` over, so a replacement
whose clock runs behind its dead predecessor's is not locked out.

Tasks join a job by heartbeating. A task that stays silent for the job's
`task_ttl` is dropped and its slices are reassigned. When a control-plane
replica takes over a job (after a restart, a deploy, or the previous leader
dying), every task serving the current assignment gets one full `task_ttl` from
the takeover to heartbeat before it can be dropped: if the whole control plane
was down, the tasks could not heartbeat to anyone, and they kept serving. A task
that died just before a takeover is therefore noticed up to one `task_ttl`
later than usual.

## JobSpec bounds

Every `JobSpec` knob has a floor and a ceiling, checked when the spec is
written (`CreateJob`, `UpdateJob`; an out-of-range value is InvalidArgument),
so a typo cannot become an outage. The server-wide defaults in the `ranger`
config block are held to the same ceilings at startup.

| Field                                                                               | Bound                                                                                         | Why                                                                                     |
| ----------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `rebalance_interval`                                                                | 1s to 24h                                                                                     | below 1s the leader would rebalance (and fan out a full assignment) almost continuously |
| `task_ttl`                                                                          | above twice the server's heartbeat interval, at most 1h                                       | a dead task must lose its slices within the hour                                        |
| `history_limit`                                                                     | at most 10,000                                                                                | history is kept in Postgres, one full assignment per generation                         |
| `min_replicas`, `max_replicas`                                                      | at most 16                                                                                    | each replica multiplies the assignment's size and every task's work                     |
| `balancer_params` slices per task (`merge_`, `split_`, `bootstrap_slices_per_task`) | at most 10,000; total slices at most `max_total_slices`                                       | bounds the balancer's memory and the assignment's size                                  |
| `load_source_params.window` (slicelet)                                              | 1s to the server's `ranger.load_report_max_age` (default 5m)                                  | reports older than that are pruned, so a longer window would read nothing               |
| `load_source_params.timeout` (prometheus)                                           | below half the server's `lease_ttl` (default 3s)                                              | a slow load source must not cost the leader its lease                                   |
| `load_source_params.url` (prometheus)                                               | the host of the server's `prometheus_url`, or one listed in `ranger.prometheus_allowed_hosts` | the control plane is not a proxy to arbitrary internal addresses                        |

An `UpdateJob` mask may name `spec` (replacing the whole spec, which is then
validated) but not a path inside it such as `spec.task_ttl`: send the whole
spec.

## SliceKey: how keys become positions

Ranger shards a 63-bit key space, `[0, 2^63)`. A **SliceKey** is a position in
that space, carried as a `uint64`. The application never sends keys to Ranger;
it hashes them locally (clerk and slicelet do it for you) and Ranger reasons
only about ranges of positions.

**The default hash, `XXH64_63`, is specified exactly:**

> `SliceKey(key) = XXH64(key bytes, seed = 0) & (2^63 − 1)`

That is the low 63 bits of the 64-bit xxHash ([spec][xxh]) of the key's raw
bytes. Strings are hashed as their UTF-8 bytes, with no length prefix, no
terminator and no normalization. Any SDK, in any language, must produce
identical values for identical bytes, or its clerk will route keys to tasks
that do not own them. Verify an implementation against these vectors (from
`pkg/keyspace/keyspace_test.go`, `TestHashGolden`):

| Key (UTF-8 bytes)                               | SliceKey (hex)       |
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
proto `int64`), and `2^63` itself fits in a `uint64`, so the last slice's
exclusive end is representable. Slicer made the same choice.

A job can instead declare `HASH_FUNCTION_PREHASHED`: the application computes
SliceKeys itself and passes them to the `*Key` methods
(`Clerk.RouteKey`, `Slicelet.OwnsKey`, …); `keyspace.FromUint64` masks an
arbitrary `uint64` into the space. On a prehashed job, set
`rangerclient.Config.Prehashed` and the raw-bytes methods panic.

[xxh]: https://github.com/Cyan4973/xxHash/blob/dev/doc/xxhash_spec.md

## Slices and assignments

A **slice** is a contiguous range of the key space. An **assignment** is, for
one job at one **generation**, a partition of the whole space into slices, each
mapped to one or more task replicas.

On the wire an assignment is a sorted list of slice **start** points. Slice _i_
covers `[start_i, start_{i+1})` and the last slice runs to `2^63` exclusive.
The first start is always 0. Because only starts are stored, gaps and overlaps
cannot be expressed. The one rule to check is that starts strictly increase and
stay below `2^63`. Lookup is a binary search (`keyspace.Assignment.Find`).

Each replica of a slice is a `(task, since)` pair; see below.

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
generation exists, then every new one. A quiet stream carries a keepalive
every 15 seconds (`ranger.watch_keepalive_interval`), and a client that hears
nothing for three intervals redials. A watch of a deleted job ends with
NotFound.

Generations that change only the task table — an address or an incarnation,
with every key staying where it was — are published at most once per
`ranger.min_membership_publish_interval` (2s) per job; a faster change is
deferred, not lost.

## `Since` and continuity handles

Each replica carries `Since`: **the generation from which this task has
continuously held this slice's keys.** The control plane stamps it after every
balancer run (`keyspace.StampSince`): a replica that held the same keys across
the whole slice in the previous generation keeps its earlier `Since`; any other
replica gets the new generation. Splitting or merging slices around keys that
stay on the same task does not reset it. Losing a range and getting it back
does.

`Since` is what makes the Slicelet's **handle** work. A cache or a counter
that keeps state per key has a hazard that plain `Owns(key)` cannot see: the
key may leave this task and return between the start and the end of a request,
and the state in between was written by someone else. `Slicelet.Handle(key)`
captures `(generation, owned)` at the start of the request;
`Handle.Continuous()` later answers "has this key stayed with me, without
interruption, since?". It is true only if the task was serving the key when the
handle was taken and, in the newest assignment, is still a replica of the key's
slice with `Since` no later than the handle's generation. This is the paper's
`getSliceKeyHandle` / `isAssignedContinuously`. See
[`sdk-go.md`](sdk-go.md#guarding-externalized-results-with-handles).

## Imbalance and churn

**Imbalance** measures how uneven the load is over live tasks:

```
utilization(t) = load(t) / capacity(t)
imbalance      = max over tasks of utilization / mean over tasks of utilization
```

A perfectly balanced job has imbalance 1. A slice's load is split equally among
its replicas (matching a Clerk's uniform-random replica choice). Idle tasks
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

1. **Reassign** slices away from tasks that are no longer eligible (gone or
   draining), onto the coldest eligible task. These repairs are free (no budget).
2. **Replicate**: raise or lower each slice's replica count into
   `[min_replicas, max_replicas]`. Also free.
3. **Merge** adjacent cold slices while there are more than
   `merge_slices_per_task` slices per task, spending at most `merge_churn` of
   the key space.
4. **Weighted moves**: greedily apply the move (reassign, add replica or remove
   replica) off the hottest task with the best ratio of imbalance reduction to
   key churn, until `move_churn` of the key space is spent.
5. **Split** slices at least `split_hot_factor` times as hot as the mean slice,
   without changing owners, while there are fewer than `split_slices_per_task`
   slices per task. Splitting is what lets the next round's phase 4 move _part_
   of a hot slice.

Parameters go in `JobSpec.balancer_params`; an unknown name is rejected when the
job is created or updated, not silently ignored.

| Parameter                   | Default | Meaning                                                                                                                            |
| --------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `merge_slices_per_task`     | 50      | phase 3 runs while slices/tasks exceeds this                                                                                       |
| `split_slices_per_task`     | 150     | phase 5 runs while slices/tasks is below this                                                                                      |
| `merge_churn`               | 0.01    | phase 3 budget, fraction of key space                                                                                              |
| `move_churn`                | 0.09    | phase 4 budget, fraction of key space                                                                                              |
| `split_hot_factor`          | 2.0     | split a slice this many times hotter than the mean slice                                                                           |
| `bootstrap_slices_per_task` | 50      | slices per task for a brand-new job                                                                                                |
| `min_imbalance`             | 1.05    | minimum trigger for phases 3–5; with sample counts, phase 4 aims halfway from the effective trigger to 1                           |
| `noise_aware`               | true    | when load reports carry sample counts, raise the trigger above what sampling noise alone produces, and skip moves decided on noise |
| `noise_margin`              | 1.5     | how many times the expected noise excess the trigger sits above 1 (0 turns noise awareness off)                                    |
| `min_improvement`           | 0.01    | minimum relative improvement to keep paid work above the trigger; a move can also reduce overall spread at an unchanged peak       |
| `max_total_slices`          | 300,000 | cap on the job's total slice count, whatever the per-task parameters say (at most `keyspace.MaxWireSlices`)                        |

The per-task slice parameters (`merge_`, `split_`, `bootstrap_slices_per_task`)
are capped at 10,000 (`balancer.MaxSlicesPerTask`); a spec outside the bounds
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

The other built-in is `uniform`: equal-width slices, no load input. It is the
baseline and a safe choice if your load cannot be measured. A job with no load
reports at all behaves like it too (load proportional to key-space width).

Balancers are pluggable: a third-party balancer is a package that calls
`balancer.Register` from `init` and is blank-imported into the server. To try
one without a database, drive it with `pkg/balancer/sim` (see
[`sdk-go.md`](sdk-go.md#testing-balancers-in-the-simulator)).

How fast does a skew balance, and where does it stop? `ranger sim` throws
load skews at a balancer and reports rounds to equilibrium, the plateau against
its theoretical lower bound, churn and oscillation:
[`simulation.md`](simulation.md).

## Load

A Slicelet counts the cost you give `RecordLoad(key, cost)` per slice and sends
it with its next heartbeat. The unit is yours: pass 1 per request for request
rate, or bytes, or CPU-seconds. Only keys the task owns count; a request for a
key it does not own is counted in `Slicelet.Misrouted()` instead, because its
load belongs to whoever owns the key and charging it here would make the slice
look hot on the wrong task.

Load is reported against slice boundaries of the generation the task measured
under, and the control plane re-projects it onto the current slices (uniform
density inside a reported range; unreported keys assume the mean density).

The balancer sees load **over a window**, not one heartbeat. Every heartbeat's
report is kept (pruned after `ranger.load_report_max_age`, 5m by default), and
the default `slicelet` load source sums each task's reports over the job's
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
(`SliceLoad.samples`), and the noise-aware balancer will not act on imbalance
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
no expiry in the default mode. A Clerk keeps routing; a Slicelet keeps
answering `Owns`. A restarted application with Ranger still down starts with no
assignment (`Owns` is false, `Route` is not ok), so decide what your service
does then. The kvcache example answers 421 for everything until the first
assignment arrives.

## Consistency mode

**v0.1 is eventually consistent**, as Slicer's production default. Assignments
propagate asynchronously, so during a move the old and new owner may briefly
_both_ believe they own a slice, and a clerk may route to either. Ranger
narrows the window and gives you tools (`Owns`, `Handle.Continuous`, the
`OnChange` release callback), but cannot close it. Applications that need
at-most-one ownership must tolerate or detect the overlap themselves.

`CONSISTENCY_MODE_LEASED` is reserved on the wire and in `JobSpec`, but not
implemented: a task would serve a slice only while holding a lease for
`(slice, generation)`, with two-phase moves. See the roadmap in the
[README](../README.md#features).
