# Hot-range replication (asymmetric key redundancy)

Status: **accepted, implemented** on `feat/hot-range-replication`.
Implementation must follow this document; a change to a rule below changes
this document first.
Builds on [architecture.md](architecture.md) (Replication), the weighted-move
balancer (`pkg/balancer/weightedmove`, the Slicer paper's §4.4.1, digested in
[../research/slicer-paper.md](../research/slicer-paper.md) §5 and §7) and the
replica states of [leased-consistency.md](leased-consistency.md).

## Goal

When one range is hotter than any task can serve — typically one hot key,
which no split can divide — the balancer gives that range more replicas, up
to `max_replicas`, and routers spread its requests over them. When it cools,
the extra replicas are removed. Both directions spend the churn budget, are
deterministic, and do not flap.

Replicas only make sense when any replica may serve any request for the range
(read-mostly data, caches, idempotent aggregation). That is why the feature is
**opt-in**: it is active only for jobs with `max_replicas > min_replicas`. The
default (1/1) is unchanged in behavior and on the wire.

### Not goals

- Write coordination between replicas. Ranger assigns; what replicas of one
  range do about shared state is the application's business, as in Slicer.
- Per-key replication. The unit is the range; Ranger never tracks keys.
- Zone-aware placement of replicas (v2; see Decision 9).

## What was there before

The wire has been replica-list-per-range since v0.1, `min_replicas` and
`max_replicas` exist, and weighted-move's phase 4 already considers Slicer's
"add a replica on the coldest task" and "remove the hottest task's replica"
moves when `max_replicas > 1`. The matrix in [../simulation.md](../simulation.md)
shows it: `hotkey-30` at 100 tasks plateaus at 30× the mean with one replica,
10× with three. Three things were missing, each measured on the v0.6.0
balancer (final assignment of each 60-round `/t100/r3` catalog run):

1. **Any range could gain a replica**, not only one too hot for a task. Phase 4
   adds a replica whenever halving a range's load is the best-weighted move.
   `hotrange/t100/r3` (a continuous hot spot that splitting fixes on its own)
   ended with **2,505 replicated ranges**; `zipf-0.8/t100/r3` with 384.
2. **Nothing removed a replica once a range cooled.** Phase 4 only removes a
   replica from the hottest task when that lowers the peak. After five moves
   of `hotspot-shift/t100/r3`'s hot spot, **2,203 ranges** still carried extra
   replicas: memory (every replica holds the range) and cache-warming cost for
   no load.
3. **Routers did not spread a hot key.** The Go Router picks uniformly by
   default, but `ranger extproc`, `ranger adapter` and the Python `LocalRouter`
   pick by rendezvous hashing of the key, so one key always reaches one
   replica: replicating a range whose load is one key relieved nothing, while
   the balancer, which models a range's load as split equally among its
   replicas, believed it had.

## Decisions

### Decision 1: hotness is per-replica load against the largest task's fair share

Let `T` be the job's total measured load, `C` the sum of task capacities and
`cmax` the largest task capacity. The **fair load** of the largest task is

```
F = T × cmax / C            (T / N with N equal tasks)
```

A range with load `L` on `R` replicas puts `L / R` on each replica (routers
spread it; Decision 6). The range is **hot** when `L / R > replicate_above × F`:
even the largest task, holding nothing else, would be above its fair share.
Reassigning cannot fix that (it moves the overload to another task); only a
split (if the load is spread over several keys) or another replica can.

Rejected:

| Alternative                                     | Why not                                                                                                                                                                                                          |
| ----------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Range load against the mean _range_ load        | That is phase 5's split criterion. With 50 ranges per task a range 50× the mean range still fits one task exactly; replicating it buys nothing.                                                                  |
| An absolute load threshold                      | Load units are application-defined (requests, bytes, CPU-seconds) and rates change with traffic. A relative threshold means the same thing for every job.                                                        |
| The fair share of the _mean_ or smallest task   | With unequal capacities a range above the small tasks' share still fits a large task, which reassignment already uses. Only when no task can hold it is a replica needed.                                        |
| Hotness from imbalance alone (Slicer as stated) | It is what produced the sprawl above: the add-replica move competes with reassignment on weight alone, so ranges get replicas whenever halving them is convenient, though a reassign or a split would have done. |

### Decision 2: add replicas in phase 4, only to hot ranges

Phase 4 keeps Slicer's three candidate moves per range on the hottest task
(reassign to the coldest task, add a replica there, remove the hottest task's
replica) and its weight, benefit / churn. The add-replica candidate is
generated only while the range is hot (`L / R > replicate_above × F`) and
below `max_replicas`. The destination is the coldest task not already serving
the range, as for every phase 4 move. Several replicas can be added to one
range in one round: after each, phase 4 re-evaluates and the range's other
replicas may still be the hottest tasks.

`replicate_above` defaults to **1.0**. A lower value replicates warm ranges
too (0 is Slicer's ungated behavior); a higher one tolerates a hot-key
plateau of that many times the fair share before paying for a replica.

### Decision 3: remove replicas when the range has cooled, with hysteresis

Every load-driven round, **before** the imbalance trigger is evaluated, a
cooling step looks at every range above `min_replicas` and removes one
replica at a time while

```
L / (R − 1) ≤ unreplicate_below × F
```

i.e. while the range would still be far from hot after the removal.
`unreplicate_below` defaults to **0.5** and must be below `replicate_above`
(or 0, which disables cooling). The replica removed is the one on the most
utilized task (highest index on ties, as repair does). Ranges are visited in
ascending order of their post-removal load per replica, so the clearly cold
ones go first when the budget binds. Cooling runs before the round's
imbalance is evaluated: if moving a removed replica's share onto the others
pushes a task over the trigger, phases 3–4 of the same round correct it, and
they can never correct it by re-adding the replica (the range is not hot).
An earlier draft skipped removals that would push a remaining replica's task
above phase 4's stopping point; rejected, because it pinned cooled ranges
replicated whenever their other replicas sat on ordinary, mean-loaded tasks.

Phase 4's own remove-replica move stays (it is Slicer's way of pushing load
off the hottest task onto a range's other replicas), but is generated only if
it leaves the range not hot (`L / (R − 1) ≤ replicate_above × F`).

**No flapping, by construction.** Under constant load a range gains a
replica only when `L / R > X·F` and loses one only when `L / (R−1) ≤ Y·F`, with
`Y < X`. Right after a gain the removal test reads `L / R > X·F > Y·F`: false.
Right after a removal the gain test reads `L / (R−1) ≤ Y·F < X·F`: false. Load
or `F` (which moves with total load) must change by more than `X / Y` (2× by
default) to reverse a decision. Every replica count in `[L / (X·F), L / (Y·F)]`
is stable, which is what a hysteresis band means: a range that cooled from
8 replicas may settle at 6 where a fresh one would have stopped at 3.

The cooling step runs when the round's imbalance is below the trigger too
(that is exactly when a hot spot has gone), but not on membership-only
rounds, and **not when the job has no measured load**: a failed load source
must not strip a hot key of its replicas (fail static). With sample counts
(noise-aware mode) a range's load is taken at its upper confidence bound
`L + noise_margin × √max(samples, 1) × u`, `u` being the job's mean load per
sample: `L × (1 + noise_margin / √samples)` for a well-measured range, so a
quiet, noisily measured range is not unreplicated on a low sample, and
`noise_margin` samples' worth for a range that saw no request at all, so a hot
key that went silent still is. (Skipping zero-sample ranges, the first draft,
kept a silent key replicated forever.)

Rejected:

| Alternative                                      | Why not                                                                                                                                                                                               |
| ------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| One threshold, no band                           | A range whose load sits at the threshold gains and loses a replica on alternate rounds, each time paying churn and cache warm-up.                                                                     |
| Time-based cool-down (keep replicas N rounds)    | Needs state the balancer does not have (it is a pure function of the previous assignment and the load) and a second knob that still does not stop a load-level flap.                                  |
| Remove only through phase 4 (Slicer as stated)   | Phase 4 runs only above the trigger and only on the hottest task, so a cooled range on an ordinary task keeps its replicas forever: the 2,203 ranges above.                                           |
| Cool inside phase 5, when a split halves a range | The halves' loads are guesses (uniform density within the measured range) until the next report. Dropping a replica from the half that turns out to hold the hot key undoes the replication it needs. |

### Decision 4: replicate first, then let splits refine (no "split first")

Slicer replicates in phase 4 and splits in phase 5 of the same round; so does
Ranger. The alternative, replicating a range only once splitting cannot divide
it further (one key wide, or the split cap reached), was rejected: from
reports at range granularity the balancer cannot tell one hot key from a hot
spread of keys, and isolating one key by midpoint splits takes about ten
splits per round over several rounds (each round's split is judged on the
uniform-density guess; only the next report shows where the load really is).
A `hotkey-30` job would sit at 30× its fair share for those rounds. Replicating
at once costs little: a new replica's churn is the range's width, and hot
ranges are narrow. A continuous hot spot that splitting fixes ends up split
_and_ briefly replicated; the next rounds' measurements show the halves cool,
and Decision 3 removes the extra replicas.

The same holds while phase 5 isolates a single hot key: every round it halves
the key's range until it is under twice the mean range load or one key wide
(about 15 halvings a round with 4 ranges per task in the unit tests, 11 for
`hotkey-30` at 100 tasks), each half inheriting the replicas, and the next
round's cooling step takes the extra replicas off the cold pieces. That is
`log2(width) / halvings-per-round` rounds — 4 to 15 in the tests — of tiny
removals (key churn of order 10⁻⁴ or less), after which nothing changes.
Meanwhile the assignment carries the pieces: up to 2,048 replicated ranges
for `hotkey-30` with eight replicas, all bounded by `split_ranges_per_task`
and `max_total_ranges`. Splitting a replicated range into halves with fewer replicas was
rejected for the reason in Decision 3: the halves' loads are guesses.

### Decision 5: replicas cost churn, and share the move budget

Churn accounting is weighted-move's, extended:

- Adding a replica costs the range's width: the new replica must load every
  key of the range (a cache miss per key), which is key churn in the paper's
  sense. It is budgeted from `move_churn` like any phase 4 move.
- Removing a replica costs `width / R`, the share of the range's routing that
  moves to the remaining replicas (which already serve those keys).
- The cooling step spends from `move_churn` first; phase 4 gets what is left.
  The budget is shared so that a job's per-round churn stays bounded by
  `move_churn` (+ `merge_churn`) whatever mix of moves it makes.
- Phases 1–2 (repairing lost replicas, enforcing `[min_replicas,
max_replicas]`) stay free: they are forced, not chosen.

A replica counts toward its task's load as `L / R`, the equal split, in every
phase. Moving a replica (reassigning one of a replicated range's tasks) is
phase 4's ordinary reassign candidate and keeps `R`.

### Decision 6: routers spread load-replicated ranges uniformly

The balancer's model — a range's load divides equally among its replicas — is
only true if routers make it true. For a range whose load is a handful of keys
that needs **per-request** uniform choice: rendezvous hashing per key keeps
each key on one replica and spreads a range's load only statistically, over
many keys.

But affinity is valuable where replicas exist for availability
(`min_replicas > 1`): a key that always reaches the same replica hits a warm
cache. So the policy is per range:

- The assignment carries the job's **`min_replicas`** (new
  `Assignment.min_replicas`, field 12; adapter `RoutingTable.min_replicas`,
  field 7). A range whose routable replicas outnumber it is
  **load-replicated**: everything above `min_replicas` exists because the
  range was hot (Decisions 2–3; phases 1–2 only enforce the bounds).
- Routers choose among a load-replicated range's replicas with a **hot picker**,
  uniform random by default, and among every other range's replicas with
  their picker as before (Go Router: `UniformRandom`; extproc, adapter and
  `LocalRouter`: rendezvous).
- The hot picker is explicit configuration everywhere: Go
  `routing.Config.HotPicker`; extproc per job, `hot_picker: random |
rendezvous`; adapter `--hot-picker random|rendezvous`, reported by
  `GetStatus`; Python `LocalRouter(hot_picker=...)`, which must match the
  adapter's, like `picker`. A deployment where affinity beats spreading (an
  LLM's per-session KV cache, where a session reaching a second replica
  recomputes its prefix) sets `rendezvous`, or keeps `max_replicas = 1`.
- `min_replicas = 0` on the wire (an older control plane) means unknown: no
  range is load-replicated, and every router behaves exactly as before.
  An older router ignores the field: the Go Router still spreads (its default
  picker is uniform), the rendezvous ones still keep a hot key on one replica.

Rejected:

| Alternative                                                   | Why not                                                                                                                                                                                                                                                                                                                |
| ------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Rendezvous everywhere (status quo for extproc/adapter)        | A single hot key never spreads; replication relieves nothing for exactly the workload it exists for, and the balancer's equal-split model is wrong for it.                                                                                                                                                             |
| Uniform everywhere                                            | Throws away key affinity on every `min_replicas > 1` range, i.e. multiplies cache footprint by `min_replicas` for jobs that never asked for spreading.                                                                                                                                                                 |
| Routers detect hot keys themselves (per-key counters)         | Per-key state in every router, unbounded in the key count, and routers would disagree on which keys are hot. The balancer already decided which ranges are hot; the assignment is the one place every router reads.                                                                                                    |
| An explicit per-range "spread" column on the wire             | Equivalent under the rules above (a range is above `min_replicas` exactly when the balancer replicated it for load) at the cost of a new column every reader, encoder, `Overlay` and `Reconcile` path must carry. One scalar is enough; a future balancer that adds replicas for other reasons can still add a column. |
| Power-of-two-choices as the default hot picker                | Needs per-replica outstanding-request counts that routers in different processes do not share; under even load it is uniform anyway. It is a fine custom `HotPicker` for the Go Router.                                                                                                                                |
| Rendezvous on (key, request id) or a salted top-k of replicas | Either equals uniform for a single hot key, or spreads it over fewer replicas than the balancer assumed.                                                                                                                                                                                                               |

`min_replicas` is the value the assignment was published with. If a job's
`min_replicas` changes and nothing else does, routers learn it with the next
published generation; until then they treat ranges by the old value, which is
safe in both directions (spread or affinity, never misrouting).

### Decision 7: load attribution

Each replica reports the load it served for its own range bounds; the load
profile sums overlapping reports, so a range's load is the sum over its
replicas whatever the split. Router-side load (`router` load source) counts
each request once at the router that sent it, against the range, not the
replica: the same total. The balancer never needs per-replica measurements:
it assumes equal shares (Decision 6 makes that true), and a replica on a slow
task shows up as that task's other ranges being moved away, as before.

### Decision 8: `min_replicas`, `max_replicas` and LEASED jobs

- `min_replicas` is the floor; cooling never goes below it. Replicas above it
  are load replicas. The effective bounds stay `min(min_replicas, N)` and
  `min(max_replicas, N)` with `N` tasks.
- **LEASED**: each extra replica is another lease holder, so a hot key may be
  served by up to `max_replicas` tasks at once, which is exactly the
  documented LEASED guarantee for `max_replicas > 1` ("at most `max_replicas`
  tasks serve a key"). Adding a replica is a pure addition: `Reconcile` makes
  it `ACTIVE` at once, no handoff. Removing one makes it `REVOKING` until it
  releases; the remaining replicas keep serving throughout. Neither touches
  `Reconcile`: the balancer only ever proposes target sets within
  `max_replicas`, which is all the safety argument needs. A LEASED job that
  wants exclusive ownership keeps `max_replicas = 1`.

### Decision 9: zones are v2

Tasks carry a zone. Preferring a zone that does not yet hold the range when
choosing a new replica's task would make hot-range replicas double as
zone redundancy. It is deferred: phase 4 picks the coldest task, and choosing a
slightly warmer task in another zone needs a rule for how much imbalance a
zone is worth, which wants its own design and measurements. The wire needs
nothing new for it.

## Parameters (weighted-move `balancer_params`)

| Parameter           | Default | Range                                  | Meaning                                                                                                                  |
| ------------------- | ------- | -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `replicate_above`   | 1.0     | [0, 1e6]                               | A range may gain a replica while its load per replica exceeds this × the fair load of the largest task. 0: any range.    |
| `unreplicate_below` | 0.5     | 0, or [0, `replicate_above`) exclusive | A range above `min_replicas` loses a replica while its load per replica _after_ the removal is at most this × that load. |

Both only matter when `max_replicas > min_replicas`.

## Observability

- `AssignmentStats.reason` counts the round's replica changes
  ("replicated N, unreplicated M").
- `ranger sim` reports, per run, the final number of load-replicated ranges
  and the most replicas any range has; the trace has them per round.

## Test plan

- Balancer unit tests: hot range gains replicas up to `max_replicas` and no
  further; a warm range does not; a cooled range loses them down to the band,
  never below `min_replicas`; no flapping when load sits at either threshold;
  removals and additions stay within `move_churn`; unmeasured load and
  membership-only rounds keep replicas; determinism; `CheckResult` on every
  result.
- Simulator: a hot key that cools (`hotkey-cooling`), and `hotkey-30` with
  `max_replicas` 8, against `max_replicas` 1: imbalance bounded by
  `hottestShare × N / R` with replication, `hottestShare × N` without; replica
  counts back to the band after cooling; no oscillation.
- Routing: Go, extproc, adapter and Python pick uniformly among a
  load-replicated range's replicas and by their picker otherwise; Go/Python
  conformance vectors carry `min_replicas`.
- Integration: the real assigner on Postgres replicates a hot key and
  unreplicates it when the load goes; a LEASED job never has more than
  `max_replicas` tasks owning a key while that happens.

## Results

Measured with `ranger sim` (100 tasks, 60 rounds, weighted-move defaults);
the full matrix is in [../simulation.md](../simulation.md#hot-range-replication).

| Scenario                         | max_replicas | Final imbalance (bound) | Ranges replicated at the end (v0.6.0) | Peak replicas |
| -------------------------------- | ------------ | ----------------------- | ------------------------------------- | ------------- |
| `hotkey-30`                      | 1            | 30.01 (30.00)           | 0                                     | 1             |
| `hotkey-30`                      | 3            | 10.01 (10.00)           | 1 (3)                                 | 3             |
| `hotkey-30`                      | 8            | 3.75 (3.75)             | 1                                     | 8             |
| `hotkey-cooling` (cools at 30)   | 8            | 1.04 (1.00)             | 0                                     | 8             |
| `hotrange` (splittable hot spot) | 3            | 1.05 (1.00)             | 0 (2,505)                             | 3             |
| `hotspot-shift`                  | 3            | 1.05 (1.00)             | 0 (2,203)                             | 3             |
| `zipf-0.8`                       | 3            | 1.05 (1.00)             | 2 (384)                               | 3             |

Every `max_replicas = 1` row of the catalog is unchanged, number for number:
with one replica neither the gate nor the cooling step can act. The `/r3`
rows reach the same imbalance as before; some (`zipf-0.8`, `scale-out`,
`failure`) spend more key churn to get there (3.8% instead of 2.1%), because
reassigning a warm range costs the same width as replicating it but no longer
loses to it on weight. In exchange the job does not carry hundreds of
replicas it does not need.

Through the real control plane (`TestHotRangeReplication`, 6 tasks, a key
taking 40% of 20,000 requests/s): the key's range reaches 3 replicas in the
first rebalance and requests spread over all three; imbalance falls from 2.6
to 1.15–1.19 and holds; one round after the key cools, no range is
replicated. A LEASED job does the same once its bootstrap leases are active,
and no more than 3 tasks ever own the key at once.
