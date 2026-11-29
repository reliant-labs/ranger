# Leased consistency (`CONSISTENCY_MODE_LEASED`)

Status: **design, accepted for v0.2**. Implementation must follow this
document; a change to a safety argument below changes this document first.

## Goal

For a job created with `consistency: CONSISTENCY_MODE_LEASED`:

> No task serves a key unless the assignment, as the control plane last
> decided it, lets that task serve it. With `max_replicas = 1`, at most one
> task serves any key at any instant.

"Serves" means: `Rangelet.Owns(key)` returns true and `Handle.Continuous()`
holds. Applications that only act on keys when those return true get
exclusive ownership, subject to the fencing caveat at the end.

The eventual mode (`EVENTUAL`, the default) is unchanged in behavior and on
the wire.

### Not goals

- Per-key leases. Slicer rejected them (a lease manager scaling with key
  count); so do we.
- A separate lock service. Postgres is still the only dependency.
- Fail static for servers. A LEASED task that cannot renew its lease stops
  serving after the lease runs out. This is the price of exclusivity, the
  same one Slicer pays (it keeps leases alive through Chubby, a separately
  replicated service; ours live in Ranger's Postgres). Routers stay fail
  static in both modes.

## Rejected alternatives

| Alternative | Why not |
| --- | --- |
| Slicer's three leases (job, guard, bridge) | Guard + bridge make the whole job's assignment the unit of handoff; the bridge exists only to keep unchanged slices serving. Per-replica states (below) give the same "only moving ranges pause" property with one mechanism and no extra lease objects. |
| Lease per (range, generation) row in Postgres | Hundreds of thousands of rows rewritten per generation; the heartbeat already is a per-task write, so a per-task lease costs nothing new. |
| Leader-granted leases (assigner pushes grants) | Couples serving to the assigner's liveness and leader failover. Heartbeats go to any replica and only need the database. |
| Wall-clock lease expiry on the client | Clock skew between task and server breaks safety. The client anchors expiry to its own monotonic clock at send time (below). |

## Mechanism

Three parts: **per-task leases** carried by heartbeats, **per-replica states**
on the existing wire, and a **two-phase move** driven by a pure reconcile
function in the assigner.

### 1. Per-task lease, granted by the heartbeat

`HeartbeatResponse` gains (additive fields):

```proto
message Lease {
  // How long the task may serve, measured from when it SENT the request.
  google.protobuf.Duration valid_for = 1;
  // The task may serve only from an assignment of at least this
  // generation (its "fence"). Never decreases for a task row.
  uint64 min_generation = 2;
}
Lease lease = 5;  // set only for LEASED jobs
```

and `HeartbeatRequest` gains `bool lease_aware = 12`. A LEASED job refuses
(FailedPrecondition) a heartbeat that is not `lease_aware`, so an old SDK can
never join a LEASED job and silently serve without leases.

**Client rule.** The Rangelet notes its monotonic clock `t_send` immediately
before sending a heartbeat. On success it sets
`lease_expiry = t_send + valid_for × (1 − ρ)` (ρ = 0.01, clock-rate drift) and
`lease_min_gen = min_generation`. It may serve from its held assignment `A`
only while `now_mono < lease_expiry` and `A.generation ≥ lease_min_gen`.

**Server rule.** The heartbeat transaction writes `last_heartbeat_at = now()`
(the database clock, the only clock the control plane trusts) and returns the
task row's `lease_fence` as `min_generation`. Because `t_send` precedes the
database write in real time, the client's lease always ends before
`last_heartbeat_at + valid_for` by the database's clock (up to drift ρ).

`valid_for` is the job's `lease_duration` (new `JobSpec` field 14, default
⅔ × `task_ttl`, i.e. 10s). Validation: `lease_duration ≥ 2 × heartbeat
interval` (two renewals per lease) and `lease_duration + δ ≤ task_ttl`, with
δ = 500ms, so a task that misses its TTL has already lost its lease and its
ranges can be granted in one step.

### 2. Per-replica states (already reserved on the wire)

`RangeTable.replica_states` and `ReplicaState` exist since v0.1, with
`PENDING` and `REVOKING` reserved, and v0.1 readers already refuse an
assignment carrying them (fail static rather than serve wrongly). They now
mean:

| State | Task may serve? | Router sends traffic? |
| --- | --- | --- |
| `ACTIVE` | yes (with a valid lease) | yes |
| `PENDING` | not yet; becomes `ACTIVE` in a later generation | yes, if no replica of the range is `ACTIVE` (the task will own the key within one handoff; it may wait briefly, see SDK) |
| `REVOKING` | **no** | no |

`keyspace.Replica` gains `State`. EVENTUAL jobs never publish a state other
than `ACTIVE`, so their encoding stays the empty `replica_states`.

`REVOKING` replicas are kept in the assignment so the handoff's state is
durable: a new assigner leader reconstructs every in-flight move from the
stored assignment plus the task rows, with no in-memory state.

### 3. Fences and release

Each `tasks` row gains:

- `lease_fence BIGINT NOT NULL DEFAULT 0`: the `min_generation` the next
  grant carries. Only ever increases.
- `fence_heartbeat_at TIMESTAMPTZ NULL`: the task's `last_heartbeat_at` at
  the moment the fence was last raised, i.e. the last grant that could
  still cover a generation below the fence.

The fence is raised (`lease_fence = max(lease_fence, G)`, snapshotting
`fence_heartbeat_at = last_heartbeat_at`) in exactly these places:

1. **Revocation.** In the same fenced transaction that publishes generation
   `G` in which task `t` has a `REVOKING` replica, for every such `t`. The
   tasks row lock serializes this with heartbeats: a heartbeat that commits
   first is captured by the snapshot, one that commits after returns the new
   fence.
2. **Registration and incarnation replacement.** When a heartbeat inserts a
   task row, returns a task from past its TTL, or replaces its incarnation,
   the fence becomes the job's latest generation. For a replacement the
   snapshot is the *previous incarnation's* `last_heartbeat_at`, so the new
   incarnation cannot be promoted while the old process might still hold a
   lease. (A lagging distributor replica can hand a restarted process an old
   generation that still lists its task ID; the fence makes that generation
   unusable.)
3. **History regression.** When the assigner republishes above high water
   after a database restore, it raises every task's fence to the new
   generation.

Two predicates on a task `t`, both evaluated **in the database** (by
`now()` of the reading transaction, never the assigner's clock):

- **dead(t)**: its row is gone, or
  `now() > t.last_heartbeat_at + lease_duration + δ`. No grant `t` ever
  received is still valid, whatever generation it covered.
- **released(t)**, meaningful only for a task holding a `REVOKING` replica
  (whose fence was therefore raised to at least the revoking generation):
  dead(t), or `t.applied_generation ≥ t.lease_fence` (it acknowledged: it
  installed an assignment at or past every revocation, and installing is
  what stops `Owns`), or `now() > t.fence_heartbeat_at + lease_duration + δ`
  (every grant that could cover a pre-fence generation has expired).

A replica that is `ACTIVE` in the published assignment is never judged by
`released`: its fence may be older than the move, so only `dead` lets it be
dropped without first passing through `REVOKING`.

The Rangelet also requires that the assignment's task entry carries **its own
incarnation** before treating a replica as its own.

### 4. Two-phase moves: one pure reconcile function

The balancer stays a pure function of a *target*: the assigner hands it the
previous assignment with `REVOKING` replicas removed and `PENDING` replicas
treated as owners. Its output is the new target `T`.

`keyspace.Reconcile(P, T, facts) *Assignment` turns the published assignment
`P` plus target `T` into the next assignment, segment by segment
(`Overlay`). `facts` answers `dead(t)`, `released(t)` and `cleared(t)` (t's
own registration fence is acknowledged or expired, i.e. no earlier
incarnation can still hold a grant). Per segment:

- A task in `T` that is `ACTIVE` in `P` stays `ACTIVE`.
- A task `ACTIVE` in `P` and absent from `T` is dropped if dead, otherwise
  becomes `REVOKING`.
- A task `REVOKING` in `P` and absent from `T` is dropped if released,
  otherwise stays `REVOKING`.
- A task in `T` that is not `ACTIVE` in `P` (absent, `PENDING`, or
  `REVOKING` and now wanted back) becomes `ACTIVE` iff, in the segment being
  computed, no other replica remains `REVOKING` and the task is cleared;
  otherwise `PENDING`. A pure addition (no replica leaving, within
  `max_replicas`) is therefore `ACTIVE` at once; a move is not.
- `Since` counts `ACTIVE` time only: it is reset whenever a replica becomes
  `ACTIVE` from any other state, so `Handle.Continuous` cannot span a
  revocation.

Reconcile is pure and lives beside the balancer, so the simulator and unit
tests drive it without a database.

The assigner runs it on every step of a LEASED job (load rebalance,
membership, and a new **handoff** trigger) and publishes when the result
differs. A move therefore takes two generations: `G` (old owner `REVOKING`,
new owner `PENDING`) and `G+k` (old dropped, new `ACTIVE`). Promotion is the
same call with an unchanged target once `released` turns true. While a job
has any non-`ACTIVE` replica, load rebalancing is skipped (membership repairs
still run), so moves never pile up.

**Acknowledgement is fast by construction.** A LEASED Rangelet sends a
heartbeat immediately (not on its schedule) after installing an assignment
in which it lost or gained anything. The heartbeat handler, seeing
`applied_generation` reach `lease_fence` on a LEASED job, notifies the job's
leader (`NotifyJob`, as for membership). The leader also arms a timer for the
earliest `fence_heartbeat_at + lease_duration + δ` among unreleased tasks, so
a dead or stuck owner is released by expiry without any event.

Expected unavailability of a moving range: watch propagation + one heartbeat
round trip + one publish (sub-second) when the old owner is healthy;
`lease_duration + δ` after its last heartbeat when it is not. Ranges that do
not move never pause.

## Safety argument (sketch; the simulation test below is the proof we ship)

Suppose task `y` serves key `k` at real time `τ` from assignment `A_y`, and
task `x ≠ y` also does from `A_x`, with `max_replicas = 1`.

1. Both hold valid leases and `ACTIVE` replicas of `k`'s range, with
   `A.generation ≥` their respective fences.
2. Published generations of a job are totally ordered and fenced by the job
   lease epoch, so take `A_x.generation < A_y.generation` w.l.o.g. In
   `A_y`, `y` is `ACTIVE` for `k`; follow the generations from `A_x` to `A_y`:
   at some generation `G`, `x` stopped being an `ACTIVE` replica of `k`
   (with one replica, `y` cannot be `ACTIVE` while `x` is). Reconcile either
   dropped `x` because it was dead — no grant of `x`'s was valid then, and
   `A_x` lists `x`'s old incarnation or is below the fence rule 2 sets when
   `x` comes back, so contradiction — or demoted it to `REVOKING`, raising
   `x`'s fence to `≥ G` in the publishing transaction.
3. `y` became `ACTIVE` in some generation `H ≥ G` only because `x` was
   released when `H` was computed:
   - by acknowledgement: `x` had installed `≥ G`, so `x`'s `Owns(k)` already
     answered from an assignment where it is not `ACTIVE`; a Rangelet never
     installs an older generation, so `x` cannot be serving from `A_x`. Contradiction.
   - by expiry: every grant `x` received before the fence rose was at or
     before `fence_heartbeat_at`, so each such lease ended by
     `fence_heartbeat_at + lease_duration` (database clock, drift-bounded);
     grants after it carry `min_generation ≥ G > A_x.generation` and do not
     cover `A_x`. `H` was computed after that expiry, and `y` installed `H`
     even later. Contradiction.
   - by row deletion: implies expiry.
4. Incarnations: a process with a different incarnation than the
   assignment's task entry serves nothing; a replacement incarnation is not
   cleared until its predecessor's grants have expired (fence rule 2).

The remaining hazard is the one every lease system has: a process paused
(GC, VM freeze) between checking `Continuous()` and acting can act after its
lease ended. Applications whose side effects must be exclusive pass a
**fencing token** to the storage they write: `Handle.Token()` returns
`(job_id, generation from which this task has continuously held the range)`;
a store that rejects writes carrying a lower token than it has seen for the
key closes the gap. The SDK docs must say this plainly.

## SDK changes (Go)

- `rangelet`: honors leases and states in LEASED jobs; `Owns`/`Handle` are
  false without a valid lease, for `PENDING` and `REVOKING`, and for an
  assignment that does not carry its incarnation. `OnChange` reports a range
  acquired only when it becomes `ACTIVE`, and released when it leaves
  `ACTIVE` or the lease lapses (and acquired again on renewal).
  New: `WaitOwns(ctx, key) (Handle, error)` waits (bounded by ctx) while the
  key's range is `PENDING` for this task, so a request routed to the incoming
  owner can wait out a handoff instead of bouncing. `Handle.Token()`.
  New metrics/accessors: `LeaseExpiry()`.
- `routing`: `Replica.State`; routes to `ACTIVE` replicas, else to `PENDING`,
  never `REVOKING`. EVENTUAL routing is unchanged.
- `rangertest` (the in-process fake control plane) supports LEASED jobs,
  including forcing a lease to lapse.

## Configuration

- `consistency` is fixed at job creation for v0.2: `UpdateJob` refuses to
  change it. (Converting a live job needs an all-tasks fence step; it can be
  added later without breaking anything.)
- `lease_duration` (JobSpec 14), validated as above; LEASED only.
- `max_replicas > 1` is allowed: the guarantee becomes "at most
  `max_replicas` tasks serve a key".

## Observability

Metrics: `ranger_handoffs_in_flight` (gauge, per job),
`ranger_handoff_duration_seconds` (histogram: from the generation that
revoked to the one that promoted, labeled `released_by=ack|expiry`),
`ranger_lease_renewal_failures` (Rangelet side), `ranger_range_unavailable_seconds`.
Generations published by reconcile carry reason `handoff`.

## Acceptance criteria

1. **Deterministic safety simulation** (`pkg/…/leasesim` or an extension of
   `pkg/balancer/sim`): an in-process control plane, N Rangelets and a fake
   clock (control-plane clock and per-task monotonic clocks with bounded
   drift), driven by a seeded scheduler that injects message delay, loss,
   reordering, partitions (task↔control plane), task pauses, crashes and
   restarts with the same TaskID, leader failover and lagging distributor
   replicas. Invariant checked at every step: no key is `Owns`-true on more
   than `max_replicas` tasks. Liveness check: with faults healed, every
   range is `ACTIVE` on some live task within a bound. Runs thousands of
   seeds in `task test` (short budget) and many more under a nightly/slow
   lane. A failing seed must reproduce exactly.
2. Store tests for the fence transitions against real Postgres (testkit),
   including the heartbeat-vs-publish race on the task row.
3. An e2e test (`e2e/`) with a LEASED job: kill -9 an owner, partition an
   owner, rolling restart — no double ownership observed by the test's
   probe, and recovery within `lease_duration + δ`.
4. `docs/concepts.md`, `docs/sdk-go.md`, `docs/design/architecture.md`
   (Consistency section, roadmap) and `SECURITY.md` updated; the
   `consistency LEASED is not implemented yet` validation is removed.
