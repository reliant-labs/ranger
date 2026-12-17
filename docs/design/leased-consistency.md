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
- LEASED for applications that do not check `Owns`. The guarantee is
  delivered by the server's own `Owns`/`WaitOwns` checks; nothing in front of
  the app can supply it. `ranger sidecar` (a Rangelet run for an unmodified
  app) therefore refuses LEASED jobs (`ErrLeasedJob`, before registering; also
  on a LEASED assignment after registration), and Envoy-only deployments get
  EVENTUAL affinity. `ranger extproc` routes LEASED jobs whose backends embed
  the Rangelet: ACTIVE replicas, else PENDING, never REVOKING. Rejected:
  letting the sidecar hold leases for an app that ignores them (exclusivity
  claimed, not provided; see `design/envoy.md`, Decision 7).
- Fail static for servers. A LEASED task that cannot renew its lease stops
  serving after the lease runs out. This is the price of exclusivity, the
  same one Slicer pays (it keeps leases alive through Chubby, a separately
  replicated service; ours live in Ranger's Postgres). Routers stay fail
  static in both modes.

## Rejected alternatives

| Alternative                                    | Why not                                                                                                                                                                                                                                                  |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Slicer's three leases (job, guard, bridge)     | Guard + bridge make the whole job's assignment the unit of handoff; the bridge exists only to keep unchanged slices serving. Per-replica states (below) give the same "only moving ranges pause" property with one mechanism and no extra lease objects. |
| Lease per (range, generation) row in Postgres  | Hundreds of thousands of rows rewritten per generation; the heartbeat already is a per-task write, so a per-task lease costs nothing new.                                                                                                                |
| Leader-granted leases (assigner pushes grants) | Couples serving to the assigner's liveness and leader failover. Heartbeats go to any replica and only need the database.                                                                                                                                 |
| Wall-clock lease expiry on the client          | Clock skew between task and server breaks safety. The client anchors expiry to its own monotonic clock at send time (below).                                                                                                                             |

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
  // The job the grant is for. A grant covers only assignments of this job
  // id, so a job deleted and recreated under the same name cannot have one
  // job's grant cover the other's assignment.
  string job_id = 3;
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

**Server rule.** The heartbeat transaction writes
`last_heartbeat_at = GREATEST(last_heartbeat_at, now())` (the database clock,
the only clock the control plane trusts) and returns the task row's
`lease_fence` as `min_generation`. Because `t_send` precedes the transaction's
start (`now()`) in real time, the client's lease always ends before
`last_heartbeat_at + valid_for` by the database's clock (up to drift ρ).
`GREATEST` matters: `now()` is the transaction's _start_ time, so of two
concurrent heartbeats of one task the one that started later can commit
first; a plain assignment would then move `last_heartbeat_at` backwards
below a grant already handed out.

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

| State      | Task may serve?                                 | Router sends traffic?                                                                                                    |
| ---------- | ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `ACTIVE`   | yes (with a valid lease)                        | yes                                                                                                                      |
| `PENDING`  | not yet; becomes `ACTIVE` in a later generation | yes, if no replica of the range is `ACTIVE` (the task will own the key within one handoff; it may wait briefly, see SDK) |
| `REVOKING` | **no**                                          | no                                                                                                                       |

`keyspace.Replica` gains `State`. EVENTUAL jobs never publish a state other
than `ACTIVE`, so their encoding stays the empty `replica_states`. A LEASED
job's assignments **always** carry `replica_states`, and encode an active
replica as `REPLICA_STATE_LEASED_ACTIVE` (4), never `ACTIVE` (1): a LEASED
assignment holds only states 2, 3 and 4, which is what marks it as LEASED
(`keyspace.Assignment.Leased`) and what makes every v0.1 reader refuse it
(fix 12). A Rangelet therefore knows from the
assignment alone, before its first heartbeat has returned, that it must not
serve without a lease and must check its incarnation; deriving the mode from
the heartbeat response would leave a window in which a restarted process
serves its predecessor's ranges from an assignment it watched before it
registered.

`REVOKING` replicas are kept in the assignment so the handoff's state is
durable: a new assigner leader reconstructs every in-flight move from the
stored assignment plus the task rows, with no in-memory state.

### 3. Fences and release

Each `tasks` row gains:

- `lease_fence BIGINT NOT NULL DEFAULT 0`: the `min_generation` the next
  grant carries. Only ever increases.
- `fence_heartbeat_at TIMESTAMPTZ NULL`: the task's `last_heartbeat_at` at
  the moment the fence was last raised, i.e. the last grant that could
  still cover a generation below the fence. NULL: no grant ever could
  (the row was inserted with the fence).
- `predecessor_heartbeat_at TIMESTAMPTZ NULL`: the last `last_heartbeat_at`
  of an earlier incarnation that could serve, i.e. the last grant any
  _earlier serving-capable process_ under this task ID could hold. NULL:
  none.
- `active_incarnation TEXT NULL`: the latest incarnation a published
  assignment listed with an `ACTIVE` replica, written by the publishing
  transaction (fix 17b). A replacement snapshots the predecessor (and
  advances `fence_heartbeat_at`) only when the replaced incarnation is this
  one: an incarnation never `ACTIVE` anywhere served nothing.

Write `gap = lease_duration + δ` (δ = 500ms). The fence is raised
(`lease_fence = max(lease_fence, G)`, snapshotting
`fence_heartbeat_at = last_heartbeat_at`) in exactly these places:

1. **Revocation.** In the same fenced transaction that publishes generation
   `G` in which task `t` has a replica that is _newly_ `REVOKING` (it was
   not `REVOKING` for that key in the previous generation), for every such
   `t`. The tasks row lock serializes this with heartbeats: a heartbeat that
   commits first is captured by the snapshot, one that commits after returns
   the new fence. A task that stays `REVOKING` is not re-fenced: re-raising
   would push `fence_heartbeat_at` forward at every publish and an
   unresponsive owner would never be released by expiry.
2. **Registration, incarnation replacement and lapse.** When a heartbeat
   inserts a task row, replaces its incarnation, or arrives more than `gap`
   after the row's previous heartbeat (every grant the task held has
   lapsed), the fence becomes `max(lease_fence, latest generation)`, the
   latest generation read _after_ the row lock is held. The snapshot is the
   row's previous `last_heartbeat_at` (NULL for an insert), and a
   replacement also sets `predecessor_heartbeat_at` to it — except that a
   replacement of an incarnation that was never `ACTIVE` keeps both
   snapshots as they were (fix 17b). The lapse rule is
   what makes a task that was dropped as dead unable to resume serving an
   assignment it still holds: that assignment is below the generation that
   dropped it, which is at or below the new fence. The lapse is judged at
   the moment the heartbeat holds the row lock (`clock_timestamp()` in the
   UPDATE), **not** at its transaction's start (`now()`): a publish that
   started later but locked the row first may have judged the task dead at
   its own start, and a "not lapsed" verdict taken at an earlier instant
   would hand out a grant still covering the assignment the task was just
   dropped from. In general, a claim that something has _expired_ may be
   evaluated at any earlier instant (it stays true), but a claim that it has
   _not_ expired, when safety depends on it, must be evaluated after the
   lock that orders it against the claims of others. (The v0.1 "back from past
   its TTL" membership signal is kept as is; the lease rule uses `gap`,
   because the assigner may drop a dead task before its TTL.) An insert also
   takes a transaction-scoped advisory lock shared with the publish
   transaction (below), because a missing row has nothing to lock.
3. **History regression.** When the assigner republishes above high water
   after a database restore, it raises every task's fence to the new
   generation in the same transaction.

Predicates on a task `t`, evaluated from the row with ages computed **in the
database** (`now()` of the reading transaction, never the assigner's clock):

- **dead(t)**: its row is gone, or `now() > t.last_heartbeat_at + gap`. No
  grant `t` ever received is still valid, whatever generation it covered.
- **cleared(t)**: `predecessor_heartbeat_at` is NULL or
  `now() > predecessor_heartbeat_at + gap`: no earlier process under the
  task ID can still hold a grant. Only expiry clears a replacement: an
  acknowledgement by the new process says nothing about the old one.
- **released(t)**, meaningful for a task whose fence was raised at or after
  the generation that took its replica out of `ACTIVE`: dead(t), or
  `now() > t.fence_heartbeat_at + gap` (NULL counts as expired: every grant
  that could cover a pre-fence generation has expired), or
  `t.applied_generation ≥ t.lease_fence` **and** cleared(t) (the process
  acknowledged: it installed an assignment at or past every revocation, and
  installing is what stops `Owns`; and no predecessor process is left that
  did not).

A replica that is `ACTIVE` in the published assignment is never judged by
`released`: its fence may be older than the move, so only `dead` lets it be
dropped without first passing through `REVOKING`.

`dead` is the one fact that can turn false again: a silent task can come
back. So the publish transaction **re-checks it**: for every task the new
generation drops from `ACTIVE` because it was judged dead, it locks the row
(and takes the job's advisory lock exclusively, against a concurrent
re-registration of a deleted row) and refuses the publish (`ErrStale`; the
assigner recomputes at once) unless the row is still gone or still past
`gap`. The other facts are stable once true: an acknowledgement is a fact
about a process that never installs an older generation, and an expiry is
followed by a fence that the lapse rule only raises.

The Rangelet also requires that the assignment's task entry carries **its own
incarnation** before treating a replica as its own.

**Deregistration** in a LEASED job is the task saying it has stopped
serving: the Rangelet drops its own lease (`Owns` turns false) before it
sends `Deregister`. The store deletes the row only when `cleared(t)`;
otherwise (a predecessor's grant may still run) it marks the row
`DRAINING` and leaves it to expire, so a deleted row, which `dead` trusts,
never hides a live predecessor.

### 4. Two-phase moves: one pure reconcile function

The balancer stays a pure function of a _target_: the assigner hands it the
previous assignment with `REVOKING` replicas removed and `PENDING` replicas
treated as owners (`keyspace.Target`). Its output is the new target `T`.

`keyspace.Reconcile(P, T, facts)` turns the published assignment `P` plus
target `T` into the next assignment, segment by segment (`Overlay`), merging
adjacent segments whose replica lists end up identical. `facts` answers
`dead(t)`, `released(t)` and `cleared(t)`.

A replica of task `x` in `P` _belongs to the process named in `P.Tasks[x]`_.
When `T.Tasks[x]` names another incarnation, `x`'s state in `P` is the old
process's: for the new process it counts as "not `ACTIVE` in `P`", and the
slot it occupies is unreleased until `released(x)` (whose clauses all imply
the old process's grants have ended). Per segment:

- A task in `T` that is `ACTIVE` in `P` (same incarnation) stays `ACTIVE`.
- A task `ACTIVE` in `P` and absent from `T` is dropped if dead, otherwise
  becomes `REVOKING` (whatever its incarnation: `dead` is about every
  process under the task ID, since a replacement's heartbeats are later than
  its predecessor's and rows are deleted only when cleared).
- A task `REVOKING` or `PENDING` in `P` and absent from `T` is dropped if
  released, otherwise becomes (or stays) `REVOKING`. `PENDING` is included because a `PENDING` replica
  may be a task that was `REVOKING`, wanted back, and blocked: it can still
  hold an older generation in which it was `ACTIVE`, so dropping it
  unreleased would let a third task in.
- A task in `T` that is not `ACTIVE` in `P` (absent, `PENDING`, `REVOKING`
  and now wanted back, or replaced) becomes `ACTIVE` iff, in the segment
  being computed, no replica remains `REVOKING` and the task is cleared;
  otherwise `PENDING`. A pure addition (no replica leaving, within
  `max_replicas`) is therefore `ACTIVE` at once; a move is not.
- `Since` counts `ACTIVE` time only: it is reset whenever a replica becomes
  `ACTIVE` from any other state, so `Handle.Continuous` cannot span a
  revocation.

Why this bounds serving: call a task _possibly serving_ for a key if it is
`ACTIVE`, or `REVOKING`/`PENDING`/replaced and not released. Reconcile only
removes a task from that set when it is released or dead, and only adds one
(a promotion) when no `REVOKING` replica remains in the segment, at which
point every possibly-serving task is in `T`, which the balancer bounds by
`max_replicas`.

Reconcile is pure and lives beside the balancer, so the simulator and unit
tests drive it without a database. It also reports which tasks are newly
`REVOKING` (to fence) and which were dropped from `ACTIVE` as dead (to
re-check), which the publish transaction consumes.

The assigner runs it on every step of a LEASED job (load rebalance,
membership, and a new **handoff** trigger) and publishes when the result
differs. A move therefore takes two generations: `G` (old owner `REVOKING`,
new owner `PENDING`) and `G+k` (old dropped, new `ACTIVE`). Promotion is the
same call with an unchanged target once `released` turns true. While a job
has non-`ACTIVE` replicas, the balancer still runs, but
`keyspace.PinInFlight` keeps every in-flight range, and every range of a
task with a `REVOKING` replica, on its current owners (fix 17a): moves never
pile up on one range, and the rest of the job keeps rebalancing. A task
whose incarnation changes three times within `5 × gap` is flapping and not
eligible until stable (fix 17c). After a detected history regression the
leader reconciles against `prev = nil` with `FenceAll` and restarts its
quarantine at that publish (fix 14).
A LEASED publish compares-and-sets the previous generation (it must still be
the latest stored one), because the reconcile was computed against it.

**Leader quarantine.** A runner that has just taken a LEASED job, or has
just detected a history regression, treats every task as not dead, not
released and not cleared for `gap × (1 + ρ)` by its own monotonic clock:
it publishes no promotion and no drop until one full lease has passed under
its watch. Two situations need it and nothing in the database can reveal
them: a job deleted and recreated under the same name (the old job's tasks
can hold grants for keys the new job hands out, and they have no row in the
new job to be judged by), and a database restored to a snapshot (rows
describe heartbeats older than grants clients hold). The cost is that a
handoff in flight across a leader change, and a new job's first promotion,
wait one extra lease. v0.1's takeover grace already keeps dead tasks' ranges
in place for a task TTL after a takeover, so failover of dead owners is not
slowed further. A new job is therefore published first with every replica
`PENDING`.

A replica that loses a job's lease and takes it back under the **same
epoch** resumes its previous runner's quarantine clock instead of starting
a new one (issue #31, [leader visibility](leader-visibility.md)). The epoch
changes whenever another holder takes the lease, and a holder names one
process. So the same epoch means no other replica led in between, and the
whole gap passed under this process's own monotonic clock. The quarantine's
reasons are handled this way:

- A recreated job has another id, so another runner, and nothing is resumed.
- A database restore during the gap can produce the same epoch: the
  snapshot may hold this holder at epoch `E-1`, and the re-take gets `E`.
  The new runner cannot detect that from the store alone, because the
  regression checks rely on what the previous runner held in memory, and
  `MaxAppliedGeneration` is restored too. So the previous runner hands over
  what it knew: its generation floor and the `publish_id` of the latest
  assignment it held. The new runner keeps that floor. On its first reload,
  it refuses the resume and starts a fresh quarantine (reason `regression`)
  if the stored latest generation is below the floor, or has the floor's
  number with another `publish_id`. The floor then makes it republish
  above everything the previous runner saw.
- A restore that lost nothing the previous runner held cannot be told apart
  from no restore. The operator requirement below covers that case: after a
  restore, every replica is restarted, so no resume state survives it.

Without the resume, a starved control plane that loses its lease for a
moment at a time restarts a full lease of quarantine at every re-take, so
its LEASED jobs never promote again. Rejected: keeping the runner alive
across a lapsed lease. The lease row may have expired in the database, and
nothing may publish under it. The resume changes only when the next runner
may trust facts, not who may publish.

**Acknowledgement is fast by construction.** A LEASED Rangelet sends a
heartbeat immediately (not on its schedule) after installing an assignment
in which its own replicas changed. The heartbeat handler, seeing
`applied_generation` reach `lease_fence` on a LEASED job, notifies the job's
leader (`NotifyJob` with a new `handoff` event). The leader also arms a
timer for the earliest moment a fact turns true by time: a revoking task's
`fence_heartbeat_at + gap`, a pending task's `predecessor_heartbeat_at +
gap`, a leaving task's `last_heartbeat_at + gap`, and the end of quarantine,
so a dead or stuck owner is released by expiry without any event.

For a LEASED job the assigner treats a task as live (eligible for the
target) only while its last heartbeat is younger than `min(task_ttl, gap)`:
a task silent for longer serves nothing, so waiting out the rest of
`task_ttl` would only prolong the outage.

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
   dropped `x` because it was dead — the publish transaction re-checked that
   under `x`'s row lock, so no grant of `x`'s was valid when `G` committed,
   and any later grant comes from a heartbeat that sees `G` committed and,
   by the lapse rule, carries a fence `≥ G > A_x.generation` — contradiction;
   or demoted it to `REVOKING` (or kept an unreleased `PENDING`/replaced slot
   as `REVOKING`), raising `x`'s fence to `≥ G` in the publishing transaction.
3. `y` became `ACTIVE` in some generation `H ≥ G` only because `x` was
   released when `H` was computed:
   - by acknowledgement: `x` had installed `≥ G`, so `x`'s `Owns(k)` already
     answered from an assignment where it is not `ACTIVE`; a Rangelet never
     installs an older generation, so `x` cannot be serving from `A_x`; and
     `cleared(x)` held, so no earlier process under `x`'s ID can either.
     Contradiction.
   - by expiry: every grant `x` received before the fence rose was at or
     before `fence_heartbeat_at` (`last_heartbeat_at` never moves backwards),
     so each such lease ended by `fence_heartbeat_at + lease_duration`
     (database clock, drift-bounded); grants after it carry
     `min_generation ≥ G > A_x.generation` and do not cover `A_x`. `H` was
     computed after that expiry, and `y` installed `H` even later.
     Contradiction.
   - by death: as in 2.
4. Incarnations: a process with a different incarnation than the
   assignment's task entry serves nothing; a replacement incarnation is not
   cleared, and its predecessor's slot not released, until the predecessor's
   grants have expired (`predecessor_heartbeat_at`).
5. Jobs: a grant names its job id and covers only that job's assignments;
   a recreated job's leader quarantines for one lease, which outlasts every
   grant of the deleted job.

### Assumptions

- The database never loses a committed write. Restoring the control-plane
  database to an earlier point while LEASED tasks hold leases voids the
  guarantee for up to `lease_duration`: the restored rows have forgotten
  fences raised after the snapshot, so a task holding a generation _inside_
  the restored history can be granted a lease that covers a range another
  task, holding a _post-snapshot_ generation, still serves under a
  pre-restore lease. What Ranger does (fixes 14, 25): a task reporting a
  generation above the stored history, or one whose `publish_id` the store
  does not have, gets no lease (and drops the one it holds at that reply); a leader that sees it, or whose publish finds the
  history behind it, republishes everything `PENDING` with every fence
  raised and quarantines for one lease. What it cannot do is see the first
  window. **Operator requirement:** after restoring, restart every
  control-plane replica (none may keep pre-restore assignments in memory: a
  distributor replaying one leaves tasks lease-less, a liveness rather than a
  safety failure, fix 25) and keep the control plane unreachable to tasks for at least `lease_duration + 500ms` measured from
  when it last served before the restore (every pre-restore lease has then
  run out), or stop the LEASED job's tasks first.
- Clock _rates_ (not offsets) of tasks and of the database host differ by at
  most ρ = 1% over a lease, and the database clock does not jump. δ absorbs
  scheduling noise on the database side.
- An admin key can read incarnations and so can call `Deregister` for a live
  task, which asserts the task stopped serving. Treat that as you would
  handing out the task's own credential (see SECURITY.md).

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
- `lease_duration` (JobSpec 14), validated as above; LEASED only. It is also
  fixed at creation, and `CreateJob` writes the resolved default into the
  stored spec: the server judges expiry by the _current_ `lease_duration`,
  so shortening it (directly, or by changing `task_ttl` or the server's
  default) would make outstanding grants outlive what the server assumes.
  An `UpdateJob` that would change the effective lease duration is refused.
- `max_replicas > 1` is allowed: the guarantee becomes "at most
  `max_replicas` tasks serve a key".

## Observability

Metrics: `ranger_handoffs_in_flight` (gauge, per job),
`ranger_handoff_duration` (histogram, seconds: from the generation that
revoked to the one that promoted, labeled `released_by=ack|expiry|dead`),
`ranger_lease_publish_stale` (counter: publishes refused by the dead re-check),
and on the Rangelet `LeaseRenewalFailures()` and `LeaseExpiry()` (the SDK
has no metrics dependency; applications export them).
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

## Revisions during implementation

The first version of this document (b7799c6) had these holes, found while
implementing it; the sections above are corrected:

1. `last_heartbeat_at = now()` could move backwards between concurrent
   heartbeats (`now()` is the transaction start); it is now `GREATEST`.
2. `dead(t)` was evaluated when the step read the task rows, then trusted at
   publish; a task returning in between got a grant that still covered the
   assignment it was being dropped from. The publish now re-checks it under
   the row lock (and an advisory lock for missing rows), and returning tasks
   are re-fenced by a _lapse_ rule keyed on `gap`, not on `task_ttl`.
3. `cleared`/acknowledgement did not distinguish processes: a replacement's
   acknowledgement released its predecessor's revocations. Added
   `predecessor_heartbeat_at`; acknowledgement counts only when cleared.
4. A `PENDING` replica could be dropped unreleased (after being demoted from
   `REVOKING` and blocked), letting a third task in; leaving `PENDING` now
   goes through `REVOKING` unless released.
5. A replica whose task changed incarnation stayed `ACTIVE`, so old and new
   process both served; an incarnation change is now treated as a move.
6. Re-raising the fence of an already-`REVOKING` task at every publish would
   postpone its expiry forever; only newly `REVOKING` tasks are fenced.
7. A recreated job and a restored database made database facts lie; added
   the grant's `job_id`, the leader quarantine, the LEASED publish CAS and
   the restore assumption.
8. Deleting a row on `Deregister` erased the record of a predecessor
   process that might still hold a grant; the row is kept until cleared.
9. Whether an assignment is LEASED was not visible to a Rangelet before its
   first heartbeat; LEASED assignments now always carry `replica_states`.
10. `lease_duration` was mutable; shortening it is unsafe. It is fixed at
    creation and materialized in the stored spec.
11. Found by the deterministic simulation (seed 1191, all fault knobs
    off): the heartbeat judged the lapse with `now()`, its transaction's
    start, while a concurrent publish judged the same task dead with a later
    `now()` and locked the row first; the heartbeat then kept the old fence
    and its grant covered a generation that still listed the task `ACTIVE`
    on a range another task had been promoted on. The lapse is now judged at
    lock time; `TestLapseJudgedAtLockTime` (real Postgres) and the
    simulation's `LapseAtTxStart` knob pin the regression.

### Independent review (v0.2), fixes 12–24

12. **(H1) v0.1 readers could decode all-ACTIVE LEASED assignments.** The
    v0.1 decoder accepts `REPLICA_STATE_UNSPECIFIED` and `_ACTIVE`, and
    `lease_aware` only gates heartbeats, not watches: a v0.1 process (a
    rollback under the same TaskID) could watch and serve gen 5 without a
    lease and then fail static on it. LEASED assignments now encode every
    active replica as the new `REPLICA_STATE_LEASED_ACTIVE = 4`; a LEASED
    assignment therefore contains only states 2, 3 and 4, every one of which
    the v0.1 decoder (`pkg/keyspace/proto.go` at 8c47cf9, which refuses any
    state other than 0 and 1; proto3 enums are open, so an unknown 4
    reaches that check as the number 4) refuses. A v0.2 reader treats
    states 2–4 as LEASED and refuses an assignment mixing them with 0/1.
    Consequence, documented: LEASED jobs need v0.2 SDKs for Routers as well
    as Rangelets. Rejected: refusing non-lease-aware watchers server-side.
    The wire rule is sufficient and provable against the only v0.1 decoder;
    a watch-side flag would add a field to `WatchAssignmentRequest` (shared
    with another branch) for no additional guarantee.
13. **(H2) Recreating a job with a shorter lease beat the quarantine.** The
    recreated job's leader quarantined for _its own_ lease. Deleting a
    LEASED job now leaves a tombstone `(namespace, name, expires_at)` written
    by a `BEFORE DELETE` trigger on `jobs`, which first locks every task row
    of the job (so every grant of the old job was issued before the lock)
    and sets `expires_at = clock_timestamp() + old_gap × (1 + ρ)`. A leader
    of a job whose `(namespace, name)` has a live tombstone stays
    quarantined until the tombstone expires (remaining time read as a
    database-clock difference and stretched by ρ for the leader's clock).
    Tombstones are pruned by the same trigger an hour after they expire.
    Rejected: refusing `CreateJob` while a tombstone is live. It is equally
    safe but turns an internal wait into a user-facing error for up to an
    hour (`lease_duration` may approach `task_ttl`, at most 1h); the
    quarantine costs only that the new job's ranges stay `PENDING` meanwhile.
    A trigger rather than handler code, so no deletion path can skip it.
    A leader that cannot read the tombstone stays quarantined until a read
    succeeds, retrying every second (issue #31). Before that, a failed read
    quarantined it for the longest possible gap, and a later successful
    read never shortened that.
14. **(M1) Restore: reconcile kept restored-`ACTIVE` replicas.** On a
    detected history regression the leader now reconciles against
    `prev = nil` (every replica `PENDING`), publishes with `FenceAll`, and
    restarts its quarantine when that publish commits. Also, the heartbeat
    handler grants **no lease** to a task reporting an applied generation
    above the latest stored one (the Rangelet drops its held lease on a
    lease-less reply), so tasks holding post-snapshot generations stop
    serving at their next heartbeat. What remains (see Assumptions): a task
    holding a generation inside the restored history can be re-granted with
    its snapshot-time fence while another task still holds a pre-restore
    grant; Ranger cannot see that, hence the operator rule.
15. **(M2, L5) GC used the assigner's clock and unordered locks.**
    `DeleteStaleTasks` now takes an age, compares `last_heartbeat_at <
now() - age` by the database clock, runs only under the caller's job
    lease epoch (`ErrFenced` otherwise), and locks rows `ORDER BY task_id`
    before deleting. Revoke/FenceAll fencing locks rows in the same order.
16. **(M3) A server default change could fail every heartbeat.** `CreateJob`
    now materializes `task_ttl` alongside `lease_duration` for LEASED jobs,
    and for LEASED jobs the heartbeat interval tasks are told is clamped to
    `min(server heartbeat_interval, task_ttl/3, lease_duration/2)` instead of
    being a validation that can start failing. The "two renewals per lease"
    check stays at write time (CreateJob/UpdateJob), against the server
    defaults then in force; `Resolve` of a stored LEASED spec depends only on
    the spec. `task_ttl` may still be updated (it is not safety-relevant)
    as long as `lease_duration + δ ≤ task_ttl` holds.
17. **(M4) Job-wide freeze and crash-loop liveness.** (a) Load rebalancing no
    longer stops for the whole job: the balancer runs normally and its
    result is post-processed by `keyspace.PinInFlight`, which keeps every
    range with a non-active replica — and every range of a task that has a
    `REVOKING` replica (bounding re-fencing, fix 22) — on its current
    eligible owners. (b) The predecessor snapshot is per _serving-capable_
    incarnation: the publish transaction records, for every task with an
    `ACTIVE` replica, `active_incarnation` (after verifying the row still has
    that incarnation; `ErrStale` otherwise), and a replacement snapshots
    `predecessor_heartbeat_at` and advances `fence_heartbeat_at` **only if
    the replaced incarnation was the active one**. An incarnation never
    `ACTIVE` in any published assignment can serve nothing (the Rangelet
    needs its own incarnation on an `ACTIVE` replica), so its grants need
    not be waited out. A crash loop of never-promoted processes therefore no
    longer keeps the task uncleared or its revocations unreleased forever.
    (c) A task whose incarnation changed three times within `5 × gap` is
    _flapping_ (`lease.Flaps`) and ineligible for the target until stable
    for `5 × gap`, so its ranges move to stable tasks. Rejected: the
    reviewer's "retarget a range PENDING > N×gap on an uncleared task"; with
    (b) a task is uncleared for at most one gap after an _active_
    incarnation's last heartbeat, so that condition can no longer persist,
    and (c) covers what it was for (a task that keeps restarting).
18. **(L1) Mixed-version control planes.** A v0.1 replica's `Deregister`
    deleted LEASED rows. A `BEFORE DELETE` trigger on `tasks` now refuses to
    delete a row of a LEASED job unless the transaction set
    `ranger.lease_aware = on` (v0.2's store does) or the job row itself is
    gone (cascade). v0.1 replicas cannot otherwise act on LEASED jobs:
    their `jobspec.Resolve` rejects LEASED, so their heartbeat handler
    refuses and their assigner does not balance. (forge's migrator refuses
    to auto-migrate _down_, but a v0.1 binary started with
    `AUTO_MIGRATE=false` would still run against the newer schema, hence
    the trigger.) Documented: upgrade every replica before creating LEASED
    jobs.
19. **(L2) Incarnations reached every watcher.** `Deregister` takes the
    incarnation and asserts the process stopped serving, which in LEASED
    can promote another task at once; any routing or dataplane key could
    read incarnations from `WatchAssignment`. Assignments now carry
    `keyspace.IncarnationDigest(job_id, task_id, incarnation)` (a truncated
    SHA-256; incarnations are 128-bit random, so it is not invertible), in
    EVENTUAL and LEASED alike, and the Rangelet compares the digest of its
    own incarnation. Only the task itself and admins (`GetJobStatus`) know
    real incarnations. A dataplane key can still _supersede_ a task (that
    was always so), which is safe: the replacement waits out its
    predecessor (fix 17b). Cost: on upgrade every EVENTUAL task looks
    restarted once (one `Since` reset).
20. **(L3) `WaitOwns`** now waits for any `ACTIVE` or `PENDING` replica of
    the task id, even under another incarnation (a restarted process will be
    `PENDING` next generation); a superseded zombie stops waiting at its next
    heartbeat (`ErrClosed`), not at its context's end.
21. **(L4) Watchers** never re-adopt a job id they have left, and adopt a
    different job id only if it is not older (ULID order) than the held one.
22. **(L6) Re-fencing** moves `fence_heartbeat_at` forward, delaying the
    expiry-release of the task's older revocations by up to the time
    between the two. Bounded rather than fixed: by fix 17a the balancer does
    not take further ranges from a task with a `REVOKING` replica (only
    membership repairs revoke it again, which revoke all its ranges in one
    generation), and a task that keeps heartbeating acknowledges within two
    heartbeats (the Rangelet redials a lagging watch).
23. **(L8)** `Reconcile` merges segments with `Since = max`, which makes
    `Continuous` false for a handle taken on the older part of a merged
    range: spurious, never unsafe.
24. **Test gaps closed:** a property test that the Rangelet's precomputed
    ownership equals `lease.Serves`; simulation switches for a Rangelet that
    ignores its incarnation and a publish without the CAS; simulation faults
    for recreation with differing lease durations and old-job redelivery,
    database restore, and same-TaskID crash loops (liveness).
25. **Found by the simulation after fix 14 (seed 15163, restore focus, all
    switches off, operator outage honored): a start-over reused a
    generation number.** The restored history ended at gen 35; a task held
    old gen 48 (ACTIVE on a range) but had not yet heartbeated, so the
    leader's high water was 47 and its start-over published _a different_
    gen 48. The task then reported applied = 48, which is not above the
    stored latest, got a lease with fence 48, and that lease covered the old
    gen 48 it still held, while another task was promoted on the range.
    "applied ≤ stored latest" does not mean the task holds stored history:
    after a restore one generation number can name two assignments.
    Fix: every LEASED publish mints a random 128-bit `publish_id`, carried in
    the assignment (`Assignment.publish_id`, field 11) and stored with the
    generation; the heartbeat reports the `publish_id` of the assignment the
    task holds (`HeartbeatRequest.applied_publish_id`, field 13); a LEASED
    job grants a lease only if the task holds nothing yet (applied 0) or the
    stored generation it reports exists with that `publish_id` (an unknown or
    pruned generation, or another id, gets a lease-less reply, on which the
    Rangelet drops its lease). Rejected: skipping ahead by a margin on a
    start-over — tasks may hold any number of unseen generations, so no
    margin is safe. Assumes (part of the restore requirement) that no
    control-plane process keeps pre-restore assignments in memory; even if
    one replays one, the task holding it gets no lease, because its
    `publish_id` matches nothing stored. Cost: one indexed read per
    heartbeat of a task lagging behind the latest generation.
26. **(simulation, liveness) Restart history forgotten on deletion.**
    `lease.Flaps.Forget` dropped a task's restart history when its row
    vanished, and a graceful close deletes the row, so a crash loop of
    gracefully closing processes never became flapping. History of an absent
    task is now kept until its last change is two windows old.
27. **(simulation, safety) A re-inserted row had no active incarnation.**
    A zombie whose row was deleted (its replacement closed) re-registered
    under an incarnation the latest assignment still listed `ACTIVE`; with
    `active_incarnation` NULL its next replacement waited out nothing. An
    insert now records its own incarnation as `active_incarnation`
    (conservative: a successor of a freshly registered process waits one
    gap even if it was never promoted).
28. **(simulation, safety) A → B → A within the leader's window.** The
    publish compared the row's incarnation _string_ with the one the
    leader read; a zombie returning (it may supersede a replacement silent
    for `task_ttl`) restores the same string with a fresh lease the leader
    never judged. Rows now carry `incarnation_seq`, drawn from a database
    sequence on every insert and incarnation change, and the publish's
    active check compares it too (`ErrStale` on mismatch).
29. **(simulation, safety) Number-only CAS after a restore.** A leader
    holding a pre-restore assignment with the same generation number as the
    restored latest passed the CAS and missed the regression. The publish
    CAS (`Fencing.ExpectPublishID`) and the leader's regression checks
    (reload, poll) now compare the stored latest's `publish_id` as well:
    same number, different id is a conflict and a regression.
