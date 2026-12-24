# Consistent cache (`ranger kvshim`)

Status: **design, proposed; not implemented.** Nothing here changes Ranger's
behavior until it is accepted. Claims about Ranger as it is today refer to
`CONSISTENCY_MODE_LEASED` as built in v0.2 ([`leased-consistency.md`](leased-consistency.md),
[`../concepts.md`](../concepts.md#consistency-mode)).

## The ask

Ranger already decides which task serves which keys, and in a LEASED job it
guarantees that at most `max_replicas` tasks serve a key at any instant. The
question is whether Ranger can go one level deeper and own the keys of a
cache: move, place and delete them so that a client never reads a value that
a later acknowledged write or delete has replaced, with a shim in front of the
cache doing the enforcing.

Two pieces of prior art were raised. Both need stating precisely:

- **Slicer's bridge lease** (OSDI '16, §4.5) is a third Chubby lock that keeps
  the slices unchanged between two assignments (`A1 ∩ A2`) serving while the
  guard lease is recalled and rewritten. Without it the whole job would be
  unavailable for the recall period, measured at a median of 2.6 s and a p99
  of 4.1 s; with it, a synthetic benchmark satisfied 99.85% of requests rather
  than 99.19% (§5.2.5). The paper says the consistent mode was implemented but
  not yet deployed by customers in production, and it does not discuss fencing.
  Ranger's LEASED mode already gets the bridge's effect a different way: per
  replica states (`ACTIVE`, `PENDING`, `REVOKING`) and two-phase moves, so only
  the ranges that move ever pause (the leased design's "Rejected alternatives"
  table explains why it does not copy the three leases).
- **"Google integrated Slicer with Memcached."** The paper does not describe
  that. Memcached appears only in Related Work, among the external caches
  Slicer argues _against_ (remote storage costs a round trip and marshalling;
  collocating data with code removes a service to run). Slicer's caches
  (§3.1) are application servers that link the Slicelet and keep their cache
  in process. This design does not rest on the claim.

So the integration below is new design work, not a port. It builds on what
LEASED already guarantees and on the pattern `examples/kvcache` demonstrates:
a server that takes a `Handle` when a request arrives, checks
`Handle.Continuous()` before it externalizes anything, answers `421
Misdirected Request` with an `X-Ranger-Owner` hint for keys it does not own,
and drops the keys of ranges it releases.

## Goal

A cache **store** (Valkey first, Memcached later) fronted by `ranger kvshim`
processes, one per cache node, each embedding a Rangelet and owning its
backend exclusively. For a store created in strong mode (a LEASED job with
`max_replicas = 1`):

> **Every acknowledged read returns either a miss or the value of the most
> recent acknowledged write to that key.** A value that an acknowledged write
> or delete has replaced is never returned again, across moves, restarts and
> control-plane outages.

Formally, per key, the history of acknowledged commands is linearizable
against a _droppable register_: an object that holds a value or nothing and
may spontaneously lose its value (eviction, TTL expiry, a lost node). Misses
are always allowed; stale hits and resurrections never are. The section
[Safety argument](#safety-argument) states the assumptions and proves it from
the LEASED invariants.

Second goals, in order:

1. **No added unavailability.** A moving range pauses for exactly one LEASED
   handoff (sub-second when the old owner is healthy) and no longer.
2. **Warm moves.** After a move the new owner serves the keys the old owner
   held, by reading them through on first touch, instead of starting cold.
3. **Coherence with the source of truth.** With fill leases (or versioned
   fills) and invalidation after commit, the cache never keeps a value older
   than the database's as of the last acknowledged invalidation.
4. **Unmodified clients.** Any Redis Cluster client routes to the right node
   with no Ranger SDK.

### Not goals

- **Durability.** A cache node's data dies with the node; a strong store has
  no backend replicas, because replicating a value between backends needs a
  replication protocol, and two independent copies would break the goal above.
  A durable tier is a different product (see
  [Valkey Cluster](#alternative-ranger-as-the-placement-brain-for-valkey-cluster)).
- **Read replicas for hot keys.** `max_replicas = 1`: a single hot key is served
  by one node. Hot ranges are split; a hot _key_ cannot be.
- **Fail static.** A strong store stops serving when its leases run out, as
  every LEASED server does. The data survives the outage (see
  [Resuming after a lapse](#resuming-after-a-lease-lapse)).
- **Arbitrary Valkey.** Commands that span slots, enumerate the keyspace, run
  scripts over undeclared keys, block, or administer the server are refused.
- **Isolation between tenants by key prefix.** A key prefix is routing and
  naming only. Isolation is one store per job (below).

## Overview

```text
 Redis Cluster client                         (or any RESP client via ranger kvproxy)
   │  CLUSTER SLOTS / MOVED / TRYAGAIN
   ▼
 ┌──────────────────────── cache node (one pod / VM) ────────────────────────┐
 │  ranger kvshim  ──(unix socket, 0700, no TCP listener)──►  valkey-server  │
 │    Rangelet (LEASED)                                       no persistence │
 │    per-range gate, touched sets, fill leases               no replicas    │
 └──────┬────────────────────────────────────────────────────────────────────┘
        │ heartbeats, assignment watch               ▲ peer reads (warm handoff)
        ▼                                            │ from the previous owner
   Ranger control plane (Postgres)             other kvshim nodes
```

The shim is the application, from Ranger's point of view: it is on the path
of every command and nothing else can reach the backend, so its `Owns` and
`Continuous` checks are the whole guarantee. That is exactly what `ranger
sidecar` cannot provide (it runs a Rangelet for an app that never asks it
anything, which is why it refuses LEASED jobs), and the reason this design is
a shim that owns its backend and not a sidecar beside a shared Valkey.

## Mechanism

### 1. Store = job

One cache store is one Ranger job. The namespace is the owning environment's
opaque id, the job name is the store id; both follow Ranger's job naming rule
(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`, at most 63 characters, the pattern the
operator validates). The store's shims authenticate with a `dataplane` key
scoped to the store's job, so one store's processes cannot join another's
job. Users'
key prefixes inside a store carry no isolation.

| JobSpec field    | Strong store                                  | Why                                                                    |
| ---------------- | --------------------------------------------- | ---------------------------------------------------------------------- |
| `consistency`    | `CONSISTENCY_MODE_LEASED`                     | the at-most-one guarantee everything below rests on                    |
| `min_replicas`   | 1                                             |                                                                        |
| `max_replicas`   | 1                                             | backends are independent copies; two serving replicas would diverge    |
| `hash_function`  | `HASH_FUNCTION_PREHASHED`                     | positions come from Redis Cluster hash slots (below)                   |
| membership       | heartbeat                                     | a LEASED job cannot take membership from Kubernetes                    |
| `lease_duration` | sized to the control-plane outage to ride out | a lapse stops the store (see Costs)                                    |
| `handoff_window` | new, LEASED only; default 60s                 | how long the control plane keeps predecessor references (Core changes) |

A shim refuses to start against a job whose spec differs: it reads the job's
status with `GetJobStatus` before registering, the check `ranger sidecar`
makes to refuse LEASED jobs, inverted. An EVENTUAL store
is possible with the same shim (it bounces misrouted keys and freezes released
ranges, but two owners may overlap briefly and moves are cold); it gets
nothing from this document's guarantee and is out of scope here.

### 2. Keys are hash slots

A key's position is its Redis Cluster hash slot: `CRC16(tag) mod 16384`, where
`tag` is the substring between the first `{` and the next `}` when that is
non-empty and the whole key otherwise, placed at `slot × 2^49` in Ranger's
`[0, 2^63)` space (`2^63 / 2^14`). Ranger never hashes (PREHASHED); the shim
passes positions to `HandleKey`, `OwnsKey` and `RecordLoadKey`.

Consequences:

- Every range boundary falls between slot positions, so every slot is wholly
  inside one range and has exactly one owner. A shim can answer
  `CLUSTER SLOTS`, `CLUSTER SHARDS` and `-MOVED <slot> <host:port>` from its
  assignment, and **any Redis Cluster client is a smart client** for the store
  with no Ranger code. A slot's node is its `ACTIVE` replica, else its
  `PENDING` one, never a `REVOKING` one: the rule `routing.Router` uses today.
- Multi-key commands follow the Redis Cluster rule: all keys in one slot, else
  `-CROSSSLOT`. Keys of one slot share one position, which no split can
  separate, so a command that works once keeps working. Ranges are not a
  usable unit for this: whether two positions share a range changes with
  every rebalance.
- The cost is granularity: the balancer sees at most 16,384 distinct
  positions. That is the same granularity Valkey Cluster lives with, and a
  slot is a point mass exactly like one hot key under native hashing, so the
  balancer's behavior on it is today's single-hot-key behavior.

Rejected: Ranger's native XXH64 positions with a Ranger-aware client or
`kvproxy` in front of every client. It splits finer, but every client then
needs a Ranger SDK (Go today, Python through `ranger adapter`) or an extra
proxy hop. Nothing in the safety argument depends on the position function,
so a native mode can be added later for clients that have the SDK.

`ranger kvproxy` (Phase 3) is a stateless RESP proxy embedding a
`routing.Router`, for clients that are not cluster-aware (and for Memcached
text-protocol clients later). Routing is eventually consistent in both cases,
and safely so: a stale route costs a bounce, never a wrong answer, because the
shims decide.

### 3. The command path

Every command on key `k` in slot `s` runs:

1. **Handle.** `h := HandleKey(position(s))` on arrival, before the arguments
   are read (as `examples/kvcache` does before reading a body).
2. **Not owner.** If `!h.Owned()`: if this task is `PENDING` for the slot,
   `WaitOwnsKey` with a short bound (default 100ms) and retake the handle;
   otherwise, or when the wait ends without ownership, reply
   `-MOVED s <owner>` (the owner from `OwnerOfKey`, as fresh as this shim's
   own view), `-TRYAGAIN` while this shim is the incoming owner of a handoff
   still in progress, or `-CLUSTERDOWN` when the shim holds no lease at all.
3. **Gate.** Enter the range's gate in shared mode. The gate is a per-range
   reader/writer lock whose exclusive side is taken only to **freeze** the
   range (§5). Re-check `h.Continuous()` inside the gate; if false, go to 2.
4. **Warm path** (only while the range is warming, §6). If `k` is not in the
   range's touched set, take the key's lock and read `k` through from the
   predecessor before executing.
5. **Execute** against the backend, in the range's current epoch (§4).
6. **Post-check.** `h.Continuous()` again, after the backend replied.
7. **Reply.** If the post-check held, reply with the result. If it failed:
   a read-only command replies `-MOVED` (it changed nothing, so the client may
   simply retry it at the owner); a mutating command replies
   **`-OWNERLOST <slot> <host:port> outcome unknown`**.

Step 6 is what makes an acknowledgement mean something: the backend executed
the command between the handle and the post-check, and `Continuous` held at
the post-check, so the command executed while this shim was the key's only
server (Lemma 1). The check _before_ executing cannot give that: a process
paused between checking and sending can send after its lease ended, which is
the fencing hazard the leased design names.

Step 7's distinction matters because cluster clients retry `-MOVED`
automatically. A mutation that executed and then lost ownership must not be
retried blindly: an `INCR` retried at the new owner would apply twice once the
new owner reads the incremented value through. `-OWNERLOST` is not a
redirect any client library retries; it means what a timeout means.

**Commands.** An allowlist, fail closed: strings (`GET`, `SET` with its
options, `GETDEL`, `GETEX`, `INCR`/`DECR` family, `APPEND`, `STRLEN`),
`DEL`/`UNLINK`, `EXISTS`, `EXPIRE`/`PEXPIRE`/`TTL`/`PTTL`/`PERSIST`, hashes,
sets, sorted sets and lists without blocking variants, `MGET`/`MSET`/`DEL`
over one slot, the fill-lease commands (§8), and the cluster and connection
commands a cluster client needs (`CLUSTER SLOTS|SHARDS|NODES|KEYSLOT`,
`READONLY` refused, `ASKING` a no-op, `AUTH`, `HELLO`, `PING`). Refused:
`KEYS`, `SCAN`, `FLUSH*`, `SELECT`, `MULTI`/`EXEC` (v1), `EVAL`/`FCALL`,
blocking commands (`BLPOP` and kin would outlive an ownership change), pub/sub,
`WAIT`, `CONFIG`, `DEBUG`, `MONITOR`, modules.

### 4. The backend: exclusive, namespaced, ephemeral

**Exclusive.** The shim starts Valkey (or is deployed beside it) listening on
a unix socket only (`port 0`), in a directory mode `0700` owned by the shim's
user; on Kubernetes the two containers share an `emptyDir` and Valkey has no
network listener at all. An ACL user known only to the shim is defense in
depth. The shim verifies at connect, and refuses to serve otherwise, that
persistence is off (`save ""`, `appendonly no`) and that the server is not a
replica and has no replicas.

**Restarts wipe.** The shim records the backend's `run_id`. On startup, and
whenever it reconnects to a backend whose `run_id` changed, it sends
`FLUSHALL` before any other command. A backend that restarted therefore never
serves anything it held before, whatever its persistence settings: a reloaded
snapshot would be exactly the resurrection the goal forbids.

**Epoch namespaces.** The shim never stores a user key as itself. It stores
`<incarnation tag>:<epoch>:<key>`, where the incarnation tag is short and
random per shim process and the epoch is a counter the shim bumps each time it
**acquires** a range (an `OnChangeAt` acquisition, or the first request that
finds the range owned before the callback ran). An acquired range starts in a
fresh, empty namespace; a released range's namespace becomes its **frozen
copy**. Acquiring and releasing are O(1), with no scan and no window in which
a regained range could see what it held before it lost the range. Garbage
(frozen copies past their grace period, namespaces of dead incarnations) is
deleted by a background scan, and `allkeys-lru` eviction prefers it anyway
because nothing reads it.

Rejected: using Ranger's replica `Since` as the epoch. `Since` changes
without any loss of ownership: `keyspace.StampSince` gives a range merged from
parts the task held continuously the _latest_ of their `Since` values, and
`Reconcile` merges segments the same way, so every merge would orphan the
older parts' data. The shim's epochs follow its own acquisitions, which merges
do not produce.

The epoch scheme also absorbs a crash that leaves commands in flight: a
command a dead shim had already written to the socket may execute after its
successor's `FLUSHALL`, but it lands under the dead incarnation's tag, which
no live namespace uses.

### 5. Freezing

A range is **frozen** when the shim takes its gate exclusively and marks it
so. The exclusive acquisition waits for every command already inside the gate
(each bounded by the backend timeout), and no command enters a frozen range:
step 3 re-checks `Continuous`, which is already false. After the freeze, the
only operations on that namespace are reads by successors (§6) and deletions
(eviction, TTL, garbage collection).

The shim freezes a range when `OnChangeAt` reports it released (a move, or
the lease running out unrenewed), and **on demand** when a successor asks to
read from a range it no longer serves but has not frozen yet. The callback can
trail the assignment (it runs on its own goroutine), and correctness never
waits for it: commands are refused by the `Continuous` checks, and successors
by the on-demand freeze.

A frozen copy is kept for a grace period (default 2 × `handoff_window`), then
collected. A shim told to drain (SIGTERM) keeps the process alive for the
grace period after Ranger has moved all of its ranges away, so a rolling
restart hands every range over warm.

#### Resuming after a lease lapse

A control-plane outage longer than the lease makes every shim's lease run out:
`OnChange` reports everything released and the store stops serving. When the
lease is renewed, the Rangelet reports the ranges acquired again. A shim may
then **resume** a frozen range (reuse its namespace, warming state included)
instead of starting a fresh epoch iff the replica's `Since` is the same as
when the shim last served the range. Otherwise (a regain after a move, or a
merge that moved `Since` forward meanwhile) the range starts cold. Lemma 5
shows that nobody else served the range in between, so a control-plane outage
costs availability but not the cache's contents.

### 6. Warm handoff: read-through from the frozen predecessor

When range `R` moves from `B` to `A`, LEASED promotes `A` only after `B` is
released: `B` acknowledged (installed a generation in which it is not
`ACTIVE`), or its lease ran out, or it is dead. From that point `B` serves
nothing of `R`, so `B`'s copy is complete and, once frozen, immutable. `A`
starts serving at promotion exactly as today and adds one thing: **on its
first touch of a key, it reads the key through from `B`'s frozen copy.**
There is no bulk transfer and no extra unavailability; a dead or unreachable
`B` just means cold misses.

**Who the predecessor is.** The assignment tells `A` (Core change 1): each
replica may carry a **predecessor reference** naming the replica whose
departure left the range with no `ACTIVE` replica — its task, incarnation
digest, address, and the `Since` it had then. The shim captures the reference
when it acquires the range; later assignments cannot change what it captured.
`B` answers a peer read only from its _latest_ namespace for the key's slot,
only if that namespace is frozen (never a live one), and only if the
reference's `Since` lies between the `Since` the range had when the namespace
was created and the generation of the newest assignment `B` served the range
from in it. The lower bound rejects a reference to an older ownership of
`B`'s; the upper bound rejects one to a later ownership `B` never served (it
was promoted and lost the range again in generations it never installed, so
someone else may have served in between). Anything else answers "no copy",
which is a miss, never a wrong answer.

**The touched set.** While `R` is **warming** (from acquisition until the
warm window closes, default `handoff_window`), the shim keeps, in its own
memory, the set `T_R` of keys it has touched in `R`. The rules:

- A key in `T_R` is served from the local namespace only, hit or miss.
- A key not in `T_R` is touched under a per-key lock, and membership is
  checked again once the lock is held (a command that waited for it may find
  the key touched by the one before, and must then not read through): if the
  command needs
  the current value (a read, `INCR`, `APPEND`, `GETSET`, a TTL query), the
  shim reads it through (a `DUMP` and the remaining TTL), installs it
  (`RESTORE` without `REPLACE`) when present, adds the key to `T_R`, then
  executes. A blind command (`SET`, `DEL`) adds the key to `T_R` and executes
  without reading through. A failed or timed-out peer read adds the key to
  `T_R` too: the key is a miss from then on.
- When the window closes, or `T_R` outgrows its memory budget, warming ends
  for `R`: `T_R` is discarded and no key of `R` is read through again.

The touched set is the outline's "tombstones", generalized. Deletes need it:
without it, a key deleted at `A` would be read back from `B` on the next
miss. So does everything else: a key `A` wrote and then evicted would also be
read back. It must live in shim memory, not in Valkey: eviction can remove a
key from Valkey, and an evicted tombstone is a resurrection.

**TTL transfer** is measured, like a lease, on the requester's monotonic
clock from the moment it sent the peer read: `A` installs with
`remaining = ttl_at_B − (now − t_send)`, so a transferred key never outlives
the expiry it had at `B`, and wall clocks play no part.

**One hop.** `A` reads through only from its own predecessor. If `B` was
itself warming from `P` when it lost `R`, keys `B` never touched are not in
`B`'s copy and are misses at `A`. Chaining is sound (an untouched key's value
_is_ `P`'s) but needs `B` to keep `T_R` until its copy is collected; deferred.

**Peer reads** run on the shim's client listener as a command reserved to
peers of the same store, authenticated with a per-store peer credential (and
TLS between nodes). A frozen copy is the store's data, so it is exactly as
sensitive as a `GET`. Each predecessor gets a short timeout (default 50ms)
and a circuit breaker: once it fails, the rest of the window is cold for its
ranges.

### 7. Deletes during a handoff (the outline, narrowed)

The outline proposed accepting deletes on a `PENDING` replica, so that an
invalidation arriving mid-handoff is not lost. **Acknowledging any command on
a `PENDING` replica, deletes included, breaks the guarantee**, in two ways
that LEASED's documented behavior allows:

1. _The revoking owner may still be serving._ At generation `G`, `B` is
   `REVOKING` and `A` is `PENDING`, but `B` has not installed `G` and its lease
   is still valid, so `B` still serves `R`; that is what the handoff waits
   for. Routers send to `A` (no `ACTIVE` replica). If `A` acknowledges `DEL k`
   locally, a client whose route is one generation old can then read the old
   value of `k` from `B`: a stale read after an acknowledged delete.
2. _A different replica may be promoted._ A `PENDING` replica absent from a
   later target becomes `REVOKING` and is dropped once released, and another
   task `C` is promoted instead. `C`'s predecessor is `B`; `A`'s local
   tombstone is unknown to it, and `C` reads the deleted value through from
   `B`.

What survives:

- **A `PENDING` shim never acknowledges on its own authority.** It waits
  (bounded) for promotion, then executes as owner; or it answers `-TRYAGAIN`.
  This is the `WaitOwns` behavior LEASED already provides.
- **Optionally, it forwards to the revoking owner** (Phase 3). `B` executes
  the forwarded command only through its own command path: under a `Handle`,
  acknowledged only if its post-check holds. That is not a write on a
  `PENDING` replica at all; it is routing to the owner that still serves, and
  it needs no new invariant. It helps when `B` is cut off from the control
  plane but reachable from `A`: clients are served by `B` through `A` until
  `B`'s lease runs out, and wait only from then until `A`'s promotion (about
  500ms plus a publish) instead of for the whole `lease_duration + 500ms`.
- **Recording** a tombstone on a `PENDING` replica without acknowledging it
  is safe (it can only turn a future read-through into a miss) and buys
  nothing, so the shim does not.
- **Invalidations are not lost by retrying until acknowledged.** An
  invalidation source must do that anyway, since any node can fail between
  receiving a delete and replying. `-TRYAGAIN` during a handoff is one more
  reason to retry, bounded by the handoff's length.

### 8. Coherence with the source of truth

Single ownership fixes the cache's own history. It does not fix the classic
fill race: a reader misses, reads row version `v1` from the database, the
row is updated to `v2` and the invalidation `DEL k` is applied, and then the
reader's `SET k v1` lands and stays until its TTL. Ownership says nothing
about it, because every one of those commands went to the right node.

Two remedies, both implemented in the shim:

- **Fill leases** (Nishtala et al., "Scaling Memcache at Facebook", NSDI
  '13). `RANGER.GETL k` returns the value, or a miss plus a lease token; a
  delete of `k` invalidates outstanding tokens; `RANGER.SETL k token value`
  stores only if the token is still valid. Tokens live in shim memory under
  the per-key lock, expire after a fill timeout, and are scoped to one epoch:
  a token from a previous owner is rejected (the fill is lost, never stale).
  The shim also rate-limits tokens per key (memcache's thundering-herd
  control), answering a second reader "a fill is in flight, retry" instead of
  a second token.
- **Versioned fills**, for sources with a monotonic version (a row version, a
  commit LSN): `RANGER.SETV k version value` stores only if no newer version
  or newer tombstone is held, and `RANGER.DELV k version` leaves a versioned
  tombstone with a TTL covering the longest fill. Tombstones are ordinary keys
  in the namespace, so they move with read-through. Versioned fills also
  tolerate readers that read from a lagging database replica, which fill
  leases do not.

With either, and invalidations sent after the database commit and retried
until acknowledged (from the write path, or from the database's change
stream), a value older than the last acknowledged invalidation is never
returned. Fill leases additionally assume the filler reads a source at least
as fresh as the commit that triggered the invalidation.

### 9. Placement (future, on demand)

Pinning slot ranges to tasks or zones (locality to a tenant's compute, or
keeping a noisy tenant's store on dedicated nodes) is a balancer constraint,
not part of the consistency design. It would enter as a JobSpec list of
`(range, task selector)` constraints honored by the balancer and by
`PinInFlight`. Nothing here needs it, and it is not designed further until a
store needs it.

## Core Ranger changes

Everything not listed here lives in the shim. The shim depends on public SDK
behavior only (`Handle`, `Continuous`, `WaitOwnsKey`, `OnChangeAt`,
`OwnerOfKey`, `LeaseExpiry`).

| #   | Change                                                                                                                                     | Needed by                     |
| --- | ------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------- |
| 1   | Predecessor references in LEASED assignments, and `JobSpec.handoff_window`                                                                 | warm handoff (Phase 2)        |
| 2   | `Rangelet` exposes a replica's predecessor (beside `Owner.Since`)                                                                          | warm handoff (Phase 2)        |
| 3   | Optional application-held release: a LEASED Rangelet may delay acknowledging a revocation while the app holds it, bounded by the lease gap | push-before-release (Phase 4) |
| 4   | Placement constraints (§9)                                                                                                                 | only on demand                |

**1. Predecessor references.** Defined per segment: when a segment loses its
last `ACTIVE` replica (it becomes `REVOKING`, or is dropped as dead),
`Reconcile` records that replica as the segment's predecessor: task,
incarnation digest and `Since`. Every `PENDING` replica of the segment, and
the replica eventually promoted, carries the reference. Because it is in the
stored assignment, a new assigner leader reconstructs it like it reconstructs
`REVOKING` replicas, with no in-memory state. A split copies the reference to
both parts; a merge keeps it only if every part carries the same one, and
otherwise clears it (a cold miss, never a wrong answer). A pure addition
carries none. The assigner clears references at the first publish at least
`handoff_window` after the generation that stamped them (the replica's
`Since` names it), so assignments do not grow without bound.

Wire: a new `RangeTable` column parallel to `replica_tasks` (empty when no
replica has a reference, like `replica_states`), holding an index into the
assignment's tasks plus a `Since`; and a new `Assignment` list for tasks that
are referenced only as predecessors (a drained task that is lingering holds no
range, so it is absent from `Assignment.tasks`). Field numbers are assigned
when this is implemented; `Assignment` 9 and 10 are reserved for
delta-encoded watches and are not available. The reference is advisory, so
compatibility is easy: a reader that ignores the new fields only loses
warmth, never safety. EVENTUAL jobs never carry references. The column must
be encodable in the delta format that the delta-watch work defines.

**3. Application-held release.** Today a LEASED Rangelet acknowledges a
revocation by reporting, at its next (immediate) heartbeat, the generation it
installed. A hold would let the shim keep reporting the previous generation
until it has frozen the range or pushed its hottest keys to the successor.
Reporting a lower generation only delays release, which is safe (the
generation reported must still be stored with its `publish_id`, or the task
gets a lease-less reply; one gap is well within retention); and since
the revoking task's fence was raised at `G`, release by expiry still happens
at `fence_heartbeat_at + gap` whatever it reports, so a hold can never extend
a handoff past one lease gap. It trades availability (the range stays
unavailable while held) for warmth that survives the old owner dying right
after the move. Read-through makes it unnecessary for most stores, hence
Phase 4.

## Safety argument

**Setting.** A strong store: LEASED, `max_replicas = 1`. Fix a key `k` in
slot `s`. A **serving interval** of a shim process for `s` is a maximal
real-time interval during which it serves `s` in LEASED's sense (`Owns` true
under a covering lease). LEASED guarantees that at any instant at most one
process serves `s`.

**Lemma 1 (acknowledged ⇒ executed while serving).** A shim acknowledges a
command on `k` only if `Continuous` held at the post-check, after the backend
replied, for a handle taken before the command was sent. In a LEASED job
`Continuous` is true only if the task has served the key since the handle was
taken without interruption: no lost and regained range (`Since` would exceed
the handle's generation), no lease lapse (the lease epoch would differ), and
it serves now. The backend executed the command inside that span, so inside
one serving interval of this shim, in the epoch bound to that interval.
_Consequence:_ a `PENDING` shim, a `REVOKING` shim, and a frozen range
acknowledge nothing on their own authority. Serving a peer read acknowledges
nothing to a client either; the successor acknowledges what it does with the
result, under its own handle.

**Lemma 2 (serving intervals are ordered by generation).** Suppose process
`Q` serves `s` from a generation `g` in which it is `ACTIVE`. Once `Q` has
been released from a later revocation of `s`, it never serves from `g` again:
by acknowledgement it installed a generation at or past the fence and never
installs an older one; by expiry, every grant covering `g` has ended and
later grants carry `min_generation` above `g`; by death, likewise (the
leased design's safety argument, step 3). So the order of serving intervals
for `s` is the order of the generations in which their processes were
`ACTIVE`, and the interval immediately before a promotion belongs to the
replica whose departure left the segment without an `ACTIVE` replica: the
predecessor reference. Lapses and renewals split one process's `ACTIVE` run
into several intervals without anyone else in between (Lemma 5).

**Lemma 3 (frozen copies are immutable).** Commands enter a range only through
its gate with `Continuous` true; the freeze takes the gate exclusively, so it
happens after every command that entered, and nothing enters afterwards. Peer
reads are answered only from frozen namespaces, and an on-demand freeze runs
first. After the freeze, only deletions touch the namespace. Epoch namespaces
are never reused (a per-process counter under a per-process random tag), so a
fresh namespace is empty, and a backend that restarted is flushed before use.

**Lemma 4 (warming keeps the local namespace empty off the touched set).**
While `R` is warming, a key not in `T_R` has no entry in `R`'s namespace,
except while a command holding the key's lock is between its install and
adding the key to `T_R` (no other command on the key runs at this shim
meanwhile, and the entry it installed is `F[k]` itself). The namespace started
empty, and an entry appears only through an install or an execution, both
done under the key's lock by a command that adds the key to `T_R` before it
executes. `T_R` only grows until warming ends, and after that no key of `R` is
read through.

**Lemma 5 (resuming is sound).** A shim resumes a frozen range only if the
replica's `Since` equals the value `σ` it had when the shim last served the
range. `Since` is a generation from which the task has been `ACTIVE` for every
key of the range continuously; while that holds it only moves forward (merges
take the latest of the parts' values), and a return to `ACTIVE` resets it to
the returning generation, which is newer than any value it had before. So an
unchanged `σ` means the task was `ACTIVE` for `s` in every generation from `σ`
until now. With one replica no other task was `ACTIVE` for `s` in that span,
and by Lemma 2 no other process served `s` between the freeze and the resume.

**The abstract value.** At each instant let `S` be the process whose serving
interval for `s` started most recently (it may have ended), `N` its namespace
for `s`, and, if `S`'s range is warming, `F` the predecessor's frozen copy and
`T` the touched set. Define `Val(k)`: if `S` is warming and `k ∉ T`, `F[k]`
(nothing if `F` is unavailable); otherwise `N[k]`. Then:

- **An acknowledged command reads and updates `Val(k)` atomically.** By
  Lemma 1 it executed in `N` during `S`'s interval. If `S` is not warming, or
  `k ∈ T`, it executed on `N[k] = Val(k)`. If `k ∉ T`, the shim first read
  `F[k]` and installed it into `N`, where by Lemma 4 nothing was, so `N[k]`
  became `Val(k)`; adding `k` to `T` then left `Val(k)` unchanged; the command
  executed on it. A failed read-through turns `Val(k)` into nothing: a drop,
  which the droppable register allows at any time. Valkey executes commands
  one at a time, so commands in one namespace are totally ordered.
- **A change of owner does not change `Val(k)`, except by dropping it.** When
  `S'` takes over from `S`, `Val` switches from `S`'s state to `S'`'s. If `S'`
  warms from `S` (Lemma 2 says the reference names `S`'s interval, and `S`
  answers only from the namespace of the ownership whose `Since` bounds
  contain the reference's: an older namespace fails the lower bound, an
  ownership `S` never served fails the upper one), `Val'(k)` is `S`'s frozen
  `N[k]`, which by Lemma 3 is `S`'s final state minus drops, except where `S`
  was itself warming and never touched `k` (then it is nothing: a drop, the
  one-hop cost). Without a reference, or with a fresh
  epoch, `Val'(k)` is nothing: a drop. A resume (Lemma 5) keeps `N` and so
  `Val`.
- **Late effects are invisible or linearizable.** A command that passed its
  pre-check in `S`'s interval may execute in `N` after the interval ended
  (the process paused). It was not acknowledged as a success: its post-check
  fails, so it was answered `-MOVED` (read-only: no effect) or `-OWNERLOST`
  (outcome unknown). It executes before the freeze (it holds the gate). If
  `S'` later reads `k` through, it does so after the freeze, so after the late
  effect, and every acknowledged command of `S'` on `k` follows that read: the
  late effect is linearized at its execution, which precedes them. If `S'`
  touched `k` blindly first, `Val(k)` no longer depends on `N[k]` and the late
  effect is never observed: the command is treated as not having happened,
  which an unknown outcome allows. A late install has no effect on `Val` at
  all: it writes the value `Val` already had.
- **Drops** — eviction, TTL expiry (a transferred TTL never ends later than
  the original), garbage collection of frozen copies, a flushed backend, the
  end of a warm window — only ever remove a value.

Linearize each acknowledged command at its execution in the backend, which
lies between its invocation and its reply. The resulting order respects real
time, and every reply is what a droppable register returns at that point.
Commands with unknown outcomes are included at their execution if their effect
is ever observed and excluded otherwise. Linearizability is local, so
per-key linearizability is linearizability of the store (multi-key commands
are confined to one slot, which is one key position). ∎

**Where the at-most-one guarantee enters.** Lemma 1 (only a serving process
acknowledges) and Lemma 2 (serving intervals are disjoint and ordered) are
exactly LEASED's guarantee and its proof. Nothing in this design adds a
process that acknowledges without serving: `PENDING` replicas wait or
forward, revoking and frozen replicas only answer peer reads, and peer reads
acknowledge nothing to clients.

### Assumptions

- Everything LEASED assumes: the control-plane database never loses a
  committed write (and the restore procedure is followed), clock _rates_ drift
  by at most 1%, an admin key is as trusted as the tasks.
- **The shim is the only client of its backend**, and the backend never
  returns data from before its current `run_id` (no persistence; the shim
  flushes after every restart anyway). A second writer to the backend voids
  everything.
- The backend executes each command atomically, and a `RESTORE` fails rather
  than overwrite an existing key.
- Peer reads are answered only by the shim incarnation that holds the frozen
  copy (incarnation digests in references; the shim checks its own).
- Valkey's own TTL clock (wall time on the node) behaves as Valkey documents:
  a wall-clock step on a node shifts its TTLs. That is Valkey's existing
  behavior and only affects when keys drop.

### Testing the argument

The leased design ships its proof as a deterministic simulation. This design
does the same in two layers: a model of the shim (gate, epochs, touched sets,
peer reads, late execution) added to the LEASED simulation, checking every
history against a droppable-register linearizability checker; and an e2e lane
running real shims and Valkey under `kill -9`, `SIGSTOP` pauses, partitions
between shims and from the control plane, Valkey restarts, and rolling
restarts, checking the client-observed history with the same checker.

## Failure analysis

| Failure                                                          | Effect                                                                                                                                                                         |
| ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Old owner dead at a move                                         | Handoff waits out its lease (`lease_duration + 500ms` after its last heartbeat). Peer reads fail fast; the range starts cold.                                                  |
| Old owner partitioned from the control plane, reachable by peers | It serves until its lease runs out; then it is released by expiry. Its frozen copy is still readable, so the range is warm. With forwarding (§7) clients wait less.            |
| Partition between old and new owner                              | Peer reads time out; the circuit breaker makes the window cold. Misses only.                                                                                                   |
| Control plane down longer than the lease                         | Every shim stops serving (`-CLUSTERDOWN`). Data is kept; on renewal ranges whose `Since` did not change resume warm (Lemma 5). Routing keeps working from the last assignment. |
| Shim crash, backend alive                                        | The task restarts under a new incarnation: `PENDING` until its predecessor's lease has expired. The new shim flushes the backend; its ranges start cold.                       |
| Backend restart                                                  | The shim sees a new `run_id` and flushes before serving. Everything it held, frozen copies included, is dropped. In-flight mutations get an error with an unknown outcome.     |
| Backend out of memory                                            | Eviction drops keys (allowed). With `noeviction`, writes fail with Valkey's error.                                                                                             |
| Process pause (GC, VM freeze) on the old owner                   | Its late commands fail the post-check; mutations answer `-OWNERLOST`. Lemma 3 keeps late effects out of what successors read except as linearizable effects.                   |
| Clock step on a node                                             | Leases use monotonic clocks; TTL transfer uses intervals. Valkey's own TTLs on that node shift, as without the shim.                                                           |
| Stale client routing                                             | `-MOVED` or `-TRYAGAIN`, then the right node.                                                                                                                                  |
| A peer reading frozen data it should not                         | Prevented by the per-store peer credential. A frozen copy is no more sensitive than the live store.                                                                            |

## What it costs

- **Not fail static.** A control-plane outage longer than `lease_duration`
  takes the store down, and its load falls on the database. This is LEASED's
  price; it is why the lease should be sized to the outages to ride out, why
  the control plane should run with several replicas, and why
  `LeaseRenewalFailures()` must page. What the design adds is that the data
  survives the outage.
- **One handoff of unavailability per moving range**, as LEASED: sub-second
  when the old owner is healthy, up to a lease gap when it is not.
- **Latency per command.** An in-host hop to the backend, a lock-free handle
  and two `Continuous` checks, a shared lock on the range's gate. During warm
  windows, one peer round trip on a key's first touch, and a per-key lock.
- **Memory.** Touched sets during warm windows (bounded: overflow ends the
  window), fill-lease tokens, frozen copies kept for the grace period, and a
  few bytes of prefix per key.
- **One node per hot key** and 16,384 positions of balancing granularity.
- **A command subset.** Applications using scripts, transactions across
  slots, or blocking commands cannot use a strong store unchanged.
- **No warmth across shim restarts** in v1 (the backend is flushed).

## Alternative: Ranger as the placement brain for Valkey Cluster

Valkey Cluster divides its keyspace into 16,384 hash slots, and Valkey 9.0
added **atomic slot migration** (`CLUSTER MIGRATESLOTS`, progress through
`CLUSTER GETSLOTMIGRATIONS`, `CLUSTER CANCELSLOTMIGRATIONS`): the source
snapshots the slots in a forked child, streams the mutations made meanwhile,
pauses writes briefly once the backlog is small, and the target takes the
slots over and announces it to the cluster, after which the source deletes its
copy (<https://valkey.io/topics/atomic-slot-migration/>). Ranger could drive
it: a PREHASHED job over slot positions, the balancer's moves translated into
`MIGRATESLOTS`, load from per-slot statistics.

What that buys is real: load-aware balancing and hot-slot isolation for an
unmodified Valkey Cluster, warm moves done by Valkey itself, Valkey's mature
replication for availability, no shim on the data path.

What it cannot buy is this document's goal. The authority over who owns a
slot stays Valkey's cluster bus (gossip and config epochs), not Ranger's
leases. Replication is asynchronous, so a failover can lose acknowledged
writes, and a primary cut off from the majority keeps accepting writes until
its node timeout passes; Valkey Cluster documents that it does not provide
strong consistency. Ranger would be advising a system whose consistency it
does not control.

It fits a **durable** tier (replicated, highly available, eventually
consistent across failover), which is a separate product decision and can be
built later without touching this design. For a cache that must never serve a
replaced value, the shim owns the decision.

## Other alternatives considered

| Alternative                                                 | Why not                                                                                                                                                                                                            |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Clients check ownership, shared Valkey behind them          | A client cannot know it is the only writer; the check has to sit where the data is. Same reason `ranger sidecar` refuses LEASED jobs.                                                                              |
| Shim in front of a backend other processes can reach        | One other writer voids the guarantee. Exclusive access is the premise.                                                                                                                                             |
| Ownership check inside Valkey (a module)                    | Needs a Rangelet in C, or an RPC per command to a local agent (`ranger adapter` has `Owns` and handles over gRPC, at a round trip each). A module crash takes the backend down. Possible later if the hop matters. |
| Bulk transfer on move (push the range, then promote)        | Lengthens the handoff by the transfer, or needs a dual-write phase. Read-through is lazy and adds nothing to the handoff. Kept as an opt-in (Core change 3).                                                       |
| Fencing inside Valkey (a script comparing a deadline)       | Unneeded: the post-check plus `-OWNERLOST` already bounds late effects, and a deadline would tie safety to the node's wall clock.                                                                                  |
| Tombstones stored in Valkey                                 | Eviction can remove them, and an evicted tombstone is a resurrection. The touched set lives in shim memory and is bounded by ending the window early.                                                              |
| Ranger's `Since` as the backend namespace                   | Merges move `Since` forward without any loss of ownership, orphaning data (§4).                                                                                                                                    |
| `-MOVED` for a mutation that lost ownership after executing | Cluster clients retry it automatically; non-idempotent commands would apply twice.                                                                                                                                 |
| Acknowledging deletes on `PENDING` replicas                 | Unsafe (§7).                                                                                                                                                                                                       |
| `max_replicas > 1` read replicas                            | Each backend is an independent copy; a write reaching one leaves the others stale. Replicas would need a replication protocol.                                                                                     |

## Open questions

1. **Slot positions versus native hashing.** Decided slots, for unmodified
   clients. Is there demand for a native-hash mode for Ranger-SDK clients?
2. **Defaults.** `handoff_window` (60s), frozen-copy grace (2 ×), peer-read
   timeout (50ms), `PENDING` wait (100ms), touched-set budget. To be set from
   the simulation and an e2e workload.
3. **`handoff_window` in `JobSpec` or a server setting.** It changes only how
   long references are kept, not safety, so a per-job field is convenient but
   not required.
4. **Warmth across shim restarts.** A restarted shim could treat the backend
   it finds as its predecessor incarnation's frozen copy instead of flushing
   it. Sound only if the predecessor is provably stopped (its in-flight
   commands land under its tag, which helps) and the reference names the
   predecessor incarnation. Worth doing if rolling upgrades of the shim alone
   (backend kept) are common.
5. **Multi-hop read-through** (§6): more warmth after back-to-back moves, at
   the price of keeping touched sets as long as frozen copies.
6. **`MULTI`/`EXEC` and scripts over one slot.** Safe in principle (one
   backend, one position, one post-check for the batch), deferred for scope.
7. **Hot keys.** A client-side near cache invalidated by the owner would need
   its own lease protocol; out of scope until a store needs it.
8. **Delta-encoded watches.** The predecessor column has to fit the delta
   format being designed; coordinate before either lands.

## Rollout

| Phase | Ships                                                                                                                                                                                                                                   | Core changes | Done when                                                                                                                                                                |
| ----- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 0     | This document                                                                                                                                                                                                                           | none         | accepted                                                                                                                                                                 |
| 1     | `ranger kvshim` with cold moves: cluster protocol over slot positions, the command path with post-check and `-OWNERLOST`, exclusive and flushed backend, epoch namespaces, freezing, resume after a lapse, fill leases, versioned fills | none         | the shim model in the LEASED simulation passes the linearizability checker over thousands of seeds; the e2e fault lane passes; the docs describe the store and its costs |
| 2     | Warm handoff: predecessor references, peer reads, touched sets, frozen-copy grace, lingering drain                                                                                                                                      | 1, 2         | the simulation also checks that a promoted replica's reference names the previous serving interval; warm hit rate after a move measured in e2e                           |
| 3     | `ranger kvproxy`; forwarding from `PENDING` to a still-serving owner; Memcached backend                                                                                                                                                 | none         | checker passes with forwarding enabled                                                                                                                                   |
| 4     | On demand: application-held release, placement constraints, warmth across shim restarts                                                                                                                                                 | 3, 4         | as each is designed                                                                                                                                                      |

Phase 1 needs no change to Ranger at all: it is an application of LEASED, in
the shape `examples/kvcache` already shows, with a real backend behind it.
That ordering is deliberate. It puts the guarantee, and the checker that
proves it, in place before any optimization, and it keeps every change to
Ranger's wire format advisory.
