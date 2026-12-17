# Delta-encoded assignment watches

Status: **accepted, implemented** on `feat/delta-watch`.
Implementation must follow this document; a change to a rule below changes
this document first. Builds on [architecture.md](architecture.md)
(Distributor), the wire `Assignment` / `RangeTable` of
`proto/shared/v1/types.proto`, and the LEASED rules of
[leased-consistency.md](leased-consistency.md) (`publish_id`).

## Goal

A large job — 1,000 tasks × ~150 ranges = 150,000 ranges — encodes to about
3 MB per assignment. Every watcher (every router, every rangelet, every
`ranger adapter`) receives the whole thing on every generation although a
generation typically changes 1–9% of the ranges and a handful of tasks.
A watcher should receive only what changed between the generation it holds
and the new one, which cuts bandwidth and client CPU (no 3 MB decode, no
150,000-range rebuild), **with no loss of correctness**: a client must never
end up holding an assignment that differs from the server's. For a LEASED job
that matters doubly — `Owns` answers come from it.

### Not goals

- Hierarchical distributors (relays fanning out to watchers). Out of scope.
  Deltas are content-addressed (Decision 3), so a relay could forward them
  verbatim later; nothing here builds one.
- Deltas on `GetAssignment` (unary, read once) or in the store (it keeps
  whole generations; `history_limit` bounds it).
- Deltas on `ranger adapter`'s routing-table stream to local thin clients
  (Decision 9).

## Measured

`TestDeltaSavings` and the `BenchmarkDelta*` benchmarks in
`pkg/keyspace/delta_bench_test.go`, on a 1,000-task × 150-range assignment
(150,000 ranges, one replica each, task ids, addresses and incarnations as a
StatefulSet would have them), one generation later with `churn` × 150,000
range operations: a mix of replica moves, splits, merges, replicas added and
removed and `Since` restarts (`evolve` in `delta_test.go`). gzip at the
default level, as Connect compresses.

| churn | full (proto) | full (gzip) | delta (proto) | delta (gzip) | delta / full (gzip) |
| ----: | -----------: | ----------: | ------------: | -----------: | ------------------: |
|    1% |  1,736,399 B | 1,406,172 B |      12,541 B |      7,045 B |                0.5% |
|    3% |  1,737,069 B | 1,394,488 B |      36,398 B |     20,352 B |                1.5% |
|    9% |  1,738,597 B | 1,371,445 B |     107,513 B |     59,466 B |                4.3% |

A watcher's CPU per generation (AMD EPYC 7413, 3 cores, a loaded machine):

| churn | full: unmarshal + decode + digest | delta: unmarshal + apply + verify |
| ----: | --------------------------------: | --------------------------------: |
|    1% | 38–48 ms, 13.8 MB, 155,027 allocs |         ~25 ms, 5.2 MB, 38 allocs |
|    3% | 43–45 ms, 13.8 MB, 155,076 allocs |         ~24 ms, 5.4 MB, 38 allocs |
|    9% | 44–51 ms, 13.8 MB, 155,158 allocs |         ~24 ms, 6.0 MB, 38 allocs |

The CPU saving is smaller than the bandwidth saving, on purpose: applying a
delta still copies the 150,000-entry range slice (it is a new immutable
assignment; `Current` callers keep the old one) and verifies the digest over
the whole result, ~18 ms of it (`BenchmarkDigest`). That pass is the price of
"never silently wrong" and is not negotiable here; what deltas remove from
the client is the 150,000 allocations of a full decode (GC pressure) and the
bytes. A watcher that does not accept deltas pays nothing new. On the
server, one decode + digest + diff per publish per replica costs ~40 ms
(`BenchmarkDeltaServer`), independent of the number of watchers.

## Decisions

### Decision 1: a delta is its own message, sent as a new arm of the watch stream's oneof

```proto
message WatchAssignmentResponse {
  oneof event {
    shared.v1.Assignment assignment = 1;
    Keepalive keepalive = 2;
    shared.v1.AssignmentDelta delta = 3;   // new
  }
  bytes assignment_digest = 4;             // new: with `assignment`, to callers that accept deltas
  bool more_follows = 5;                   // new: with `delta`, more deltas of one path follow
}
message WatchAssignmentRequest {
  ...
  bool accept_deltas = 4;                  // new
  bytes known_digest = 5;                  // new
  uint32 deltas_since_full = 6;            // new: for the resync, across streams
}
```

`shared.v1.AssignmentDelta` is a new message (Decision 2). `Assignment`'s
reserved fields 9 and 10 stay reserved, never used; their comment now says so.

Rejected: **carrying the delta inside `Assignment` (fields 9/10, as the
reservation once intended).** Then an `Assignment` value would sometimes be a
partial one, and every reader of the type — `keyspace.FromProto`, the store,
`GetAssignment`, `ListGenerations`, the adapter, generated stubs in other
languages — would have to recognize and refuse a delta-shaped value. A reader
that predates the fields would see an assignment with missing ranges: refused
at best (fail static), misread at worst. A separate type makes "is this a
delta" a type distinction checked by the compiler, and the old oneof arms are
untouched. Adding a oneof arm and fields is wire- and `buf breaking`-safe.

Rejected: **a second RPC** (`WatchAssignmentDeltas`). Two streams to keep in
step for one job, twice the access checks and watch caps, and a client that
wants a full assignment after a failed delta would switch RPCs. The single
stream already carries "what changed since what you hold".

### Decision 2: the delta is range-segment replacements plus a task-table delta keyed by task id

```proto
message AssignmentDelta {
  string job_id = 1;            // the base (and target) job
  uint64 base_generation = 2;
  bytes  base_digest = 3;       // digest of the base the delta applies to
  JobRef job = 4;               // the target's header, as in Assignment
  uint64 generation = 5;
  google.protobuf.Timestamp created_at = 6;
  AssignmentStats stats = 7;
  string publish_id = 8;
  uint32 min_replicas = 9;
  bool   leased = 10;
  repeated string removed_task_ids = 11;
  repeated AssignedTask upserted_tasks = 12;  // added or changed, whole
  RangeEdits range_edits = 13;
  bytes  digest = 14;           // digest of the target
}
message RangeEdits {            // one entry per edit, column-wise
  repeated uint32 keep = 1;     // base ranges left as they are before the edit
  repeated uint32 remove = 2;   // base ranges the edit replaces (>= 1)
  repeated uint32 add = 3;      // ranges replacing them (>= 1)
  RangeTable ranges = 4;        // the added ranges of every edit, in order
}
```

**Ranges.** An edit replaces a run of consecutive base ranges — a key segment
`[s, e)` whose ends are boundaries in both base and target — with the target's
ranges over the same segment. A replica change is remove 1 / add 1; a split
remove 1 / add 2; a merge remove 2 / add 1; a run of neighbouring changes is
one edit. Edits are positional (`keep`, `remove`, `add` counts, varints of a
byte or two) rather than keyed by start: the start of a segment is implied by
the base, so the only keys on the wire are the starts _inside_ an edit, after
the first. The added ranges reuse `RangeTable`, column-wise as in a full
assignment, with one difference: the first range of each edit starts where the
first replaced range did, so its `start_deltas` entry is 0; the others are
relative to the previous range of the edit. `replica_since` is an age against
the target generation, `replica_states` follow the full table's rules
(present for every replica iff `leased`, LEASED states only).

Every range of the target that is not identical to a base range (same start,
same end, same replicas in the same order with the same `Since` and state)
lies in an edit. `Since` is absolute in the model, so ranges nobody touched do
not change between generations even though their wire _age_ does.

**Tasks.** `replica_tasks` of the added ranges index the **target task table
sorted by task id** — the order `ToProto` emits — which the client rebuilds
from its base table, `removed_task_ids` and `upserted_tasks`. Ranges that did
not change refer to tasks by id in the client's model, so a task added or
removed (which shifts every later index of a full table) costs one entry, not
a rewrite of every replica that names a later task. A 1,000-task table is
~85 KB; resending it with every delta would dwarf a 1%-churn range delta.

Rejected: **a delta at the wire level** (patching `RangeTable` columns by
position). Indexes into the sorted task table shift whenever a task joins or
leaves, and ages in `replica_since` change for every replica every
generation, so nearly every column entry would differ. The model level has
neither problem.

Rejected: **a delta-local task dictionary** (the delta names the task ids its
ranges use). Self-contained, but at 1% churn the edited ranges name most of
the 1,000 tasks: ~30 KB of ids against zero for indexes into a table the
client already has.

Rejected: **keyed edits** (`replace [start, end) with ...` carrying both
bounds). Two 8-byte-ish keys per edit where positional counts take two or
three bytes; both are equally checkable (Decision 4).

### Decision 3: identity is a content digest, not (job id, generation, publish id)

`keyspace.(*Assignment).Digest()` is SHA-256 over a canonical, versioned
encoding (`ranger-assignment-digest/v1`) of everything a `keyspace.Assignment`
exposes: job id, namespace, name, generation, leased, publish id, min
replicas, stats, the task table sorted by id (id, incarnation, address, zone)
and every range (start, then each replica's task, `Since` and state, in
order). `Task.Capacity` (not on the wire) and `created_at` (not in the model)
are not covered. A test mutates each field of the model in turn and fails if
the digest does not change, so a field added later cannot silently escape it.

A delta names its base by `base_digest` and its result by `digest`. A client
applies a delta only to an assignment whose digest is `base_digest`, and
installs the result only if its digest is `digest`.

Why a digest and not the header numbers: (job id, generation) does **not**
identify content. After a database restore the leader may republish a
generation number with different content (architecture.md's known edge case),
and for EVENTUAL jobs `publish_id` is empty. A delta computed against one
"generation 41" applied to the other would produce an assignment no server
ever published, silently. With the digest it cannot: the base check refuses
it, and even a wrong base check is caught by the result check. The same rule
covers a recreated job (the job id is in the digest) and LEASED `publish_id`
(in the digest): a delta never applies across them.

SHA-256 rather than a 64-bit hash: the cost is the canonical encoding's walk
over 150,000 ranges either way (a few ms, measured below), and a 256-bit
digest makes "the result is exactly the server's assignment" a statement
nobody has to argue about. The digest protects against bugs and mismatched
bases; the server is trusted for content, as it is for full assignments.

**Changing the encoding later.** A client that finds a full assignment's
digest differs from its own turns deltas off for good (Decision 4), so a
server must never start sending digests of another encoding to clients that
did not ask for it: one server upgrade would silently turn deltas off across
the fleet. A `v2` encoding therefore comes with a new request field (say
`repeated uint32 digest_versions`, the encodings the client can compute); a
server sends `v2` digests and `v2`-based deltas only to clients that list it
and keeps sending `v1` to every other. `v1` is the implied version of a
request that lists none.

### Decision 4: the client verifies, and on any doubt falls back to a full assignment

The Go SDK's Watcher:

1. **Asks**: every dial sets `accept_deltas` (unless `Config.DisableDeltas`).
   An older server ignores the field and keeps sending full assignments.
2. **Learns support from the server**: a server that can send deltas puts
   `assignment_digest` beside every full assignment it sends a delta-accepting
   watcher. Only then does the Watcher compute digests at all, so against an
   older server it spends no CPU on them. It computes the digest of the full
   assignment it decoded and compares: a mismatch means the two sides
   canonicalize differently (a future digest version, a bug), so it logs an
   error, installs the assignment (it is a valid full one), stops asking for
   deltas for its lifetime and redials at once so the server stops computing
   them for it. `Watcher.AcceptsDeltas` reports the state.
3. **Applies** a delta only when it holds the base: same job id, generation
   `base_generation`, digest `base_digest`. `keyspace.ApplyDelta` checks every
   count and index against the base and the delta's own columns before
   allocating anything for them, in 64-bit arithmetic so no wire value wraps
   on a 32-bit platform (a hostile or corrupt delta is an error, never a
   panic or an unbounded allocation — fuzzed, and tested under
   `GOARCH=386` in CI), validates the result like `FromProto` does, and
   compares its digest with `digest`.
   A watcher several generations behind is sent a **path** of deltas, each
   but the last marked `more_follows` on the response. It collects the path
   and applies it with `keyspace.ApplyDeltaPath`: the first delta must start
   at the held assignment, each later one must continue the one before (same
   job, based on its generation and the digest it claims), and only the end
   is digested and compared. That is sound because the end's digest covers the
   whole assignment: an intermediate that is wrong either changes the end
   (and the comparison fails) or is entirely replaced by a later delta (and
   does not matter). The Watcher installs once, so hooks see one change.
   Rejected: a `more_follows` field on `AssignmentDelta` — the deltas in the
   distributor's chain are shared by every stream and immutable, while
   whether one is followed is a property of one stream's send; the response
   carries it.
4. **Falls back**: on any failure — base mismatch, malformed delta, digest
   mismatch — it discards the delta, **keeps serving the assignment it holds**
   (fail static, unchanged), and redials _without_ `known_digest`, so the
   server answers with a full assignment. Redials after a rejected delta
   back off by how many streams in a row ended so with nothing installed in
   between. Three deltas in a row that fail verification turn deltas off for
   the Watcher (an error is logged); so do three streams in a row ended by a
   rejected delta of any kind — one never asked for, one against an
   assignment the Watcher does not hold — with nothing installed in between,
   so a server that keeps sending unusable deltas cannot keep the Watcher
   redialing every few hundred milliseconds. A path the server breaks off
   (anything but its next delta arrives, the stream ends, or it goes quiet)
   or that grows past 16 deltas or past the read limit in total counts as a
   verification failure: the Watcher discards it rather than wait, and never
   buffers more than that. A single base mismatch is not a verification
   failure: it has an innocent cause (Decision 7). Any full assignment that
   decodes and whose digest checks out ends the streak, whether or not the
   Watcher installs it (it ignores one of a job it left, or of an older
   generation), since it shows the server answering the redial as it
   should.

Nothing else changes for consumers: `OnApply` hooks, `Subscribe`, `Current`,
`WaitGeneration`, the refusal to re-adopt a job it left, and the rule that a
lower generation of the same job is ignored all run on the assembled
assignment exactly as on a decoded full one.

### Decision 5: the distributor computes one delta per publish and keeps a short chain

When the distributor installs a new generation of a job it already holds, it
decodes it (it has the previous one decoded), computes its digest and the
delta previous → new **once**, and keeps it in a chain on the new cached
version: the deltas that lead to it, oldest first. A watcher holding digest
`B` is sent the chain's deltas after the one whose base is `B` — usually just
the newest, since almost every watcher is at the previous generation; a
watcher that fell a few generations behind (a slow reader, a redial across a
publish) gets several small deltas instead of one large assignment.

The chain is bounded twice: at most 8 deltas, and only as many as together
stay within half the full assignment's encoded size — a path longer than that
is never sent (Decision 6), so it is not kept.

Memory: a `Version` (what streams hold and send) keeps the wire assignment,
its digest and its chain, never a decoded assignment. Only the cache entry
keeps the newest decoded assignment, to diff the next publish against. A
decoded 150,000-range assignment is about 9.8 MB, 5.9× its 1.66 MB encoding
(`TestVersionMemory`); a stream stuck sending an old version to a slow client
pins that version's encoding and deltas, never a decoded one
(`TestOldVersionRetainsNoModel`). Per cached job: one decoded assignment,
plus at most half an assignment of deltas per version still referenced. CPU
is one decode, one digest and one diff per publish per replica (~40 ms at
150,000 ranges), independent of the number of watchers.

The decode is eager: every publish of a cached job is decoded and diffed,
whether or not a delta-accepting watcher is connected. Rejected: decoding only
once such a watcher exists. Every Go SDK watcher accepts deltas by default,
so a watched job almost always has one, and the saving is for jobs read only
by `GetAssignment` or watched only by old clients. Lazy decoding would add a
state — a version without a digest — that either puts the first deltas one
generation late or a ~40 ms decode in the subscribe path, for a cost that is
bounded per publish and has an off switch (`ranger.disable_watch_deltas`).

Every replica builds its own chain, but digests are derived from content
alone, so the chains of two replicas that installed the same generations
agree: a watcher whose stream moves to another replica (a drain, a
rebalance of connections) sends its `known_digest` there and keeps getting
deltas.

The chain restarts (the new version has no deltas leading to it) when the job
id changes (recreated job), when the generation does not increase (a restored
history installed downwards), when the store's assignment cannot be decoded,
or when the new delta alone is over the size limit.

Rejected: **cache the last K full generations and compute a delta per
watcher's base on demand.** K full assignments of memory per job, a diff per
distinct base under the fan-out path, and coordination between concurrent
streams wanting the same diff — to serve the rare watcher that is not at the
previous generation, which the chain serves anyway for the last 8.

Rejected: **compute deltas per watcher.** O(watchers × ranges) per publish:
the cost deltas exist to remove.

Rejected: **only prev → new, full otherwise.** Simpler by one loop, but a
watcher that skipped one generation (the distributor coalesces slow
subscribers to the newest) would get a full assignment exactly when it is
already slow.

### Decision 6: the server sends a full assignment whenever a delta is not clearly better

For a watcher that accepts deltas, the stream sends a full assignment (with
its digest) instead of deltas, counted in `ranger_watch_delta_fallbacks` by
reason:

| reason         | when                                                                                                |
| -------------- | --------------------------------------------------------------------------------------------------- |
| `no_base`      | the watcher holds nothing, sent no `known_digest`, or holds another job                             |
| `base_unknown` | its digest is not in the chain (too old, restored history, a replica that skipped that generation)  |
| `too_large`    | the deltas from its base add up to more than half the full assignment                               |
| `resync`       | it has received 64 deltas since its last full assignment, across streams (`deltas_since_full`)      |
| `unavailable`  | deltas are off on the server (`ranger.disable_watch_deltas`) or the assignment could not be decoded |

**Half** because past that the saving no longer pays for a second code path
on the client, and because a delta that large means most of the keyspace
moved (a bootstrap-like rebalance), where the full assignment compresses as
well. **Resync every 64**: every delta is verified by a digest covering the
whole model, so a resync is not needed for correctness of anything the digest
covers; it bounds the damage of a future field that both the delta and the
digest forgot (the field test of Decision 3 guards that too), at ~1.5% of
full-assignment bandwidth. The count is the client's: it reports the deltas
it applied since its last full assignment when it redials
(`deltas_since_full`), so a client whose streams are recycled (proxy
timeouts, replica drains) more often than every 64 generations is still
resynced. A watcher that already holds the version to send is sent nothing.

Old clients (no `accept_deltas`) get exactly what they got before: full
assignments, no digest, no new events.

Server kill switch: `ranger.disable_watch_deltas`
(`RANGER_DISABLE_WATCH_DELTAS`, default false; negative so that a zero-valued
config means the default). Set, the server behaves like one that predates
deltas — no digest, no delta, no decode — and the SDK keeps working on full
assignments.

### Decision 7: the stream tracks what each watcher holds

The handler keeps, per stream, the job id, generation and digest the watcher
holds: from the request at first (`known_digest` only with `accept_deltas`),
then from each message sent that the watcher applies. The SDK ignores a lower
or equal generation of the job it holds (a restored history), so sending one
leaves the held state alone, and the next generation (published above
anything a task applied) reaches it as a full assignment, its base being
outside the restored chain. If a watcher ignores anything else (the Go SDK
refuses to re-adopt a job it left), the server's idea is wrong; the next
delta then fails the watcher's base check and it redials for a full
assignment. Either way the watcher is never wrong, only briefly behind.

### Decision 8: metrics

| metric                                      | type           | what                                                                              |
| ------------------------------------------- | -------------- | --------------------------------------------------------------------------------- |
| `ranger_watch_sent_bytes{kind=full\|delta}` | counter, bytes | encoded size (before compression) of assignments and deltas sent on watch streams |
| `ranger_watch_delta_ratio`                  | histogram      | per delta sent: its size / the size of the full assignment it stands for          |
| `ranger_watch_delta_fallbacks{reason}`      | counter        | full assignments sent to delta-accepting watchers, by the reasons of Decision 6   |

`sum(rate(ranger_watch_sent_bytes{kind="delta"}))` against
`kind="full"` is the bandwidth split; a high `base_unknown` rate means
watchers fall further behind than the chain covers.

### Decision 9: `ranger adapter` keeps sending full routing tables to local clients

The adapter's `RouterService.WatchAssignment` serves thin clients (the Python
`LocalRouter`) on the same host or pod, over loopback or a Unix socket, and
already sends a reduced routing table rather than the assignment. Bandwidth
there is not the constraint, and a delta protocol would have to be
reimplemented — apply, canonical digest, fallback — in every thin client and
kept in conformance with Go, which is the opposite of what the adapter is for.
The network hop the adapter does make, to the control plane, is a Go Watcher
and gets deltas like any other. Revisit if thin clients' decode time of large
tables shows up in measurements.

## Compatibility

| server ↓ / client →                | old SDK         | new SDK                                                             |
| ---------------------------------- | --------------- | ------------------------------------------------------------------- |
| old server                         | full            | full (`accept_deltas` ignored; no digest, so the SDK computes none) |
| new server (default)               | full, no digest | full first (with digest), then deltas                               |
| new server, `disable_watch_deltas` | full            | full, no digest                                                     |

`Assignment` is unchanged on the wire; `GetAssignment`, `ListGenerations`, the
store and the adapter's routing tables are untouched. `rangertest` (the
in-process fake server) sends deltas to accepting clients like the real one,
so applications' tests exercise the same path.

## Results

- Bandwidth: see Measured — 0.5% / 1.5% / 4.3% of the gzip-compressed full
  assignment at 1% / 3% / 9% churn of a 150,000-range job.
- Real control plane (`TestLargeAssignmentOverWatch`, `internal/app`,
  integration): a 1,500-task × 150-range job (225,000 ranges); one task
  leaves; a delta-accepting watch and a full watch read the next generation
  over the real Connect stack with gzip, and the delta reproduces the full
  assignment's digest; the SDK Router following the job reaches the same
  digest. Measured: the full assignment is 2,576,641 bytes (95,679 on the
  wire: a fresh bootstrap's evenly spaced, round-robin ranges compress far
  better than a long-running job's), the delta 1,537 bytes (552 on the
  wire) — 0.58% of the wire bytes. The test requires under 5%.
- Correctness: `TestDeltaProperty` (3,000 random histories of 4 steps,
  LEASED and EVENTUAL, task churn, splits, merges, rewrites: apply(prev,
  delta(prev, next)) == next and digests equal), `FuzzApplyDelta` (a malformed
  delta is an error, never a panic or an invalid result),
  `TestDigestCoversEveryField` / `TestDeltaCarriesEveryAssignmentField`
  (reflection guards for fields added later).
