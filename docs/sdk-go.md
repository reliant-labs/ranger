# Go SDK

Ranger's Go SDK lives in the main module
(`github.com/reliant-labs/ranger`):

| Package                       | For                                                                      |
| ----------------------------- | ------------------------------------------------------------------------ |
| `pkg/routing`                 | **Clients**: route an application key to the task that owns it.          |
| `pkg/rangelet`                | **Servers**: join the job, learn which keys you own, report load.        |
| `pkg/keyspace`                | The shared model (`Key`, `Range`, `RangeAssignment`, `Assignment`).      |
| `pkg/rangerclient`            | Shared connection config (`Config`, `Job`) and the assignment `Watcher`. |
| `pkg/rangerclient/rangertest` | An in-process fake Ranger for your tests.                                |

Both libraries have the same lifecycle: `New(cfg)` validates and builds (no
network), `Start(ctx)` begins the background work, `Close` stops it. Both
`routing.Config` and `rangelet.Config` embed `rangerclient.Config`:

```go
cfg := rangerclient.Config{
	Target: "https://ranger.example.com",          // base URL; scheme required
	APIKey: os.Getenv("RANGER_API_KEY"),            // sent as X-API-Key
	Job:    rangerclient.Job{Namespace: "prod", Name: "kvcache"},
	// HTTPClient, Logger, Backoff, Prehashed, ReadMaxBytes are optional.
}
```

Use an `https://` Target: an API key sent over plain `http://` to a host that
is not loopback is logged as a warning. `ReadMaxBytes` bounds one message
received from the server (default 64 MiB, so a large job's assignment fits;
negative removes the limit). The watch stream accepts gzip.

The watch also asks for **deltas**: after the first full assignment, a server
that supports them sends each new generation as the changes since the one
held — for a large job, a fraction of a percent of the bytes. The SDK applies
a delta only to the exact assignment it was computed against, checks that
the result's SHA-256 digest is the server's, and otherwise discards it, keeps
serving what it holds and redials for the full assignment, backing off while
deltas keep being rejected; after three deltas in a row fail verification (or
a full assignment's digest differs from its own) it stops asking, which
`Watcher.AcceptsDeltas` reports. A watcher several generations behind
applies the whole path of deltas and installs once, so hooks, `Subscribe`,
`WaitGeneration` and fail-static behave the same either way. Set
`DisableDeltas: true` to ask for full assignments only. In tests,
`rangertest` sends deltas like the real server (`rangertest.WithoutDeltas()`
for one that predates them; `CorruptDeltas`, `CorruptAssignmentDigests`,
`SendBaselessDeltas` and `AssignmentsSent` exercise and observe the
fallback).

The SDK methods use Ranger's own types, not generated Connect clients or
protobuf messages. Use the generated types directly only when calling the
control-plane API yourself.

A runnable end-to-end example is [`examples/kvcache`](../examples/README.md).

## Router: routing requests

```go
ck, err := routing.New(routing.Config{Config: cfg})
if err != nil { /* bad config */ }
if err := ck.Start(ctx); err != nil { /* ... */ }
defer ck.Close()

if err := ck.Ready(ctx); err != nil { /* no assignment within ctx */ }

route, ok := ck.RouteString("user:42")
if !ok { /* no assignment yet */ }
// send the request to route.Address
```

`New` only validates; `Start` returns at once and follows the job's assignment
in the background; neither fails if Ranger is unreachable. `Ready` blocks until the first
assignment arrives. After that, `Route` never touches the network: it hashes
the key and does a binary search on a local, immutable copy of the assignment.
A Router is safe for concurrent use; create one and share it.

- `Route([]byte)`, `RouteString(string)`: hash with the job's hash function.
  `RouteKey(keyspace.Key)` takes a ready-made range key (required on a
  `Prehashed` job, where `Route` panics).
- A `Route` carries the chosen replica (`TaskID`, `Address`), every replica of
  the range (`Replicas`, for failover) and the `Generation` it was computed from.
- With more than one replica per range, a `Picker` chooses; the default is
  `routing.UniformRandom`. Set `routing.Config.Picker` for something smarter, for
  example power-of-two-choices on your own in-flight counters.
- **Hot ranges.** When Ranger replicates a hot range (a job whose
  `max_replicas` exceeds `min_replicas`), the extra replicas exist to spread
  that range's load. The Router knows which ranges those are: the assignment
  carries the job's `min_replicas`, and a range whose routable replicas
  outnumber it is _load-replicated_ (`routing.LoadReplicated`; `min_replicas`
  0, from an older control plane, means unknown, so none is). Such a range is
  picked with `routing.Config.HotPicker`. A nil `HotPicker` follows `Picker`:
  a Router at the Go default (`Picker` nil, so `UniformRandom`) spreads hot
  ranges too, even a single hot key's requests over every replica, while one
  configured for affinity (`Picker: routing.Rendezvous`) keeps it on hot ranges
  as well. To keep per-key affinity on ordinary ranges and spread only the
  hot ones, as `ranger extproc` and `ranger adapter` do by default, set
  `Picker: routing.Rendezvous` with `HotPicker: routing.UniformRandom`. Every
  other range uses `Picker`. `Route.LoadReplicated` says which applied. Where
  affinity (a KV cache) beats spreading, keep `Picker: routing.Rendezvous`
  and leave `HotPicker` nil (or set it to `routing.Rendezvous`), or keep
  `max_replicas` at 1.
- **Routing is advisory.** A stale route reaches a task that no longer owns the
  key; that task should bounce it (see the kvcache server's 421). To wait for a
  newer view, call `Router.WaitGeneration(ctx, route.Generation+1)`: it blocks
  without polling until the Router holds that generation (routing already
  reflects it on return), and fails with `ctx.Err()` or
  `rangerclient.ErrClosed`. For every change, use
  `Router.OnChange(func(old, new *keyspace.Assignment))`.
- **`ctx` passed to `Router.Start` must outlive the Router.** It is the lifetime of
  the background watch, not a timeout. If it is cancelled before `Close`,
  routing keeps working on the last assignment but never updates again, and a
  warning is logged once.
- **Fail static**: if Ranger is unreachable, routing continues from the last
  assignment for as long as the process lives.
- **Stalled streams are noticed.** The server sends a keepalive when a watch
  has been quiet for its keepalive interval; a Router (and a Rangelet) redial
  after three intervals of silence (45s before the first keepalive names one),
  and at once when a keepalive reports a newer generation than the one held.
- **A recreated job is adopted.** If the job is deleted and recreated under
  the same name (a new `job_id`, generations restarting at 1), the Router
  accepts the new assignment even though its generation is lower, and logs a
  warning. Anything derived from the old job (a rangelet's handles) stops
  being continuous.

## Rangelet: owning keys

```go
sl, err := rangelet.New(rangelet.Config{
	Config:   cfg,
	TaskID:   os.Getenv("POD_NAME"),       // stable across restarts of this task
	Address:  os.Getenv("POD_IP") + ":9000", // where routers send requests
	Capacity: 1,                           // relative to peers; 0 means 1
	// Zone, Labels optional
})
if err != nil { /* bad config */ }

sl.OnChange(func(acquired, released []keyspace.Range) { /* see below */ })

if err := sl.Start(ctx); err != nil { /* ... */ }
defer sl.Close(shutdownCtx)
```

`New` validates and does not touch the network. `Start` returns at once and registers and
heartbeats in the background; it does not require Ranger to be reachable.
**`Start`'s `ctx` must outlive the Rangelet**: it is the lifetime of the
background loops, not a timeout. Cancelling it stops them _without_
deregistering (Ranger drops the task after its TTL) and `Owns` freezes on the
last assignment; a warning is logged once when that happens. Shut down with
`Close`, not by cancelling `ctx`. `Ready(ctx)` waits for the first
assignment; `Registered(ctx)` waits for the first successful heartbeat.

Per request:

```go
if !sl.OwnsString(key) {
	// misrouted: bounce (421), forward, or serve anyway
}
sl.RecordLoadString(key, 1)
```

`Owns`, `Handle` and `RecordLoad` each come in three forms: `[]byte`, `String`
(no copy) and `Key` (for prehashed jobs). They are lock-free and do not
allocate, so they are fine on the hot path.

**Ignoring ownership is valid.** If you only want Ranger to improve cache hit
rate, serve whatever reaches you and never call `Owns`; heartbeats and load
reports are then all the Rangelet does.

### Being superseded

Two processes must not run under one `TaskID`. Each heartbeat carries the
Rangelet's creation time (`StartedAt`); Ranger keeps the **later** one and
answers the older with `superseded`. A superseded Rangelet:

- stops serving at once: `Owns`/`Handle` report false, `OnChange` reports every
  range released (once), `OwnedRanges` is empty;
- stops heartbeating and does **not** deregister on `Close` (that would remove
  the newer process);
- logs at Error, closes `Done()`, and returns `ErrSuperseded` from `Err()`
  (and from `Flush`).

Treat it as fatal: `select { case <-sl.Done(): if errors.Is(sl.Err(), rangelet.ErrSuperseded) { os.Exit(1) } }`.
`examples/kvcache/server` does exactly this. `Done()` also closes on `Close`,
where `Err()` stays nil.

### Heartbeat deadlines

Every heartbeat runs under a deadline of `min(interval, task_ttl/3)` (the
values Ranger announces; 5s before the first answer, never below 200ms), so a
call stuck on one replica is abandoned in time to retry before the task would
be evicted. `Flush` and `Drain` honour your context while waiting behind
another heartbeat and are bounded by the same per-call deadline; `Close` bounds
`Deregister` to 5s when your context has no deadline.

### OnChange: acquired and released ranges

`OnChange(fn)` is the equivalent of the Slicer paper's `onChangedSlices`. `fn`
gets the ranges this task
gained and lost, each sorted and non-overlapping. Calls are ordered, never
concurrent with each other, and run on their own goroutine, so a slow callback
never delays `Owns` or the assignment stream. If it falls behind, changes are
combined, and each call describes the net difference since the previous one.

- Register **before** `Start` to be certain of the initial call, which reports
  everything the task serves in the first assignment as `acquired` (even if
  that is nothing).
- A range lost and regained between two generations is reported as _released
  and acquired at once_, because its state may be stale. A cache should drop
  released keys; the kvcache server does.
- Release is the signal for handoff: flush, hand off or evict state for the
  `released` ranges.

### RecordLoad

`RecordLoad(key, cost)` adds `cost` to the range containing `key`; the Rangelet
sums per range and sends the totals with the next heartbeat. Use `1` per
request for request rate, or any unit you want balanced (bytes, CPU-seconds).
Non-positive, NaN and infinite costs are ignored. A key this task does not own
is _not_ counted as load, but in `Misrouted()`: a steady misroute rate after
assignments settle points at a routing problem. `Flush(ctx)` sends a heartbeat
now, for shutdown paths and tests. Load recorded by a goroutine that read the
assignment just before it was replaced is folded into the next two reports; a
recorder that is descheduled for longer than that loses its single observation.

### Guarding externalized results with handles

`Owns(key)` at the start and end of a request is not enough to prove nothing
happened in between: the key may have left this task and come back, with another
task writing its state meanwhile. Take a **handle** at the start and check it
before externalizing:

```go
h := sl.HandleString(key)          // at the start of the request
result := compute(key)             // read/modify per-key state
if !h.Continuous() {
	// ownership was interrupted: do not externalize (write to a database,
	// reply with the result as authoritative, publish an event)
	return errMovedAway
}
publish(key, result)
```

`Continuous` is true only if the task served the key when the handle was
taken and still holds it in the newest assignment _without a gap_ (see
[`Since`](concepts.md#since-and-continuity-handles)). The check is lock-free;
handles are small comparable values, safe to copy and to cache across requests,
for example in a session. The zero `Handle` is never continuous, and neither
is a handle taken under a previous incarnation of a job that was deleted and
recreated, nor any handle once the Rangelet is superseded.

Take the handle **before** reading the request body, and check `Continuous`
under the same lock your `OnChange` release callback takes. That makes "write
after the range was released" impossible; the kvcache server's `put` is the
pattern.

This gives "exactly-once-ish" externalization, not exactly-once. In the default
eventual mode, `Continuous` judges against the assignments _this task_ has
received, so it cannot rule out that another task also believes it owns the key
during a move. It rules out the stale-state hazard of your own task. A
[LEASED job](#leased-jobs) closes that window too, and adds a fencing token for
the one hazard a lease cannot. See
[consistency](concepts.md#consistency-mode).

### Lifecycle: Drain and Close

```go
// on SIGTERM:
sl.Drain(ctx)                   // tell Ranger to move our ranges; keep serving
sl.WaitReleased(waitCtx)        // blocks until we own no ranges, or waitCtx ends
sl.Close(ctx)                   // deregister, stop loops
```

Do not pass the context your SIGTERM cancels (`signal.NotifyContext`) to
`Start`: the signal would stop the heartbeats and the assignment watch before
the drain begins, `WaitReleased` would return `ErrClosed` at once, and the task
would quit without waiting for its ranges to move. Start with a context that
lives until `Close`, as `examples/kvcache/server` does.

`Drain` sends the DRAINING state at once and on every later heartbeat, so
Ranger reassigns this task's ranges elsewhere _while the task keeps serving_.
`WaitReleased(ctx)` blocks (no polling) until the newest assignment gives this
task no range at all; bound it with a deadline, since a Ranger outage means it
never returns on its own. Then stop serving and `Close`. `Close` deregisters this incarnation so its ranges are
reassigned without waiting out the task TTL, and releases resources;
`Owns` keeps answering from the last assignment afterward. Both are safe to
call more than once. If the process is killed without `Close`, Ranger drops the
task after `task_ttl`.

### Waiting for an assignment, and redirecting misrouted requests

`WaitGeneration(ctx, gen)` blocks until the Rangelet holds generation `gen` or
later; `Owns`, `Handle` and `RecordLoad` already reflect it on return. It is
mainly for tests and start-up gates.

`OwnerOf(key)` (with `OwnerOfString` and `OwnerOfKey`) returns the tasks
serving a key as `[]rangelet.Owner{TaskID, Address, Zone, Since}`, for a 421 or
redirect hint:

```go
if !sl.OwnsString(key) {
	for _, o := range sl.OwnerOfString(key) {
		w.Header().Set("X-Owner", o.Address)
		break
	}
	http.Error(w, "not the owner", http.StatusMisdirectedRequest)
	return
}
```

The hint is only as fresh as this task's own assignment. It allocates, so keep
it on the misrouted path, not the per-request one.

### Observing state

`Generation()`, `Assignment()`, `OwnedRanges()` (adjacent ranges merged),
`Misrouted()`, `Incarnation()` and `TaskID()` are for logs, metrics and health
endpoints.

## LEASED jobs

A job created with `CONSISTENCY_MODE_LEASED` guarantees that at most
`max_replicas` tasks serve a key at any instant ([concepts](concepts.md#consistency-mode)
has the model, the costs and `lease_duration`). The Rangelet API is the same;
what changes is what `Owns` and `Handle` mean and a few additions. No code is
needed to opt in: the Rangelet always sends `lease_aware`, and a LEASED job
refuses heartbeats without it. **LEASED jobs need v0.2 SDKs for Routers as well
as Rangelets:** a LEASED assignment encodes active replicas as
`REPLICA_STATE_LEASED_ACTIVE` and so contains only replica states a v0.1 reader
refuses. A v0.1 Rangelet can neither register nor decode a LEASED assignment
(it fails static on whatever it held before), and a v0.1 Router cannot route
the job at all.

**The application must check `Owns`.** The guarantee holds only for code that
asks the Rangelet before acting on a key (`Owns`, `Handle`, `WaitOwns`). There
is no LEASED mode for an app that does not link the SDK: `ranger sidecar`
refuses LEASED jobs ([Envoy](envoy.md#2-run-a-sidecar-beside-each-replica)),
and an Envoy-only deployment gets EVENTUAL affinity.

**`Owns` and `Handle` are true only while the task may actually serve.** In a
LEASED job that means all of: the replica is `ACTIVE` (not `PENDING` or
`REVOKING`); the assignment names _this process's own incarnation_ (a restarted
process does not inherit its predecessor's ranges; assignments carry a digest of
each incarnation, `keyspace.IncarnationDigest`, never the incarnation itself,
which only the task and admins know); and a lease covers the
assignment: same job id, assignment generation at least the lease's
`min_generation`, not expired. The lease is `t_send + valid_for × 0.99` on the
monotonic clock, where `t_send` is read immediately before the heartbeat was
sent, so a slow heartbeat never lengthens it. They stay lock-free and
allocation-free. `Rangelet.Leased()` reports whether the assignment held is a
LEASED job's.

**A task that cannot renew stops serving.** Unlike an eventual job, where
`Owns` freezes on the last assignment indefinitely, a LEASED Rangelet's `Owns`
turns false when its lease runs out, whatever the cause: control plane down,
partition, heartbeats failing. It starts serving again as soon as a heartbeat
succeeds (if the range is still its own). Plan the application's behavior for a
task that owns nothing, and export the two accessors that show it coming:

```go
// Prometheus/OpenTelemetry gauges, however your service exports metrics.
renewalFailures := func() float64 { return float64(sl.LeaseRenewalFailures()) } // heartbeats that failed while a lease was held
secondsLeft := func() float64 {
	exp := sl.LeaseExpiry() // zero time when no lease is held
	if exp.IsZero() {
		return 0
	}
	return time.Until(exp).Seconds()
}
```

`LeaseExpiry()` is the local-clock time the current lease ends (it carries a
monotonic reading); alert when it stays near now, or when
`LeaseRenewalFailures` rises. The SDK has no metrics dependency, so exporting
them is yours.

### Continuity across lease lapses

(One spurious `false` exists in both modes: when two adjacent ranges a task
holds are merged, the merged range carries the later of their `Since`
generations, so a handle taken on the older part reports non-continuous. It
is never wrongly `true`.)

`Handle.Continuous()` is additionally false if the lease **lapsed at any point
since the handle was taken**, even if it was renewed and the range never left:
the Rangelet counts lease epochs, and a handle remembers the one it was taken
in. During a lapse another task may have been granted the range and written to
it, so a handle that spans one must not externalize.

### Fencing tokens

A lease cannot stop a process paused (a long GC, a frozen VM, a debugger)
between checking `Continuous()` and acting: it resumes after its lease ended and
another task has taken over. Applications whose side effects must be exclusive
pass a **fencing token** to the shared storage they write, and the storage
rejects a token lower than one it has already accepted for the key.
`Handle.Token()` returns `Token{JobID, Generation}`: the generation from which
this task has continuously held the range. Within one job a later holder always
has a larger `Generation` than every earlier holder had, so a stale holder's
write carries a lower token. With `max_replicas > 1` concurrent replicas may
share a token, and tokens compare only within one `JobID`. The zero `Token` is
returned for a handle that did not own its key.

```go
h, err := sl.WaitOwnsString(ctx, key)
if err != nil {
	return err
}
tok := h.Token()
value := compute(key)
if !h.Continuous() {
	return errMovedAway
}
// UPDATE kv SET value=$1, fence=$2 WHERE key=$3 AND fence <= $2
// (a stale holder's lower fence matches no row). Tokens compare only within
// one job id: keep tok.JobID beside the fence if a job can be recreated.
res, err := db.ExecContext(ctx,
	`UPDATE kv SET value = $1, fence = $2 WHERE key = $3 AND fence <= $2`,
	value, tok.Generation, key)
if err != nil {
	return err
}
if n, _ := res.RowsAffected(); n == 0 {
	return errFenced // a later owner has written; stop acting on this key
}
```

### WaitOwns: waiting out a handoff

A router sends requests for a range with no `ACTIVE` replica to its `PENDING`
one, because that task will own the key within one handoff. If the server then
calls `Owns`, it bounces a request it is about to be able to serve.
`WaitOwns(ctx, key)` (with `WaitOwnsString` and `WaitOwnsKey`) returns
`(Handle, error)` and instead waits, bounded by `ctx`, while the range is
`PENDING` for this task, its lease is being renewed, or no assignment has
arrived yet. It returns `ErrNotOwner` (with a non-owning handle) when the task
neither serves the key nor is about to, `ctx.Err()` when the context ends first,
and `rangerclient.ErrClosed` after `Close`. It wakes on ownership changes
instead of polling.

```go
// Router side: send to the route the Router chose (ACTIVE, else PENDING).
route, ok := router.RouteString(key)
if !ok { /* no assignment yet */ }
resp, err := call(route.Address, key)

// Server side: wait out a handoff instead of answering 421 at once.
func handler(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second) // a handoff is sub-second when healthy
	defer cancel()
	h, err := sl.WaitOwnsString(ctx, key(r))
	switch {
	case errors.Is(err, rangelet.ErrNotOwner):
		http.Error(w, "not the owner", http.StatusMisdirectedRequest) // route moved on: redirect via OwnerOfString
		return
	case err != nil: // deadline or shutdown
		http.Error(w, "range moving", http.StatusServiceUnavailable)
		return
	}
	serve(w, r, h)
}
```

Bound the wait: after an owner dies, a range can be unavailable for up to
`lease_duration + 500ms`, and a new job's ranges are `PENDING` for about one
lease (quarantine).

**Router in a LEASED job.** `Replica.State` carries the replica's state, and
`Route.Replicas` holds the range's `ACTIVE` replicas, or its `PENDING` ones when
none is `ACTIVE`; it never contains a `REVOKING` replica. The Picker chooses
among those. EVENTUAL routing is unchanged. Routers stay fail static: with
Ranger down they keep routing from the last assignment, and a request sent to a
task that has stopped serving is that task's to bounce or wait on.
`OwnerOf` returns the replica `State` in each `Owner`.

### OnChange, Close and OwnedRanges in LEASED jobs

`OnChange` reports a range **acquired** when it becomes `ACTIVE` under a
covering lease, **released** when it leaves `ACTIVE` or the lease lapses, and
acquired again when the lease is renewed (so a cache drops state at every
lapse, as it must: another task may have written the range meanwhile).
`OwnedRanges()` lists `ACTIVE`, covered ranges only.

After installing an assignment that changed its own replicas, the Rangelet
heartbeats at once: that acknowledgement is what lets the control plane finish a
handoff in about a round trip rather than a heartbeat interval.

`Close` drops the lease (`Owns` turns false) **before** it sends `Deregister`:
the deregistration says "this task has stopped serving", and ordering it after
the drop is what makes that true. The control plane deletes a deregistered
task's row only when no predecessor process could still hold a lease; otherwise
it keeps it `DRAINING` until the lease expires. For a planned exit, `Drain`,
`WaitReleased` and then `Close` still move the ranges with the usual
[drain](#lifecycle-drain-and-close) before the lease is dropped.

### Testing LEASED jobs with rangertest

`rangertest.New(t, rangertest.WithLeases(d))` makes the fake grant a lease valid
for `d` (measured from the heartbeat's send) with every heartbeat, and refuse
heartbeats that are not `lease_aware`. Publish assignments marked LEASED with
`rangertest.Leased(a, map[string]keyspace.ReplicaState{"b": keyspace.StatePending})`
(it sets the LEASED flag and the state of the named tasks' replicas) or build
replicas with `rangertest.RepState(id, since, state)`. `SetLeaseFence(minGen,
jobID)` sets the `min_generation` (and job id) of the leases granted from now
on, and `WithholdLeases(true)` makes heartbeats succeed without a lease, so a
held lease runs out on schedule while everything else works: the way to test
what your service does when it stops serving. `WithholdLeases(false)` resumes.

```go
fake := rangertest.New(t, rangertest.WithLeases(300*time.Millisecond))
fake.Publish(rangertest.Leased(rangertest.Even(1, 1, "a"), nil))
// ... start a Rangelet "a", wait for Owns to be true ...
fake.WithholdLeases(true)
// within ~300ms sl.OwnsString(key) turns false and OnChange reports the range released
```

`pkg/lease` is a public package of the pure rules (`Gap`, `Slack`, `Drift`,
`Quarantine`, `Grant`, `Serves` — the reference ownership rule the Rangelet
implements — and the reconcile `Plan`); import it to check your own reasoning
or build a simulation. The control plane's safety is tested by a deterministic
safety simulation in `internal/leasesim`, against real Postgres in
`internal/store`, and end to end in `e2e/jobs` (SIGKILL of an owner, SIGSTOP
past its lease, a rolling restart).

## Testing your app with rangertest

`rangertest.New(t)` starts an in-process fake Ranger that speaks the real wire
API over HTTP, so the code under test uses its production transport. You
publish assignments and observe what the SDK did:

```go
func TestHandler(t *testing.T) {
	fake := rangertest.New(t)                       // closed when t finishes
	fake.Publish(rangertest.Even(1, 1, "a", "b"))   // gen 1, split between tasks a and b

	sl, _ := rangelet.New(rangelet.Config{Config: fake.Config(), TaskID: "a", Address: "a:80"})
	_ = sl.Start(context.Background())              // not a ctx you cancel before the test ends
	t.Cleanup(func() { _ = sl.Close(context.Background()) })
	_ = sl.Ready(ctx)

	// ... drive your handler; then move the keys:
	fake.Publish(rangertest.Even(2, 2, "b"))        // gen 2: everything to b
	_ = sl.WaitGeneration(ctx, 2)                   // no polling; then assert on behaviour
}
```

Builders: `Even(gen, since, tasks...)` (equal ranges), `Assignment(gen, ranges...)`
with `RangeAssignment(start, Rep(task, since)...)`, and `Task(id)` (address `<id>:80`).
`fake.Config()` is a `rangerclient.Config` for job `test/job` with a short
backoff; adjust it, for example to set an address your servers listen on.
For fail-static tests: `Stop`/`Restart` (server down and up), `KillStreams`,
`FailHeartbeats`, `SetLatest` (a stalled stream), `MuteStreams` (a stream that
is open but dead), `WithKeepaliveInterval` (the real server's keepalives),
`SupersedeHeartbeats` (answer `superseded`), and `HangHeartbeats` /
`HangDeregistrations` / `ReleaseHangs` (a replica that accepts and stalls).
The fake follows the real server's `known_job_id` rule, and records
`started_at` on every heartbeat. To observe the SDK:
`Heartbeats`, `Deregistrations`, `WatchRequests`, and the `Wait*` helpers, which
wake on server events instead of sleeping. `rangertest.WithAPIKey` makes it
require an `X-API-Key`.

`examples/kvcache/server/kv_test.go` is a worked example: the happy path, the
421-with-owner-hint path, a released range dropping its keys, a write that
loses ownership mid-request, and exiting when superseded.

## Testing balancers in the simulator

`pkg/balancer/sim` drives any `balancer.Balancer` through many rounds against a
synthetic workload with tasks joining and leaving, exactly as the control plane
does, but with no database:

```go
b, _ := balancer.New("weighted-move", balancer.Params{"move_churn": 0.05})
tr, err := sim.Run(sim.Config{
	Balancer: b,
	Workload: sim.Zipf(10000, 1.1, 0.1, 1000),   // n keys, exponent, background share, total load
	Tasks:    tasks,
	Rounds:   20,
	Events:   map[int]sim.Event{10: {Leave: []keyspace.TaskID{"c"}}},
})
fmt.Println(tr.MeanImbalance(5, 20), tr.MaxChosenChurn())
```

`sim.Run` checks `balancer.CheckResult` every round. Workloads: `Uniform`,
`Zipf`, `HotKey`, `HotRange`, `ShiftingHotspot`, `Mix`; `Config.Noise` samples
measurements as request counts and `Config.WindowRounds` averages several
rounds of them. `tr.Equilibrium(sim.DefaultCriteria())` reports rounds to
equilibrium; `sim.RunScenario` adds the lower bound. The `ranger sim` command
and [`simulation.md`](simulation.md) cover the scenario catalog. Import `pkg/balancer/weightedmove` (blank) to
register the built-in. A custom balancer implements `balancer.Balancer` and
calls `balancer.Register` from `init`.
