# Leader visibility: why a job stops publishing

Status: implemented (v0.8.0). Issue #31.

## Problem

A job's leader publishes nothing when nothing needs to change. It also
publishes nothing when it cannot decide, and before this change those two
cases looked the same. During the review of hot-range replication (#30), a
LEASED job on a saturated machine froze at generation 30 (last reason
`handoff`) for 30 rounds. Its true imbalance was 1.42. Nothing showed why.
The hypothesis: the leader kept losing its 2s job lease, and each takeover
restarted the post-takeover quarantine, so no `PENDING` replica was ever
promoted. Whatever the cause, nothing showed it.

Every way the loop can stall leaves the job's last assignment in place,
which is fail static by design. Each one needs a signal:

- **Quarantine.** A LEASED leader trusts no lease fact for one lease after a
  takeover, after a history regression, after the start-over that follows a
  regression, and while a deleted job of the same name may still have leases
  out (the tombstone). While quarantined it promotes nothing and drops
  nothing.
- **Leadership churn.** A lost lease ends the runner. When the sweep takes
  the lease back, the new runner starts over: it reloads, gets a takeover
  grace and enters a new quarantine.
- **Steps that decide nothing.** A load source error, a balancer error, a
  membership source that cannot be read, a store error, a publish refused as
  stale or in conflict, or a step cut off by its lease deadline. The last is
  logged only when the step's context is still live, so before this change a
  starved leader's steps failed silently.

## Decision

One vocabulary, three outputs:

1. **Step outcome.** Every step ends with exactly one outcome:
   `published` or `unchanged` (a decision), or why it decided nothing. The
   closed set is in `internal/metrics/assigner.go`. `runStep` sets the
   outcome where it returns. `finishStep` overrides it with `fenced`, or with
   `lease_deadline` when the step's lease-bounded context expired while the
   loop's own context was live. A step that ran out of lease is reported as
   that, not as the store error it surfaced as.
2. **Quarantine transitions.** A LEASED step compares the runner's quarantine
   with what it last reported (`observeQuarantine`). Each entry or restart is
   logged at INFO and counted with its reason (`takeover`, `regression`,
   `start_over`, `tombstone`) and the lease epoch. The end is logged with its
   duration. The quarantine timer the runner already arms makes a step run at
   the end, so the exit is seen promptly.
3. **Lease losses.** Each way a runner loses its lease is counted with a
   closed reason: `renewal_timeout`, `taken`, `fenced` or `epoch_changed`
   (the lease came back after another replica led). The service keeps the
   last few losses per job. A second loss of any reason within
   `10 × lease_ttl` is logged as a WARN that leadership is flapping: when the
   job starts flapping, then at most once per window. The same count is a
   gauge (`ranger_assigner_recent_lease_losses`), so the alert and the log
   agree. A counter's `increase()` would miss each series' first loss.

These go to:

- **Metrics:**

  - `ranger_assigner_quarantine_entries{job,reason}`
  - `ranger_assigner_quarantined{job}` (0/1)
  - `ranger_assigner_quarantine_age{job}`: the unbroken time quarantined. It
    keeps growing across restarts, so a quarantine that never ends is
    visible.
  - `ranger_assigner_lease_losses{job,reason}`
  - `ranger_assigner_steps_skipped{job,reason}`
  - `ranger_assigner_progress_age{job}`: seconds since the last decision
  - `ranger_assigner_stalled{job}` (0/1): the leader's own stall verdict
    (below). Alerts read it instead of comparing `progress_age` with a fixed
    number, because the right threshold depends on the job (a LEASED job's
    lease can be up to an hour).
  - `ranger_assigner_recent_lease_losses{job}`: what the flapping
    warning counts. It outlives the runner, since flapping is about the job
    across its runners.
  - `ranger_assigner_lease_renewal_duration{outcome}`

  The ages are observable gauges computed at collection time. A loop stuck
  inside one step still shows a growing age, which a value the loop records
  itself could not do. The gauges disappear when the replica stops leading
  the job (`ForgetJob`), like the other per-job gauges, and nothing
  recorded after that recreates them.

- **Logs:** the transitions above (a resumed quarantine says `resumed`, one
  that lengthens an active quarantine says `extended`), a WARN at most once
  per `lease_ttl` while steps run out of lease (with how many did), plus a
  WARN once when a led job goes
  `stallAfter` without a decision (`max(1m, 3 × membership_poll, 3 × lease
gap)`), and an INFO when it decides again. The stall check runs on the
  lease goroutine, not the loop, so it also catches a step that never
  returns.
- **GetJobStatus:** a new `leader_status` message with `leading_since`,
  `epoch`, `reported_at`, `quarantined_until`, `quarantine_reason`,
  `last_step_outcome`, `last_step_at` and `last_progress_at`.

### How GetJobStatus learns it

GetJobStatus may be served by any replica, and the leader's state is in the
leader's memory. The leader writes it to its `job_leases` row with every
renewal (`store.RenewLease`), which happens every third of `lease_ttl`
anyway. This adds no extra write. The data is at most a third of a TTL old,
and `reported_at` says how old. The leader sends ages, and the row stores
`now() − age`, so every stored time is the database's clock. That is the
same rule the lease facts follow. `AcquireLease` (taking the lease) clears
the report, so a new leader never shows its predecessor's.

Rejected alternatives:

- **An RPC to the leader.** The control plane has no replica-to-replica
  transport. Adding one for a status read means service discovery,
  authentication between replicas and a failure mode of its own: the leader
  is unreachable exactly when it is starved.
- **A separate `job_leader_status` table, or a write per step.** Steps can
  run many times a second during a handoff. The renewal write already
  happens, is bounded and is fenced on the holder. A separate table would
  also need its own cleanup when the job is deleted. The lease row
  cascades.
- **Deriving "stalled" in GetJobStatus from the latest generation's age.** A
  settled job does not publish, and that is healthy. Only the leader knows
  whether it is deciding "unchanged" or failing to decide.

### Operator conditions

Not added. RangerJob status already shows `leader` and `generation`. A
`Stalled` condition would be recomputed on every resync from
`last_progress_at`, so its thresholds would live in two places, and a
condition that flips with load would write status and emit events on a busy
cluster. The metrics and GetJobStatus answer the question. Alerts belong
in Prometheus, where the threshold is the operator's to choose. This can be
revisited if users ask for `kubectl get` visibility.

## Cardinality

Every per-job series carries only `job` (bounded by the number of jobs, and
already used by the existing per-job gauges) and a closed `reason`.
`steps_skipped` has at most 15 reasons per job (every outcome but
`published` and `unchanged`), `lease_losses` 4 and
`quarantine_entries` 4. The renewal histogram has no job label.

## The frozen-generation case, reproduced

The LEASED hot-range integration test was run 120 times, under 11 kinds of
CPU contention. Contention on the test process alone (68 runs) never cost
the leader its lease. The freeze needs a **starved database**. It
reproduced once, with the test process and Postgres both throttled to a
fraction of a CPU. In that run the cool phase ran 30 rounds at imbalance
1.35 with the hot range stuck at two `PENDING` and two `REVOKING` replicas.
Three effects compound:

1. **Slow renewals cut steps short.** A step is bounded by
   `lastRenew + 0.9 × lease_ttl`, so a renewal that took most of its budget
   leaves little time for the step. Steps were cut off mid-publish, and
   nothing was logged, because a step logs errors only while its context is
   live. Now: the `lease_deadline` outcome, and a WARN with the budget the
   step had.
2. **Renewals failing for a whole TTL cost the lease.** The sweep took it
   back 0.1–0.6s later, under the same epoch: nobody else led.
3. **Every re-take restarted the quarantine.** One lease_duration (7.2s in
   the test) of no promotions. The leadership spans were 1.6–10s, so no
   handoff ever completed. **Fixed:** a re-take under the same epoch
   resumes the previous runner's quarantine clock (see
   leased-consistency.md, "Leader quarantine"). This is safe because the
   same epoch means no other replica led in between.

A second defect was found on the way: **one failed tombstone read
quarantined a runner for an hour**. The fail-safe value was
`lease.Gap(MaxTaskTTL)`, and a successful retry returning 0 never lowered
it, so that runner promoted nothing until it lost its lease. **Fixed:** the
runner stays quarantined only until a read succeeds, retrying every second.

Two older defects showed up in the new logs, and both are fixed:

- **A slow acquire overstated the first lease.** A runner counted its lease
  from when `AcquireLease` returned. The database counts it from some
  moment during the call. When an acquire takes a second, the runner's
  first step ran up to a second past the lease and was fenced. Its log
  said another replica led, though none did. The lease now counts from the
  start of the acquire, as renewals already did. The fenced log line now
  says the lease lapsed or moved on.
- **A lost commit acknowledgement looked like a history regression.** A
  publish that failed with its outcome unknown may have committed. Tasks
  applying the generation then reported one above what the leader held,
  which is how a restore looks. The result was a regression quarantine and
  a start-over publish. After any failed publish the leader now reloads the
  latest generation before deciding again. A start-over (the republish
  after a regression) whose outcome is unknown also restarts the
  quarantine at that reload, since it may have committed. The reload
  cannot tell that from the stored latest: a leader that took over
  meanwhile publishes above it, and the history is pruned. If the runner
  loses its lease first, the quarantine it hands on runs from when it
  stopped.

On the branch with these fixes, the #31 shape did not occur in 30 runs of
the two settings that produced it (the baseline had 1 in 21). After a
same-epoch re-take, the median time to the next handoff fell from about
15s to about 4–5s. What still fails under a starved database is the hot
phase: rebalance steps run out of lease and heartbeats fail
authentication. The `lease_deadline` skips show it.

Not changed: what happens when the database is starved enough that
renewals fail for a whole `lease_ttl`. Losing the lease is correct then: the
lease may have expired in the database. The remedy is CPU for the database
and the control plane, or a longer `ranger.lease_ttl`, which the new signals
point to.

Also seen under a starved database: API-key validation timing out is
answered `Unauthenticated` to heartbeats. Tasks are then dropped as dead
and rejoin, which adds handoffs. That is outside the assigner. It is
reported separately.

## What the signals say about the frozen-generation case

If the freeze was repeated lease loss, the signals show it this way:
`lease_losses{reason="renewal_timeout"}` rises, the flapping WARN appears,
`quarantine_entries{reason="takeover"}` rises with it, `quarantine_age`
stays above one lease, and `leader_status.last_step_outcome` is
`quarantined` or `lease_deadline`. If the freeze has another cause, the
step outcome names it. docs/runbook.md says what to do for each.
