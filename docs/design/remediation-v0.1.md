# v0.1 remediation wave — shared briefing

Context: Ranger v0.1 is built and works end to end (see the README and
docs/getting-started.md). A code review found 1 critical, 4 high, 12 medium
and 13 low issues: **`docs/review/v0.1-review.md` — read it in full; finding
IDs (C1, H1…, M1…, Low n) below refer to it.** Rules for agents:
`docs/design/agent-briefing.md` (still applies).

## Wire and schema changes ALREADY MADE by the orchestrator (settled — implement against them, do not redesign)

Already regenerated into `gen/` (`reliant forge generate --keep-on-build-failure`).
`go build ./...` is currently RED until each agent finishes its changes; build
your own packages explicitly (`go build ./pkg/... ` etc.). If you must run
`reliant forge generate`, use `--keep-on-build-failure` until the tree is
green again (another agent's half-fixed package otherwise rolls it back).

1. **H1 — columnar assignment encoding.** `shared.v1.Assignment.ranges` is
   now a `RangeTable` (field 8; old field 6 reserved): `start_deltas`,
   `replica_counts`, `replica_tasks` (indexes into `tasks`),
   `replica_since` (AGE = generation − since), optional `replica_states`.
   Fields 9–10 reserved for deltas. `pkg/keyspace/proto.go` is already
   rewritten: `(*Assignment).ToProto() (*sharedv1.Assignment, error)` (now
   returns an error) and `FromProto` (validates lengths, duplicate/empty
   task ids, delta ranges, `MaxWireRanges`). `LoadFromProto` now drops ±Inf.
2. **H2 — generation identity.** `Assignment.generation` doc: strictly
   increasing, may skip ahead; a different `job_id` = a different job.
   `WatchAssignmentRequest.known_job_id` (3) added. Semantics: the server
   sends the current assignment if `known_job_id` is non-empty and differs
   from the job's id, OR its generation > `known_generation`. Clients accept
   an assignment whose job_id differs from the held one even with a lower
   generation (log Warn). Restore case: when an assigner takes leadership it
   publishes above `max(latest stored generation, max tasks.applied_generation)`
   — so `PublishAssignment` must accept any generation > latest (not only
   latest+1); the CAS on (job_id, generation) PK and the lease fence remain.
3. **M8 — watch keepalive.** `WatchAssignmentResponse` is now
   `oneof event { Assignment assignment = 1; Keepalive keepalive = 2; }`,
   `Keepalive{latest_generation, interval}`. Server sends a keepalive when
   nothing was sent for its keepalive interval (default 15s, configurable);
   clients redial after ~3× interval of silence (use the interval the
   server announced; before the first message, a client default of 45s).
4. **M1 — ordered incarnations.** `HeartbeatRequest.started_at` (11,
   Timestamp) and `HeartbeatResponse.superseded` (4, bool). Column
   `tasks.started_at TIMESTAMPTZ NULL`. A heartbeat whose incarnation differs
   from the stored one is applied only if its `started_at` is later than the
   stored `started_at` (NULL stored = oldest; missing started_at on the
   request = treat as now? NO: treat a request without started_at as older
   than any stored non-NULL started_at, so old SDKs can't flap new ones).
   Otherwise respond `superseded=true` and change nothing. SDK: send
   started_at (process/Rangelet creation time); on superseded, stop serving
   (Owns → false, OnChange releases everything), log Error, surface via an
   error from a `Superseded()`/`Err()` accessor and stop heartbeating.
5. **M11 — ListGenerations.** `page_token`/`next_page_token`; `GenerationSummary.created_at`
   (5, Timestamp), field 4 reserved. Token = opaque (e.g. base64 of the
   last generation returned).
6. **M2 — roles.** New migration `20261126001219_ranger_v01_hardening.up.sql`:
   database role `clerk` allowed (now exposed as `routing`; read-only: GetAssignment, WatchAssignment;
   GetJobStatus too but WITHOUT incarnations — also omit incarnation for
   `dataplane` callers, admins only see it); `dataplane` = tasks
   (Heartbeat/Deregister + reads). `api_keys.job_id` FK dropped (keys no
   longer cascade-revoked on job delete; a key scoped to a deleted job id
   simply authorizes nothing). `api_keys.last_used_at` added (update it at
   most once per minute per key, best-effort, never on the request's
   critical path failing the call). CLI `ranger apikey create --role` accepts
   `routing`.

## Ownership for this wave (disjoint — touch nothing else)

- **Agent A (core libs):** `pkg/keyspace/**`, `pkg/balancer/**`.
- **Agent B (SDK + example):** `pkg/rangerclient/**` (incl. rangertest), `pkg/routing/**`, `pkg/rangelet/**`, `examples/**`, `docs/sdk-go.md`.
- **Agent C (control plane):** `internal/**`, `cmd/**`, `proto/ranger/config/**`, `deploy/kcl/**`, new migrations if needed, `docs/getting-started.md`/`docs/concepts.md` only where control-plane behaviour changed.
- Orchestrator owns protos under `proto/shared` and `proto/services`, and this file. Need a wire change? Message the parent (spawn_send agent "parent") — don't edit.

Log forge friction (specific: command, exact output, expectation) to
`/home/workspace/.reliant/scratch/45e030f7-8328-5b07-8f89-10a4370aa359/forge-friction.md`.
