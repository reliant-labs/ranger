# Briefing for agents building Ranger

Read this first. It is the shared context for every implementation agent.

## What Ranger is

An open-source (Apache-2.0) reimplementation of Google's Slicer auto-sharder.
Design: `docs/design/architecture.md` (read it fully — it is the source of
truth). Paper digest with the algorithm and constants:
`docs/research/slicer-paper.md` (§5 weighted-move pseudocode, §9 decisions).

## Settled — do not re-derive or change without asking the orchestrator

- Go module `github.com/reliant-labs/ranger`; generated code lives in the
  nested module `github.com/reliant-labs/ranger/gen` (go.work joins them).
- Key space is 63-bit: keys in `[0, 2^63)`, `keyspace.Size = 1<<63` is the
  exclusive end. Default hash = low 63 bits of XXH64 seed 0.
- Assignment = sorted slice starts (first = 0), replicas per slice. Go model:
  `pkg/keyspace` (`Assignment`, `Slice`, `Replica{Task TaskID, Since}`,
  `Task`, `Range`, `RangeLoad`, `Find/Lookup/Validate/Clone/Overlay/KeyChurn/StampSince`,
  `ToProto/FromProto/LoadFromProto`). Use these; do not define parallel types.
- Balancer contract: `pkg/balancer/balancer.go` (`Input`, `Result`,
  `Balancer`, `Params`, `Register/New/Names`, `Default = "weighted-move"`).
- Wire API (already generated, in `gen/`):
  - `proto/shared/v1/types.proto` → `sharedv1` (JobRef, Assignment, Slice, SliceReplica, AssignedTask, AssignmentStats, LoadReport, SliceLoad, enums HashFunction/ConsistencyMode/ReplicaState)
  - `proto/services/jobs/v1/jobs.proto` → `jobsv1` (Job entity w/ JobSpec JSONB + generated CRUD; GetJobStatus)
  - `proto/services/assignments/v1/assignments.proto` → `assignmentsv1` (GetAssignment, WatchAssignment server-stream, ListGenerations, RequestRebalance)
  - `proto/services/tasks/v1/tasks.proto` → `tasksv1` (Heartbeat, Deregister)
  - Connect clients: `gen/services/<svc>/v1/<svc>v1connect` (connect-go **v2**: `connectrpc.com/connect/v2`).
- Schema: `db/migrations/*.up.sql` — jobs, tasks, task_load_reports,
  assignments, job_leases, api_keys. Read them; they are the truth.

## Forge rules (this is a Reliant Forge project)

- Never edit generated files: `gen/**`, `*_gen.go`. Edit inputs and run
  `reliant forge generate` (safe anytime; parallel runs queue on a lock — never delete `.forge/forge.lock`).
- Iterate with `task test:short -- ./pkg/<pkg>/...` (or `./internal/<pkg>/...`). Never add `-count=1`/`-race`, never set GOCACHE.
  A test slower than ~2s calls `testkit.Slow(t, "<why>")` first.
- Lint your slice: `reliant forge lint --scope <dir> --quiet` (verdict is the last line; never pipe through head).
- Look up forge library APIs with `reliant forge project libraries <pkg>`; skills with `reliant forge skill load <name>`.
- Long commands (> ~2 min): run in background + shell_wait.
- Other agents work in this checkout at the same time. Touch only the files you own. Do not run `git checkout/stash/reset`, do not commit.

## Forge friction log

The user owns Forge and wants every friction point. When forge surprises
you (wrong doc, confusing error, missing capability, codegen you had to
work around), append a factual bullet to
`/home/workspace/.reliant/scratch/45e030f7-8328-5b07-8f89-10a4370aa359/forge-friction.md`.

## Code style

Match the surrounding code: doc comments on exported identifiers, wrapped
errors with context, small files by concern, table-driven tests. Pure logic
gets exhaustive unit/property tests. No TODO stubs left behind — if
something is out of scope, say so in your final report.
