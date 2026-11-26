# Upgrading a pre-release Ranger build

Ranger now calls its assigned key intervals **ranges**. Rebuild Go callers,
update JSON scripts and job manifests, and update metrics queries when upgrading.
The Connect/gRPC service and procedure paths and all protobuf field numbers are
unchanged. Ranger can still read binary assignments and load reports stored by
the earlier build; no payload backfill is needed.

## Go

- Import `pkg/rangelet` instead of `pkg/slicelet` and use `rangelet.Rangelet`.
- Import `pkg/routing` instead of `pkg/clerk` and use `routing.Router`.
- `keyspace.Range` still holds bounds. A `keyspace.RangeAssignment` records the
  start and replicas of one assigned interval. Use `Assignment.Ranges`,
  `Assignment.Range(i)`, and `Assignment.TaskRanges(id)`.
- In generated protobuf APIs, `RangeTable` is the packed assignment table and
  `Range` is an entry in a load report.

## Connect JSON and end-to-end scripts

| Procedure                                             | Path in the payload   | Old key      | New key      |
| ----------------------------------------------------- | --------------------- | ------------ | ------------ |
| `AssignmentsService/GetAssignment`, `WatchAssignment` | `assignment`          | `slices`     | `ranges`     |
| Same                                                  | `assignment.stats`    | `sliceCount` | `rangeCount` |
| `AssignmentsService/ListGenerations`                  | `generations[].stats` | `sliceCount` | `rangeCount` |
| `JobsService/GetJobStatus`                            | `stats` and `tasks[]` | `sliceCount` | `rangeCount` |
| `TasksService/Heartbeat`                              | `load`                | `slices`     | `ranges`     |

The packed `ranges` assignment table still uses `startDeltas`,
`replicaCounts`, `replicaTasks`, `replicaSince`, and `replicaStates`. Each
`load.ranges[]` entry still uses `start`, `end`, `load`, and `samples`.
The corresponding Protobuf field spelling is `range_count`.

## Configuration and telemetry

- `JobSpec.loadSource` (`load_source`) takes `rangelet`, not `slicelet`.
- In `balancerParams` (`balancer_params`), use `ranges_per_task` (uniform),
  `bootstrap_ranges_per_task`, `merge_ranges_per_task`, `split_ranges_per_task`
  (weighted-move), and `max_total_ranges` (both). These keys are exact strings.
- Schedule a maintenance window: **stop all old control-plane replicas before
  applying migrations**, then start the new replicas. Do not do a rolling
  upgrade across this rename: old replicas cannot interpret migrated job specs.
  The migration updates existing job specs in Postgres, not external manifests
  or scripts. If both spellings of a parameter are present, the new one wins.
- Use `ranger apikey create --role routing` for read-only routing clients.
  Existing read-only keys still work and are listed as `routing`.
- The gauge `ranger_assignment_slices` is now `ranger_assignment_ranges`.
  `ranger sim` round CSVs now use the column `ranges` instead of `slices`.

The repository's Buf `FILE` breaking check is expected to flag the approved
pre-release source and JSON renames against the old baseline. If that check is
required on the rename PR, approve a one-time override; keep the rule enabled so
subsequent comparisons use the new baseline after merge.
