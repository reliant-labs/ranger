// Package leasesim is the deterministic safety simulation of Ranger's LEASED
// consistency mode (docs/design/leased-consistency.md, acceptance criterion 1).
//
// One goroutine, virtual time and a seeded PCG drive an in-memory control
// plane (a model of the task rows, the heartbeat / publish / deregister
// transactions of internal/store, job tombstones, the job lease's epoch), N
// Rangelet models (monotonic clocks drifting within ρ), a leader that decides
// with the very same pure functions production uses (lease.Plan, hence
// keyspace.Reconcile, plus keyspace.PinInFlight and lease.Flaps), and three
// distributors with independent lag. A run is a pure function of its Config
// (the seed picks the rest), so a failing seed reproduces exactly: run it
// again with Config.TraceLines set to get the trace.
//
// # Faults
//
// Message delay, loss, duplication and reordering, in storms and in steady
// state; per-leg partitions (request, response, watch) of one task; pauses;
// crashes; same-TaskID restarts (a new incarnation, including a replacement
// started while its predecessor lives on as a zombie); graceful closes;
// leader failover and leader pauses (a stale plan landing late); lagging,
// frozen and stale distributor replicas; slow database transactions (a
// transaction's now() precedes its row locks by up to 1.5s).
//
//   - recreate-job: the job is deleted and created again under the same name
//     with another lease_duration (shorter or longer) and task_ttl. The
//     deletion leaves a tombstone; the new leader stays quarantined until it
//     expires. Some tasks are cut off or frozen across the change, and
//     lagging distributors redeliver assignments of the deleted job after the
//     new one exists (Rangelets never re-adopt a job id they have left).
//   - restore: the database is restored to an earlier snapshot (rows,
//     assignment history), sometimes while the leader sits on a plan made
//     before it. The documented OPERATOR REQUIREMENT is modeled: the control
//     plane is unreachable until the last moment the pre-restore database
//     answered a heartbeat plus one lease gap. With it, safety must hold:
//     tasks holding a generation above the stored history, or an assignment
//     that is not the stored one at its generation (a publish_id check), get
//     no lease and drop theirs; a leader that sees the regression starts over
//     from nothing (lease.Plan with Regressed) and restarts its quarantine
//     when that publish commits.
//   - crashloop: a task restarts, same TaskID and a new incarnation each
//     time, more often than a lease gap, and keeps doing so PAST the heal. It
//     must be recognized as flapping, lose its ranges to stable tasks and not
//     block the liveness bound (the predecessor snapshot is per
//     serving-capable, "active", incarnation).
//
// # Invariant and liveness
//
// After every event that can make a process start owning something, the
// invariant is checked with lease.Serves, the task-side ownership rule the
// Rangelet implements: no key is owned by more than max_replicas processes.
// After the faults stop (the heal), every key of the latest assignment must
// be owned by some live process within LivenessBound(maxGap), and stay owned
// for a few seconds. A crash loop continues past the heal and is exempt only
// in that its own ranges may be owned by the stable tasks instead.
//
// # Assumptions
//
// The restore requirement also means no control-plane process keeps
// pre-restore assignments in memory: replicas are restarted or kept
// unreachable for the gap. The model is only partly harsher than that. A
// distributor replica that survived a restore may keep replaying a
// pre-restore assignment to its watchers until it next polls the database
// (it then drops an entry that is not the stored assignment at its
// generation), and lagging replicas replay older generations of any history
// and assignments of deleted jobs at any time. The held-assignment check (the
// heartbeat names the publish identity of the installed assignment; no lease
// unless it is the stored one at that generation, or the task holds nothing)
// keeps all of that safe. Liveness is what depends on the assumption: if a
// replica kept replaying a pre-restore assignment of the SAME generation
// number as a restored one forever (never polling the database), its watchers
// would hold an assignment that is not the stored one and get no lease for
// good (simulation seed 1021832 before the replica was made to poll). Pruned
// generations are not modeled: production treats a pruned generation like an
// unknown one (no lease), which can only cost liveness.
//
// # Switches
//
// Each Knobs field breaks one rule of the protocol (or, for LapseAtTxStart
// and NoHeldIdentity, restores a rule production had when the simulation
// found it broken). The tests prove the harness has teeth: every switch must
// be caught by some seed, as the kind of failure it should cause (a safety
// violation, or for PredecessorAlways a liveness failure). RestoreWithoutOutage
// is caught too, which shows the operator requirement is needed.
package leasesim
