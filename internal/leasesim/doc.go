// Package leasesim is the deterministic safety simulation of Ranger's LEASED
// consistency mode (docs/design/leased-consistency.md, acceptance criterion 1).
//
// One goroutine, virtual time and a seeded PCG drive an in-memory control
// plane (a model of the task rows, the heartbeat / publish / deregister
// transactions of internal/store, the job lease epoch), N Rangelet models
// (monotonic clocks drifting within ρ), a leader that decides with the very
// same pure functions production uses (lease.Plan, hence keyspace.Reconcile),
// and several distributors with independent lag. A seeded fault schedule
// injects message delay, loss, duplication and reordering, partitions of each
// leg, pauses, crashes, same-TaskID restarts (a new incarnation, optionally
// while its predecessor lives on as a zombie), graceful closes, leader
// failover and pauses, lagging and stale distributors and slow database
// transactions. (A recreated job and a restored database are outside the
// simulation: the quarantine's answer to them is argued in the design.)
//
// After every event that can make a process start owning something, the
// invariant is checked with lease.Serves, the task-side ownership rule the
// Rangelet implements: no key is owned by more than max_replicas processes.
// After the faults stop, a liveness bound is checked: every key is owned by
// some live process again within LivenessBound.
//
// A run is a pure function of its Config (the seed picks the rest), so a
// failing seed reproduces exactly: Run it again with Config.Trace set to get
// the event trace. Knobs break one rule of the protocol each; the tests prove
// the harness has teeth by finding a violating seed for every knob.
package leasesim
