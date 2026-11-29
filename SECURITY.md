# Security Policy

Thanks for taking the time to help keep ranger secure. This document
describes how to report vulnerabilities and what you can expect in
return.

## Supported versions

We patch security issues in the following releases:

| Version       | Supported          |
| ------------- | ------------------ |
| `main`        | :white_check_mark: |
| latest tagged | :white_check_mark: |
| older         | :x:                |

If you need a fix backported to an older release, include that in the
report and we'll discuss feasibility.

## Reporting a vulnerability

**Do not open a public GitHub issue for suspected vulnerabilities.**
Instead, email us privately:

- **Contact:** [security@reliantlabs.io](mailto:security@reliantlabs.io)

Please include:

1. A description of the issue and the affected component.
2. A minimal reproduction (command, proto, or request payload).
3. Your assessment of impact (confidentiality / integrity / availability).
4. Any mitigations or workarounds you've identified.

## What to expect

- **Acknowledgement** within 3 business days of the initial report.
- **Triage** (severity + affected versions) within 10 business days.
- **Fix or mitigation** within 90 days of acknowledgement, per the
  industry-standard coordinated-disclosure window. We may request a
  brief extension for complex issues; if so we'll communicate a new
  target date.
- **Public disclosure** after a fix ships, with credit to the reporter
  unless you ask to remain anonymous.

## Trust boundary

Every Ranger RPC requires a credential: an API key (`ranger apikey create`)
or an admin token. Keys are **bearer tokens**: anyone who holds one is that
key. **Serve Ranger over TLS** (terminate it at the server or a proxy you
trust) and keep keys out of logs, images and version control.

### Roles

| Role        | May call                                                                                                                                                     | Scope                           |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------- |
| `admin`     | everything: job CRUD (`CreateJob`, `UpdateJob`, `DeleteJob`, `GetJob`, `ListJobs`), `RequestRebalance`, and every call below, with task incarnations visible | every job                       |
| `dataplane` | `Heartbeat` and `Deregister` (act as a task of the job), plus the read calls below                                                                           | one job (`--job`), or every job |
| `routing`   | read-only: `GetAssignment`, `WatchAssignment`, `ListGenerations`, `GetJobStatus`                                                                             | one job (`--job`), or every job |

Give each process the least role it needs: a client that only routes keys
(a router) gets a `routing` key; a server process that joins a job gets a
`dataplane` key scoped to that job; `admin` keys belong to operators and
automation that manage jobs.

### What a key cannot protect against

- **A `dataplane` key may register, impersonate or evict any task of the jobs
  it is scoped to.** `Heartbeat` and `Deregister` identify a task by
  `(task_id, incarnation)` and nothing else, so a holder can heartbeat as
  another task (pointing clients at its own address), or deregister a task
  and have its ranges reassigned at once. Treat every process holding a
  job's `dataplane` key as trusted by every other task of that job. A
  `routing` key can do neither, and `GetJobStatus` hides task incarnations
  from everyone but admins, so a routing or data-plane key cannot learn the
  value `Deregister` needs. **Durable per-incarnation task credentials
  (a secret issued at registration and required on later calls) are
  deferred**; until then, scope data-plane keys to one job each and revoke
  one the moment its holder is suspect.
- **Ordering of incarnations uses the task's own clock.** A restarted task
  supersedes the previous incarnation of its `task_id` only if its
  `started_at` is later (or the old one has been silent for the job's
  `task_ttl`); a `started_at` more than five minutes ahead of the server is
  refused. A key holder can still claim any task id it likes.
- **A scoped key outlives its deleted job.** Deleting a job does not revoke
  the keys scoped to it. Such a key authorizes nothing (not even a recreated
  job of the same name, which has a new id) but stays valid until revoked:
  `ranger apikey list` shows it as `<job id> (deleted)`; revoke it with
  `ranger apikey revoke <prefix>`.
- **Each credential has a watch cap.** Concurrent `WatchAssignment` streams
  are limited per credential, per control-plane replica
  (`ranger.max_watches_per_principal`, default 4096), so one leaking key
  cannot exhaust the server's streams; a refused watch fails with
  `ResourceExhausted` and is counted in `ranger_watches_refused`.
- **The Prometheus load source only queries configured hosts.** A job's
  `load_source: prometheus` may name its own URL, but the host must be the
  server's `prometheus_url` host or one of `prometheus_allowed_hosts`;
  anything else is refused when the job is written. Admins choose load
  sources, so an admin key can still make the server issue queries to the
  allowed hosts.
- **Reports from tasks are validated, not trusted.** Load reports with
  non-finite or negative loads, empty windows or more ranges than the job
  has are refused at the RPC boundary; labels, zone, address and ids are
  length-limited.
- **Keys are looked up by prefix and compared by hash**; `apikey list`
  shows prefix, role, scope, expiry and last use (to within about a minute),
  never the secret. Set `--expires` on keys that do not need to live forever.

### LEASED consistency trust model

A job created with `CONSISTENCY_MODE_LEASED` promises that at most
`max_replicas` tasks serve a key at any instant
([design](docs/design/leased-consistency.md)). That promise holds only while
these hold, and several are about who may call what:

- **The database is the arbiter.** It must never lose a committed write.
  Restoring a LEASED job's database to an earlier point while its tasks run can
  void the guarantee (stored heartbeats then predate grants tasks still hold).
  Ranger detects the common case and waits out one lease, but cannot detect a
  restore whose snapshot postdates the job's last publish: stop the job's tasks,
  or wait `lease_duration`, first. Anyone who can write the database can grant
  ownership; protect it as you do the control plane.
- **Clock rates are bounded, offsets are not trusted.** Leases are measured on
  each task's monotonic clock and expiry on the database's clock; a task or
  database whose clock rate is off by more than 1% over a lease (or whose
  database clock jumps) breaks the argument. Task wall clocks are never used.
- **An `admin` key is powerful.** It sees task incarnations and so can call
  `Deregister` for a live task, which asserts "this task stopped serving" and
  lets its ranges move at once while the task may still be serving. Treat an
  admin key as you would the task's own credential, and keep admin keys out of
  anything that runs next to tasks.
- **A `dataplane` key can impersonate tasks of its job.** Beyond the existing
  `Heartbeat` impersonation above, a holder can heartbeat as another task and so
  obtain that task's leases, or deregister it, and thereby be granted ranges in
  its place. Exclusivity is only as strong as the set of processes holding the
  job's data-plane key; scope one key per job and treat every holder as trusted.
- **Exclusive side effects need fencing tokens.** A lease bounds when a task
  _believes_ it owns a key; it cannot stop a process paused (GC, VM freeze)
  between checking `Handle.Continuous()` and writing from acting after its lease
  ended. Pass `Handle.Token()` to the storage you write and have it reject lower
  tokens ([sdk-go](docs/sdk-go.md#fencing-tokens)). Without it the guarantee is
  about ownership as Ranger sees it, not about your external side effects.
- **A LEASED job fails closed.** If the control plane is unreachable its
  servers stop serving when their leases run out. That is availability traded
  for safety; a denial of service against the control plane (or an admin key
  that deletes the job) therefore also silences the job's servers.

## Scope

This policy applies to the code in this repository. Issues in
third-party dependencies should be reported upstream; we're happy to
coordinate if the patched version needs to propagate here.

## Non-security issues

For bug reports, feature requests, or general contribution questions,
see [CONTRIBUTING.md](CONTRIBUTING.md).
