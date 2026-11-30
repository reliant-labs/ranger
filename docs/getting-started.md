# Getting started

This walks you from a clean checkout to a sharded key-value cache rebalancing
itself on your laptop: the Ranger control plane, three `kvcache` servers and a
load generator. It takes a few minutes once the toolchain is installed.

In a hurry? `task demo` (or `scripts/demo.sh`) runs every step below unattended
and prints what happens. The output quoted on this page is from real runs.

## Prerequisites

- Go (the version in `go.mod`)
- [`task`](https://taskfile.dev) and the Reliant Forge CLI (`reliant forge`),
  which this repository is built with (see [Built with Forge](../README.md#built-with-reliant-forge))
- `curl`, and optionally `jq` to read the JSON responses
- Docker is optional: without it the dev stack skips its observability
  containers (HyperDX, alerting). Postgres and the API run as host processes.

## 1. Start the control plane

```bash
reliant forge env up dev --no-seed
```

This runs the whole dev stack on your machine: a Postgres, the schema
migrations (the `migrate` job), and the Ranger API (`ranger server`, rebuilt
and restarted by air when its code changes). `--no-seed` matters: without it,
Forge's first-boot dev seeding fills the `jobs` and `assignments` tables with
placeholder rows, and the assigner then tries to lead twenty junk jobs and logs
an `assignment … is undecodable` error for each every few seconds. If you
already ran it without the flag, delete the seeded jobs (their assignments,
leases and tasks go with them):

```bash
reliant forge env exec dev -- sh -c 'psql "$DATABASE_URL" -c "DELETE FROM jobs"'
```

When it is up, env up prints a banner listing each service, and a last line
naming the API URL:

```
│  ● api                 http://localhost:8087  up
…
RESULT: ok env=dev url=http://localhost:8087 next: reliant forge obs endpoints dev
```

The port is picked on your machine (Forge steps to the next free port when the
preferred one is taken), so read it from the banner rather than assuming one,
and export it:

```bash
export RANGER_URL=http://localhost:8087          # the url= on env up's RESULT line
curl -s $RANGER_URL/healthz                      # ok
```

The schema is already applied: the `migrate` job ran before the API started
(the API can also do it at boot with `AUTO_MIGRATE=true`). Running the
migration by hand is the same code path and prints `no pending migrations`:

```bash
reliant forge env exec dev -- go run ./cmd/ranger db migrate up
```

`reliant forge env exec dev -- <command>` runs a command on your machine with
the dev env's configuration, `DATABASE_URL` included, so you never copy a
connection string around. (`reliant forge env config dev` prints it if you want
it anyway.)

## 2. Create an admin API key

Every RPC is authenticated. Ranger uses API keys sent in the `X-API-Key`
header, stored hashed in Postgres. `ranger apikey` talks to the database
directly, so you can mint the first key before any key exists. The key is
printed **once**, on stdout (the reminder to store it goes to stderr):

```bash
export ADMIN_KEY=$(reliant forge env exec dev -- go run ./cmd/ranger apikey create --name demo-admin --role admin)
```

An `admin` key administers jobs. A `dataplane` key is what servers (tasks)
use: it may heartbeat and deregister tasks, and read. A `routing` key is
read-only, for clients that only route: it may read and watch assignments. A
`proxy` key is a `routing` key that may also report the load a router sent
(for jobs on the `router` load source). Any of them may be scoped to one job with `--job`, e.g. `--job default/kvcache`,
and given a lifetime with `--expires 720h`. The job must exist before a scoped
key can be created, so make the job first; deleting the job later does not
revoke its keys (they authorize nothing until you `ranger apikey revoke`
them).

## 3. Create the job

A job is one sharded application. Create it with `JobsService.CreateJob`: a
plain Connect JSON call, so `curl` works. The request fields are flat
(`namespace`, `name`, `description`, `spec`), and every spec field is optional:

```bash
curl -sS -X POST "$RANGER_URL/services.jobs.v1.JobsService/CreateJob" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $ADMIN_KEY" \
  -d '{"name": "kvcache", "spec": {"balancer": "weighted-move", "rebalance_interval": "10s", "task_ttl": "15s"}}'
```

The namespace is empty, i.e. `default`, so the job is `default/kvcache`. The
`spec` can carry anything in `JobSpec`
([`proto/services/jobs/v1/jobs.proto`](../proto/services/jobs/v1/jobs.proto)).
Connect's JSON accepts the proto field names (`balancer_params`) as well as
lowerCamelCase (`balancerParams`). Durations are protobuf JSON durations:
**seconds with an `s` suffix**, so `"10s"`, `"90s"` or `"3600s"`; Go-style
`"1h"` or `"5m"` is rejected with `invalid google.protobuf.Duration value`.

Useful knobs for the demo: `rebalance_interval` (the server default is 60s;
10s makes the demo lively), `task_ttl` (how long a silent task keeps its
ranges), `"balancer_params": {"move_churn": 0.05}` (balancer parameter names
are snake_case; see [concepts](concepts.md#the-weighted-move-balancer)),
`"min_replicas"` and `"max_replicas"`.

Now a key for the servers and the client:

```bash
export RANGER_API_KEY=$(reliant forge env exec dev -- go run ./cmd/ranger apikey create \
  --name kvcache --role dataplane --job default/kvcache)
```

Look at the job:

```bash
curl -sS -X POST "$RANGER_URL/services.jobs.v1.JobsService/GetJobStatus" \
  -H "Content-Type: application/json" -H "X-API-Key: $ADMIN_KEY" \
  -d '{"job": {"name": "kvcache"}}'
```

It reports the replica leading the job, the current generation, its balance
stats and each task. With no tasks yet there is no generation and no task list,
only the job and its `leader`.

## 4. Start three kvcache servers

In three terminals (or background them). Each is one **task**; they differ only
in task ID and port. `RANGER_URL` and `RANGER_API_KEY` are read from the
environment:

```bash
go run ./examples/kvcache/server -task-id kv-1 -listen :9001
go run ./examples/kvcache/server -task-id kv-2 -listen :9002
go run ./examples/kvcache/server -task-id kv-3 -listen :9003
```

Each logs `acquired range ...` lines as Ranger assigns it ranges. A brand-new
job starts from an even split into ranges (50 per task by default), so each
server owns a third of the key space. Check any server's view:

```bash
curl -s localhost:9001/stats      # {"generation":1,"keys":0,"misrouted":0,"owned":0.333333333333333,"task":"kv-1"}
```

`GetJobStatus` now shows three live tasks with 50 ranges each and generation 1,
reason `bootstrap`.

## 5. Run the load generator

```bash
go run ./examples/kvcache/client -duration 60s -concurrency 32
```

It routes every key through a Router to the owning server. Every five seconds it
prints throughput, the generation it routes with, and how that interval's
requests split across the tasks, with the busiest task's share over the mean
(`max/mean`, 1.00 is perfectly even). At the end it prints a summary: total
requests, errors, misroutes (HTTP 421: the server no longer owned the key, so
the client waited for the newer generation and retried) and requests per task.
With uniform keys the three servers split the traffic evenly:

```
   5.0s      6004 req/s  generation 1    max/mean 1.02  kv-1 34% kv-2 33% kv-3 33%
```

Now make load uneven with `-zipf 1.2`: a few keys become very hot, and the task
that owns the hottest one is overloaded. At the next rebalance (every 10s with
the spec above) Ranger splits the hot ranges and moves some off the busiest
task, moving only a few percent of the key space:

```
go run ./examples/kvcache/client -duration 60s -concurrency 32 -zipf 1.2
   5.0s      6935 req/s  generation 2    max/mean 1.70  kv-1 57% kv-2 24% kv-3 19%
  10.0s      6994 req/s  generation 3    max/mean 1.11  kv-1 37% kv-2 32% kv-3 31%
  15.0s      7720 req/s  generation 3    max/mean 1.02  kv-1 33% kv-2 33% kv-3 34%
…
misroutes (421): 16, retried: 16
```

This is the point of load-aware sharding. A consistent hash ring would leave
the hot task hot. Misroutes stay at a handful per few hundred thousand requests,
all at generation changes.

You do not have to wait for the interval: `RequestRebalance` runs one now.

```bash
curl -sS -X POST "$RANGER_URL/services.assignments.v1.AssignmentsService/RequestRebalance" \
  -H "Content-Type: application/json" -H "X-API-Key: $ADMIN_KEY" \
  -d '{"job": {"name": "kvcache"}}'
```

Reading `GetJobStatus` under load: `stats.imbalance` is what the balancer
computed when it **published** the current generation, from the load it saw
then. A generation produced without any measured load (the bootstrap, or a
membership change before the first load report) reports 1 and a reason ending
in `[no load measured: …]`. Each task's `load` is its
rate over the load window (its reports in the last `rebalance_interval`). Compare the tasks' `load` values for the imbalance right
now. `ListGenerations` shows each generation's reason, imbalance and key churn.

## 6. Watch it adapt

With the client running, in another terminal:

- **Stop a server gracefully** (`Ctrl-C` or `kill -TERM` a `kv-2`). It drains
  first: it tells Ranger it is leaving, keeps serving while Ranger publishes a
  generation (reason `membership`) that moves its ranges to `kv-1` and `kv-3`,
  which takes well under a second, keeps answering for `-linger` (1s) so clients
  still on the old generation get a 421 naming the new owner, then deregisters
  and exits. It logs `all ranges moved away`.
- **Kill a server** (`kill -9`). Ranger notices once its heartbeat is older than
  the job's `task_ttl` (15s here; observed 12 to 15s after the kill). Until that
  generation arrives, clients get connection errors for the keys it owned, then
  recover.
- **Add a server** (`go run ./examples/kvcache/server -task-id kv-4 -listen :9004`).
  It gets ranges at once, but only a bounded range of the key space moves per
  balance, at most `move_churn` (9% by default), so it reaches its full share
  over a few rebalances.
- **Watch generations** advance in the client's progress lines and in
  `GetJobStatus` / `ListGenerations`.

Stop the control plane in the middle of a run if you like (`kill -TERM` the
`ranger server` process): servers and the client keep working on their last
assignment (fail static), logging that they are redialing. Bring it back with
`reliant forge env up dev --no-seed`. The servers' heartbeats reconnect within
seconds and the client's assignment stream within its redial backoff (at most
30s). The returning control plane gives every task a full `task_ttl` to check in
before treating it as gone, so an outage longer than `task_ttl` does not
reshuffle the job.

## Using Ranger in your own service

The kvcache example is about 150 lines per binary. The shape of any integration:

1. Create a job and a `dataplane` API key.
2. In your **server**, embed a [`rangelet`](sdk-go.md#rangelet-owning-keys):
   `rangelet.New`, `OnChange`, `Start` (with a context that lives until
   `Close`, not your shutdown signal: cancelling it stops the heartbeats a
   drain needs); check `Owns(key)` per request; `RecordLoad(key, cost)`;
   `Drain`, `WaitReleased`, then `Close` on shutdown.
3. In your **clients** (or a gateway), use a [`routing.Router`](sdk-go.md#router-routing-requests):
   `routing.New`, `Ready`, `Route(key)`.
4. Test with [`rangertest`](sdk-go.md#testing-your-app-with-rangertest), a fake
   control plane that needs no database.

Read [concepts](concepts.md) next for what the knobs mean.

## Tear down

Stop the servers and the client (`Ctrl-C`), then the stack:

```bash
reliant forge env down dev
```
