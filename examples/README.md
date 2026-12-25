# Examples

Runnable examples of building on Ranger. The Go ones live in the main module,
so `go build ./...` and `task test` cover them and they cannot rot unnoticed;
the Python one is exercised by `clients/python`'s tests and `e2e/adapter`.

| Example                            | Shows                                                                                                                                                                                        |
| ---------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`kvcache`](kvcache)               | A sharded in-memory key-value cache: servers embed a Rangelet, a load generator routes with a Router.                                                                                        |
| [`envoy`](envoy)                   | The same idea with NO Ranger code in the app: Envoy + `ranger extproc` route, `ranger sidecar` registers. See its [README](envoy/README.md).                                                 |
| [`python-kvcache`](python-kvcache) | The kvcache idea in Python: servers own keys and clients route through `ranger adapter`, with a docker compose stack. See its [README](python-kvcache/README.md).                            |
| [`kubernetes`](kubernetes)         | A `RangerJob` (the operator creates the job and its API-key Secrets) and an Envoy + `ranger extproc` Deployment taking the minted key via `envFrom`. See its [README](kubernetes/README.md). |

## kvcache

```
examples/kvcache/
├── server/   one task: HTTP GET/PUT /kv/{key}, embeds pkg/rangelet
└── client/   load generator: routes with pkg/routing, uniform or Zipf keys
```

**Server** (`go run ./examples/kvcache/server`)

- `GET /kv/{key}` → `200` value, `404` miss. `PUT /kv/{key}` → `204`.
- If the task does not own the key (`Rangelet.OwnsString`), it answers
  **`421 Misdirected Request`**, with an `X-Ranger-Owner: host:port` header
  naming the owner when its assignment knows one. Otherwise it serves from an
  in-memory map and calls `RecordLoadString(key, 1)`.
- `OnChange` logs acquired ranges and **drops the keys of released ranges**, so
  a range that leaves and returns never serves stale values.
- On `SIGINT`/`SIGTERM`: `Drain`, wait up to `-drain-wait` for its ranges to
  move away while still serving, keep answering for `-linger` (so clients still
  on the old generation get a 421 naming the new owner, not a refused
  connection), stop the HTTP server, then `Close`. The Rangelet is started with
  a context that outlives the signal: cancelling `Start`'s context stops the
  heartbeats and the assignment watch a drain needs.
- Each request takes a `Handle` **before** reading its body and re-checks
  `Continuous()` under the same lock the release callback takes, so a write can
  never land after its range was released (421 instead).
- If Ranger reports that a newer process registered under the same task ID
  (the Rangelet is _superseded_), the server stops serving at once, does not
  deregister, and exits non-zero.
- `GET /stats` shows the task's generation, key count and owned share.

| Flag          | Env                | Default                   |
| ------------- | ------------------ | ------------------------- |
| `-ranger`     | `RANGER_URL`       | `http://localhost:8080`   |
| `-api-key`    | `RANGER_API_KEY`   | (none)                    |
| `-namespace`  | `RANGER_NAMESPACE` | `default`                 |
| `-job`        | `RANGER_JOB`       | `kvcache`                 |
| `-task-id`    | `TASK_ID`          | hostname                  |
| `-listen`     | `LISTEN_ADDR`      | `:9000`                   |
| `-advertise`  | `ADVERTISE_ADDR`   | `localhost:<listen port>` |
| `-capacity`   |                    | `1`                       |
| `-drain-wait` |                    | `5s`                      |
| `-linger`     |                    | `1s`                      |

`-advertise` is what clients dial, so on a real network set it to an address
they can reach.

**Client** (`go run ./examples/kvcache/client`)

Spawns `-concurrency` workers that send a mix of GETs and PUTs
(`-write-ratio`) for `-duration`. Each key is routed with
`Router.RouteString`. On a `421` it waits (up to `-retry-wait`) for the Router to
hold a newer assignment than the one it routed with, then retries. The new owner
can hear of the move after the client does and answer `421` too, so it keeps
retrying until that wait is over.
`-keys` sets the key population; `-zipf 1.2` skews it (exponent must be > 1).
It prints throughput every `-report` with that interval's requests per task and
the busiest task's share over the mean (`max/mean 1.70  kv-1 57% kv-2 24% kv-3
19%`), so a rebalance is visible as it happens, then a summary with misroutes
and the requests-per-task distribution. Same `-ranger`/`-api-key`/`-namespace`/`-job`
flags and env vars as the server.

### Run it end to end

The full walkthrough, from `reliant forge env up dev` through creating a job
and API keys to starting three servers and the client, is
**[docs/getting-started.md](../docs/getting-started.md)**. In short:

```bash
reliant forge env up dev --no-seed     # Postgres, migrations, ranger server; note the url= it prints
export RANGER_URL=http://localhost:8087
export ADMIN_KEY=$(reliant forge env exec dev -- go run ./cmd/ranger apikey create --name demo --role admin)
curl -sS -X POST "$RANGER_URL/services.jobs.v1.JobsService/CreateJob" \
  -H "Content-Type: application/json" -H "X-API-Key: $ADMIN_KEY" \
  -d '{"name": "kvcache", "spec": {"rebalance_interval": "10s"}}'
export RANGER_API_KEY=$(reliant forge env exec dev -- go run ./cmd/ranger apikey create \
  --name kvcache --role dataplane --job default/kvcache)
go run ./examples/kvcache/server -task-id kv-1 -listen :9001 &
go run ./examples/kvcache/server -task-id kv-2 -listen :9002 &
go run ./examples/kvcache/server -task-id kv-3 -listen :9003 &
go run ./examples/kvcache/client -zipf 1.2 -duration 60s
```

Or let `task demo` ([`scripts/demo.sh`](../scripts/demo.sh)) do all of it,
including a graceful server stop under load. The example binaries themselves
only need the control plane's URL and a key.

### Tests (no control plane needed)

```bash
task test:short -- ./examples/...
```

The server's handler tests run against `pkg/rangerclient/rangertest`, an
in-process fake Ranger: the happy path, the 421-with-owner-hint path, and
released ranges dropping their keys. The client's tests cover the Zipf picker and
the retry-after-421 behaviour. See
[docs/sdk-go.md](../docs/sdk-go.md#testing-your-app-with-rangertest) for how
to test your own service this way.

## Adding an example

Make it a package under `examples/<name>/` in the main module, keep it small,
and give it a test that runs against `rangertest`. If it grows past a couple
of files, it probably belongs under `cmd/` or `e2e/` instead.
