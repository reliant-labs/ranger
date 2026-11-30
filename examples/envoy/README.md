# Ranger behind Envoy — no code in the application

Three replicas of an in-memory cache ([`backend/`](backend/main.go)) that
know nothing about Ranger sit behind Envoy. `ranger extproc` tells Envoy which
replica owns each request's key; a `ranger sidecar` beside each replica keeps
it registered with Ranger and drains it on shutdown; the job balances on the
load `ranger extproc` measures (`load_source: router`).

```bash
docker compose -f examples/envoy/docker-compose.yml up --build
```

| Service              | What it is                                                                       |
| -------------------- | -------------------------------------------------------------------------------- |
| `postgres`, `ranger` | the control plane (`localhost:8080`)                                             |
| `bootstrap`          | one-shot: admin key, the job `default/kvcache`, a dataplane and a proxy key      |
| `extproc`            | `ranger extproc` with [`routes.yaml`](routes.yaml)                               |
| `envoy`              | Envoy v1.40.2 with [`envoy.yaml`](envoy.yaml) (`localhost:10000`, admin `:9901`) |
| `backend-{a,b,c}`    | the unmodified app                                                               |
| `sidecar-{a,b,c}`    | `ranger sidecar`, sharing its backend's network namespace                        |
| `loadgen`            | [`loadgen/`](loadgen/main.go): Zipf-skewed GETs through Envoy, 400/s             |

## What to look for

`docker compose -f examples/envoy/docker-compose.yml logs -f loadgen` prints
each backend's share of the requests and its cache hit rate every 5 seconds.
A run on our machine:

```
20:30:42  1991 requests |  backend-a 62.2% (hit 78%)  backend-b  6.9% (hit 67%)  backend-c 30.9% (hit 60%)
20:30:47  1997 requests |  backend-a 62.5% (hit 88%)  backend-b  7.2% (hit 81%)  backend-c 30.3% (hit 75%)
20:30:52  1998 requests |  backend-a 45.6% (hit 85%)  backend-b 20.3% (hit 91%)  backend-c 34.1% (hit 76%)
20:30:57  1998 requests |  backend-a 33.9% (hit 83%)  backend-b 30.2% (hit 94%)  backend-c 35.9% (hit 82%)
...
20:31:52  1991 requests |  backend-a 33.4% (hit 90%)  backend-b 31.9% (hit 97%)  backend-c 34.7% (hit 88%)
```

- **Shares converge.** The first task to register got most of the key space;
  once ranger extproc's load reports arrive, Ranger's rebalances (every 15s
  here) split the hot ranges and the shares settle near a third each, with
  the keys still Zipf-skewed.
- **Hit rates climb.** Each key keeps reaching the replica that cached it, so
  a miss happens once per key per replica move, not once per replica. (Round
  robin over three replicas would cap the steady-state hit rate of a key at
  the fraction of its requests that land on a replica that saw it before.)

Try it by hand:

```bash
curl -i localhost:10000/kv/hello      # X-Served-By: backend-?, X-Cache: miss
curl -i localhost:10000/kv/hello      # same backend, X-Cache: hit
curl -s -X POST localhost:8080/services.jobs.v1.JobsService/GetJobStatus \
  -H 'Content-Type: application/json' -H "X-API-Key: $ADMIN_KEY" -d '{"job":{"name":"kvcache"}}'
```

(No admin key is printed; mint one with
`export ADMIN_KEY=$(docker compose -f examples/envoy/docker-compose.yml exec ranger /app/ranger apikey create --name me --role admin)`.)

Drain a replica and watch its keys move without errors:

```bash
docker compose -f examples/envoy/docker-compose.yml stop sidecar-b
```

Stop `ranger extproc` and requests keep flowing (Envoy fails open to round
robin, and the hit rate drops); start it again and affinity returns:

```bash
docker compose -f examples/envoy/docker-compose.yml stop extproc
docker compose -f examples/envoy/docker-compose.yml start extproc
```

The same scenario runs as an automated test against a real Envoy container:
[`e2e/envoy`](../../e2e/envoy/envoy_test.go) (`task test:e2e -- ./e2e/envoy/...`).
The user guide is [docs/envoy.md](../../docs/envoy.md).
