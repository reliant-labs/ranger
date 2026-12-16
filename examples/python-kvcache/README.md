# python-kvcache — a Python app on Ranger, through `ranger adapter`

The [kvcache](../kvcache) example, with the application written in Python and
**no Ranger code in Go**. Each Python process talks to a `ranger adapter`
beside it over a unix socket, using the thin [`ranger-adapter`](../../clients/python)
client.

```bash
docker compose -f examples/python-kvcache/docker-compose.yml up --build
```

| Service              | What it is                                                                                                |
| -------------------- | --------------------------------------------------------------------------------------------------------- |
| `postgres`, `ranger` | the control plane (`localhost:8080`)                                                                      |
| `bootstrap`          | one-shot: an admin key, the job `default/pykv`, a `dataplane` and a `routing` key, socket directories     |
| `backend-{a,b,c}`    | [`server.py`](server.py): an HTTP cache that owns a share of the key space                                |
| `adapter-{a,b,c}`    | `ranger adapter --mode rangelet`, in its backend's network namespace, sharing the socket through a volume |
| `adapter-client`     | `ranger adapter --mode router`                                                                            |
| `client`             | [`client.py`](client.py): routes keys with `LocalRouter` and sends each GET to the owner                  |

## What to look for

`docker compose -f examples/python-kvcache/docker-compose.yml logs -f client`
prints each backend's share of the requests and its cache hit rate every 5
seconds. As in the Envoy example, the shares converge on a third each as the
load the backends record (`record_load`) feeds Ranger's rebalances (every 15s
here) while the hit rates climb: a key keeps reaching the backend that cached it.

- **Move a backend:** `docker compose -f examples/python-kvcache/docker-compose.yml stop backend-b`.
  The server catches SIGTERM and calls `drain(wait=True)`: its ranges move
  to the other two while it keeps answering (`421` plus an `X-Ranger-Owner`
  hint for keys already gone), then it exits. Watch `logs backend-a` print
  `ownership changed: acquired N range(s)`, and the client's `misrouted` counter
  stay near zero. `start backend-b` brings it back.
- **Route by RPC instead of locally:** add `--via-adapter` to the client's
  `command` in the compose file. Same answers (the rule is specified and the
  adapter's default `rendezvous` picker matches the local router), one local
  RPC per key.
- **Poke the adapter by hand** (it also speaks JSON over the same socket):

  ```bash
  docker compose -f examples/python-kvcache/docker-compose.yml exec backend-a \
    curl --unix-socket /run/ranger/adapter.sock -H 'Content-Type: application/json' \
    -d '{"key":{"text":"user:42"}}' http://adapter/ranger.adapter.v1.RouterService/Route
  ```

  (`curl` is not in the slim Python image; use any container that has it, or
  `python -c` with `RouterClient`.)

## How the server uses the adapter

[`server.py`](server.py), per `GET /kv/<key>`:

1. `with rl.handle(key) as h:` takes a handle. `h.owned == False` means the key
   is not this task's: answer `421`, with `rl.router.route(key).address` as the
   `X-Ranger-Owner` hint (a rangelet-mode adapter also serves the router API).
   A route says where to send the key; whether that task may serve it is for
   that task's own `handle()` to decide.
2. Otherwise it reads or computes the value, then calls `h.continuous()`
   **before returning**: if the key's range moved away meanwhile, nothing is
   cached or returned, and the request is answered `421`.
3. `rl.record_load(key)` (buffered; the client sends batches).
4. If the adapter is unreachable every ownership call raises, and the server
   answers `503`: it never guesses that it owns a key.

`rl.on_change(...)` logs acquired/released ranges and **drops the cache entries
of released ranges**, so a range that leaves and comes back never serves a stale
value. `rl.start()` is called once the HTTP port is bound (so the adapter does
not register a task that cannot serve yet); on SIGTERM the server calls
`rl.drain(wait=True)` and exits after a short linger.

## Running without Docker

With a control plane and keys as in the [kvcache walkthrough](../README.md#run-it-end-to-end):

```bash
pip install 'clients/python[fast]'
RANGER_API_KEY=$DATAPLANE_KEY ranger adapter --mode rangelet --job kvcache --task-id kv-1 \
    --address localhost:9001 --socket /tmp/kv1.sock &
python examples/python-kvcache/server.py --adapter unix:///tmp/kv1.sock --listen :9001 --name kv-1 &
# ... kv-2, kv-3 the same, then a router-mode adapter and:
RANGER_API_KEY=$ROUTING_KEY ranger adapter --mode router --job kvcache --socket /tmp/client.sock &
python examples/python-kvcache/client.py --adapter unix:///tmp/client.sock --duration 60
```

## Tests

`clients/python/tests/test_example_kvcache.py` runs `server.py` and `client.py`
against the client suite's in-process fake adapter (no Docker, no control plane).
