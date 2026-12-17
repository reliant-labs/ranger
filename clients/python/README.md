# ranger-adapter

A thin Python client for [Ranger](../../README.md)'s language-neutral adapter,
`ranger adapter`: a process beside your application (a sidecar container or a
host daemon) that runs Ranger's Go Router and Rangelet for you and serves them
over a local gRPC socket. This package is the generated stubs plus a small,
readable wrapper; the design is in
[docs/design/adapter.md](../../docs/design/adapter.md).

- **`RouterClient`** — where does this key go? (one local RPC per call, or batched)
- **`LocalRouter`** — the same answer computed in-process from the streamed
  routing table: no RPC per key.
- **`RangeletClient`** — does this task own the key? Handles with fencing
  tokens, ownership-change callbacks, load reporting, graceful drain.

Dependencies: `grpcio>=1.60`, `protobuf>=4.25`. Optional `xxhash` makes local
hashing ~50x faster (a pure-Python XXH64 is the fallback; results are identical).

## Install

```bash
pip install 'ranger-adapter[fast]'           # [fast] adds the xxhash speed-up
```

Its version follows Ranger's release. To use an unreleased checkout instead:

```bash
pip install ./clients/python
pip install 'ranger-adapter[fast] @ git+https://github.com/reliant-labs/ranger#subdirectory=clients/python'
```

## Run the adapter

```bash
# A router: routes keys for a client application (routing or proxy key).
RANGER_API_KEY=... ranger adapter --mode router  --ranger http://ranger:8080 --job kvcache

# A rangelet: makes this application a task of the job (dataplane key).
RANGER_API_KEY=... ranger adapter --mode rangelet --ranger http://ranger:8080 --job kvcache \
    --task-id "$POD_NAME" --address "$POD_IP:8000"
```

Both serve `unix:///run/ranger/adapter.sock` by default (`--socket`); a unix
socket path must be shorter than 108 bytes. A rangelet-mode adapter also
serves the router API, so a server can find the owner of a key it does not own.

## Quick start: route keys

```python
from ranger_adapter import RouterClient

with RouterClient("unix:///run/ranger/adapter.sock") as router:
    router.wait_ready(timeout=30)                 # first assignment received
    route = router.route("user:42")               # str -> text, bytes -> raw
    print(route.task_id, route.address, route.generation)
    for r in router.route_batch(["a", "b", "c"]): # up to 10,000 keys per call
        ...
    router.record_load("user:42")                 # buffered; needs --report-load
```

Keys are `str` (hashed as UTF-8), `bytes`, or `SliceKey(n)` for a position you
computed yourself (required on a PREHASHED job; `n` must be below 2\*\*63 — it is
refused, never masked). `route.replicas` lists every routable replica of the
key's range, for failover.

### Route without an RPC per key

```python
from ranger_adapter import LocalRouter

router = LocalRouter("unix:///run/ranger/adapter.sock")   # picker="rendezvous", hot_picker="random" (defaults)
router.wait_ready(30)
backend = router.route("user:42").address
router.on_change = lambda generation: print("assignment changed", generation)
```

> **A route says where to _send_ a key, not what that replica may _serve_.**
> Only `owns()` / `handle()` on the receiving task say that: in a LEASED job a
> route can name a PENDING replica that does not own the key yet (it serves once
> the outgoing owner is released). The receiver must check ownership itself.

`LocalRouter` follows `WatchAssignment` in a daemon thread, redials with
jittered backoff, and **fails static**: if the stream drops it keeps routing
from the last table. Its `picker` must match the adapter's `--picker`; with
the default `rendezvous` it agrees with `RouterClient.route` for every key
(the rule is specified in the design doc, and a conformance test holds the
two to it). Use `picker="random"` for an adapter run with `--picker random`.

A range the balancer replicated because it was hot (the table's `min_replicas`
is positive and the range lists more replicas than that) is picked with
`hot_picker` instead, `"random"` by default so one hot key's requests spread
over all its replicas; `hot_picker` must match the adapter's `--hot-picker`
(use `"rendezvous"` where per-key affinity, e.g. a KV cache, beats spreading).
`min_replicas` 0 means unknown: no range is treated as hot. `router.status()`
reports the adapter's `hot_picker`.

## Quick start: own keys

```python
from ranger_adapter import RangeletClient

rl = RangeletClient("unix:///run/ranger/adapter.sock")
rl.on_change(lambda acquired, released, initial: drop_cache_for(released))
# ... bind your port, then:
rl.start()                      # register; heartbeats begin (or run the adapter with --auto-start)
rl.wait_ready(timeout=30)

def serve(key: str):
    if not rl.owns(key):                        # raises if the adapter is unreachable
        owner_hint = rl.router.route(key).address  # where to redirect; NOT proof the owner serves it
        return redirect(owner_hint)
    with rl.handle(key) as h:                   # released on exit
        value = compute(key)
        if not h.continuous():                  # ownership moved while we worked
            return retry()
        rl.record_load(key)
        return value

# on SIGTERM:
rl.drain(wait=True)             # ranges move away while you keep serving; True once none are left
```

- `owns_many(keys)` checks many keys in one call.
- `handle(key, wait=True, timeout=5)` waits out a LEASED handoff.
- `h.continuous(release=True)` checks and releases in one call.
- `h.token` is the key's fencing token `(job_id, generation)` in a LEASED job:
  send it with writes to shared storage and have the storage refuse a lower token.
- `on_change` callbacks run on one background thread, in order (a callback may
  call back into the client), the first with `initial=True`. They are for **cache
  upkeep** (dropping state of released ranges), **never for gating ownership**: gate
  each request with `owns()` / `handle()`. When the stream to the adapter drops
  (it died or restarted; a LEASED lease may have lapsed) everything owned is
  delivered as `released` at once, and after it reconnects the acquisitions arrive
  as an ordinary change (`initial=False`), so released ranges are never missed.
- After `start()`, a small keepalive thread (`keepalive_interval`, default 1 s)
  notices an adapter restart (a new process forgets `Start`) and sends it again.
  `drain()` is one-way: afterwards the client never registers the task again, and
  `start()` raises.
- `record_load` is buffered and sent in batches (every 50 ms or 512 samples).
  Load is advisory: a full buffer drops samples (`load_dropped`) and a batch the
  adapter cannot take is counted in `load_failed`; `flush()` sends now and raises.

### LEASED jobs, and failing safe

**Ownership calls raise when the adapter cannot be reached; they never default to
"owned".** In a LEASED job the adapter's lease _is_ your application's lease, so
an application that cannot reach its adapter owns nothing: let
`AdapterUnavailableError` propagate, or answer "not mine". A handle the adapter
no longer holds (released, expired, evicted, or taken before an adapter restart)
is never `continuous()`.

### Processes and forking

The clients start daemon threads (load flusher, watchers, keepalive), and threads
do not survive `fork()`. Create clients **after** forking: in a gunicorn
`post_fork` hook (or per worker when using `--preload`), never at import time in
the parent.

### Compression

The client's channels advertise identity encoding only: gzip over a local socket
costs CPU for nothing (a `Route` answer is ~100 bytes), and grpcio (seen with
1.86) occasionally hands a gzip-compressed message to the application
undecompressed (`INTERNAL: Exception deserializing response!`, about 1 call in
10^5) although the frame is correctly flagged. The adapter no longer compresses
responses either. Pass your own `channel=` to `RouterClient` / `RangeletClient`
to change it.

## Errors

All failures raise a subclass of `AdapterError` (the `grpc.RpcError` is chained):

| Exception                 | gRPC status           | Typical cause                                                        |
| ------------------------- | --------------------- | -------------------------------------------------------------------- |
| `AdapterUnavailableError` | `UNAVAILABLE`         | adapter not running / starting; no assignment yet                    |
| `InvalidArgumentError`    | `INVALID_ARGUMENT`    | slice key >= 2\*\*63; raw/text key on a PREHASHED job; batch too big |
| `FailedPreconditionError` | `FAILED_PRECONDITION` | router `record_load` without `--report-load`                         |
| `AdapterTimeoutError`     | `DEADLINE_EXCEEDED`   | call (or `wait_ready`, `drain`) deadline passed                      |
| `AdapterError`            | anything else         |                                                                      |

## Hashing helpers

```python
from ranger_adapter import slice_key, score, pick
slice_key("user:42")            # 0x5c1fea7da8d2d1c2: XXH64(utf-8, seed 0) & (2**63-1)
pick(slice_key("k"), ["a", "b"]) # rendezvous choice among replicas
```

`RANGER_ADAPTER_PURE_HASH=1` forces the pure-Python XXH64 even when `xxhash`
is installed (used by CI to test both paths).

## Development

```bash
pip install -e '.[fast]' pytest
python -m pytest tests            # ~6 s, no adapter or network needed (a fake adapter runs in-process)
RANGER_ADAPTER_PURE_HASH=1 python -m pytest tests
```

`tests/testdata/conformance.json`, when present, holds vectors generated from the
Go adapter (`{table, cases: [{text, slice_key, task_id}]}`);
`tests/test_conformance.py` asserts `LocalRouter` agrees with them.

### Latency

`python scripts/bench.py --adapter unix:///run/ranger/adapter.sock` measures
`RouterClient.route` (1 and 8 threads), `route_batch(100)` and `LocalRouter.route`
against a live adapter (run it in a container with the adapter's socket mounted,
for example the one from `examples/python-kvcache`). Set `RANGER_ADAPTER_PURE_HASH=1`
for the pure-Python hash. Typical numbers on a busy 48-CPU machine: an RPC `route`
is ~0.4 ms at p50, `LocalRouter.route` ~5-8 us.

### Regenerating the stubs

The stubs in `src/ranger_adapter/_gen/` are generated from
`proto/ranger/adapter/v1/*.proto` and committed. After a proto change:

```bash
pip install -r scripts/requirements-gen.txt   # an exact grpcio-tools, for reproducible output
scripts/generate.sh                           # rewrite the stubs
scripts/generate.sh --check                   # CI: regenerate to a temp dir and diff
```

The script rewrites protoc's absolute `ranger.adapter.v1` imports to
package-relative ones, so this package claims no top-level `ranger` module
(that name belongs to `ranger-fm` on PyPI).

### Publishing

The package is published to PyPI as `ranger-adapter` by
`.github/workflows/python-publish.yml`, with PyPI trusted publishing (no API
token). A release tag `vX.Y.Z` publishes version `X.Y.Z`: the workflow refuses a
tag whose version differs from `pyproject.toml` or `ranger_adapter.__version__`,
runs the tests, builds the sdist and wheel, checks the wheel installs, and
uploads. To publish an existing tag again (for example one cut before the
workflow existed), run the workflow by hand with that tag.

Bump `version` in `pyproject.toml` and `__version__` in
`src/ranger_adapter/__init__.py` together with each Ranger release.
