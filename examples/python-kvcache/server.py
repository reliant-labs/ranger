"""One backend of the python-kvcache example: a tiny HTTP cache that owns a
share of the key space through the Ranger adapter beside it.

    GET /kv/<key>   200 value (X-Cache: hit|miss) | 421 not the owner (X-Ranger-Owner: host:port)
    GET /stats      JSON: name, generation, requests, hits, misses, keys, owned_fraction
    GET /healthz    ok

Only the standard library and ranger_adapter are used.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, List, Optional, Tuple
from urllib.parse import unquote

from ranger_adapter import AdapterError, KeyRange, RangeletClient, slice_key

log = logging.getLogger("kvcache")


class Cache:
    """Computed values by key, remembering each key's position so that the keys of a
    released range can be dropped (a range that leaves and returns must never serve a
    stale value)."""

    def __init__(self, miss_latency: float) -> None:
        self.miss_latency = miss_latency
        self._lock = threading.Lock()
        self._items: Dict[str, Tuple[int, str]] = {}
        self.requests = self.hits = self.misses = 0

    def get(self, key: str) -> Optional[str]:
        with self._lock:
            item = self._items.get(key)
            self.requests += 1
            if item is None:
                self.misses += 1
                return None
            self.hits += 1
            return item[1]

    def compute(self, key: str) -> str:
        time.sleep(self.miss_latency)  # stands in for an expensive computation
        return f"value-of-{key}"

    def put(self, key: str, value: str) -> None:
        with self._lock:
            self._items[key] = (slice_key(key), value)

    def drop(self, released: List[KeyRange]) -> int:
        with self._lock:
            doomed = [k for k, (sk, _) in self._items.items() if any(r.start <= sk < r.end for r in released)]
            for k in doomed:
                del self._items[k]
            return len(doomed)

    def __len__(self) -> int:
        with self._lock:
            return len(self._items)


def make_handler(name: str, rl: RangeletClient, cache: Cache) -> type:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        # Headers and body go out as two writes; without TCP_NODELAY, Nagle plus the
        # client's delayed ACK stalls every keep-alive response by ~40 ms.
        disable_nagle_algorithm = True

        def log_message(self, fmt: str, *args: object) -> None:  # quiet: one line per request is noise
            pass

        def _send(self, status: int, body: str, headers: Optional[Dict[str, str]] = None) -> None:
            data = body.encode()
            self.send_response(status)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("X-Served-By", name)
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/healthz":
                return self._send(200, "ok")
            if self.path == "/stats":
                return self._stats()
            if self.path.startswith("/kv/"):
                return self._kv(unquote(self.path[len("/kv/"):]))
            self._send(404, "not found")

        def _stats(self) -> None:
            try:
                st = rl.status()
                gen, frac = st.generation, st.owned_fraction
            except AdapterError:
                gen, frac = 0, 0.0
            body = json.dumps({
                "name": name, "generation": gen, "owned_fraction": frac, "keys": len(cache),
                "requests": cache.requests, "hits": cache.hits, "misses": cache.misses,
            })
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body.encode())

        def _misdirected(self, key: str) -> None:
            # A rangelet-mode adapter also serves the router API: ask it where the key lives.
            # This is a hint for the client to retry elsewhere, not proof that address owns it.
            owner = {}
            try:
                owner_hint = rl.router.route(key).address
                owner = {"X-Ranger-Owner": owner_hint}
            except AdapterError:
                pass
            self._send(421, "not the owner\n", owner)

        def _kv(self, key: str) -> None:
            try:
                # The handle is the proof of ownership; owned=False means the key is not ours.
                with rl.handle(key) as h:
                    if not h.owned:
                        return self._misdirected(key)
                    value = cache.get(key)
                    hit = value is not None
                    if value is None:
                        value = cache.compute(key)
                    # Ownership may have moved while we computed: never externalize (or cache)
                    # a value for a key that is no longer ours.
                    if not h.continuous():
                        return self._misdirected(key)
                    if not hit:
                        cache.put(key, value)
                    rl.record_load(key)
                    self._send(200, value + "\n", {"X-Cache": "hit" if hit else "miss"})
            except AdapterError as err:
                # Cannot reach the adapter: we do not know that we own the key, so we serve nothing.
                self._send(503, f"ownership unknown: {err}\n")

    return Handler


def serve(args: argparse.Namespace) -> None:
    rl = RangeletClient(args.adapter)
    cache = Cache(args.miss_latency)

    def on_change(acquired: List[KeyRange], released: List[KeyRange], initial: bool) -> None:
        dropped = cache.drop(released) if released else 0
        log.info(
            "ownership %s: acquired %d range(s), released %d range(s); dropped %d cached key(s)",
            "initial" if initial else "changed", len(acquired), len(released), dropped,
        )

    rl.on_change(on_change)

    host, _, port = args.listen.rpartition(":")
    httpd = ThreadingHTTPServer((host, int(port)), make_handler(args.name, rl, cache))
    httpd.daemon_threads = True
    threading.Thread(target=httpd.serve_forever, name="http", daemon=True).start()
    log.info("listening on %s as task %s", args.listen, args.name)

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    # Only now that we can serve do we ask the adapter to register the task.
    while not stop.is_set():
        try:
            rl.start()
            log.info("started; the adapter registers the task and follows its assignment")
            break
        except AdapterError as err:
            log.info("waiting for the adapter: %s", err)
            stop.wait(1)
    stop.wait()

    # Keep serving while the ranges move to other tasks; Drain(wait) returns once none are ours.
    log.info("SIGTERM: draining")
    try:
        released = rl.drain(wait=True, timeout=args.drain_timeout)
        log.info("drained (released=%s)", released)
    except AdapterError as err:
        log.warning("drain failed: %s", err)
    time.sleep(args.linger)  # answer 421 + owner hint to clients still on the old assignment
    httpd.shutdown()
    rl.close()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--adapter", default=os.environ.get("ADAPTER_TARGET", "unix:///run/ranger/adapter.sock"))
    p.add_argument("--listen", default=os.environ.get("LISTEN_ADDR", ":8000"))
    p.add_argument("--name", default=os.environ.get("TASK_ID") or os.uname().nodename)
    p.add_argument("--miss-latency", type=float, default=0.002, help="seconds a cache miss takes to compute")
    p.add_argument("--drain-timeout", type=float, default=30.0)
    p.add_argument("--linger", type=float, default=1.0)
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s", datefmt="%H:%M:%S")
    serve(args)


if __name__ == "__main__":
    main()
