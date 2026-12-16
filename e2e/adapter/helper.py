"""Client-side helper of the adapter e2e test (e2e/adapter/adapter_test.go).

    helper.py probe --router unix://SOCK --keys N     route + GET every key, print one JSON document
    helper.py load  --router unix://SOCK --duration S Zipf-skewed GETs until SIGTERM or the duration
    helper.py watch --adapter unix://SOCK             print each WatchOwnership change as a JSON line

Only the standard library and ranger_adapter are used. stdout carries JSON only
(logs go to stderr), so the Go test can parse it.
"""

from __future__ import annotations

import argparse
import http.client
import itertools
import json
import logging
import random
import signal
import sys
import threading
import time
from collections import Counter
from typing import Dict, List, Optional, Tuple

from ranger_adapter import AdapterError, LocalRouter, RangeletClient, RouterClient

KEYSPACE = 1 << 63


def key_name(prefix: str, i: int) -> str:
    return f"{prefix}{i}"


class Backends:
    """Keep-alive HTTP connections, one per backend address."""

    def __init__(self) -> None:
        self._conns: Dict[str, http.client.HTTPConnection] = {}

    def get(self, address: str, path: str) -> Tuple[int, Dict[str, str]]:
        for attempt in (0, 1):
            conn = self._conns.get(address)
            if conn is None:
                conn = self._conns[address] = http.client.HTTPConnection(address, timeout=10)
            try:
                conn.request("GET", path)
                resp = conn.getresponse()
                resp.read()
                return resp.status, {k.lower(): v for k, v in resp.getheaders()}
            except (OSError, http.client.HTTPException):
                conn.close()
                del self._conns[address]
                if attempt:
                    raise
        raise AssertionError("unreachable")

    def close(self) -> None:
        for c in self._conns.values():
            c.close()


def probe(args: argparse.Namespace) -> None:
    keys = [key_name(args.prefix, i) for i in range(args.keys)]
    local = LocalRouter(args.router)
    remote = RouterClient(args.router)
    try:
        local.wait_ready(args.ready_timeout)
        remote.wait_ready(args.ready_timeout)
        lroutes = local.route_batch(keys)
        rroutes = remote.route_batch(keys)
        backends = Backends()
        results = []
        for k, lr, rr in zip(keys, lroutes, rroutes):
            row = {
                "key": k,
                "local_task": lr.task_id, "local_addr": lr.address, "local_gen": lr.generation,
                "remote_task": rr.task_id, "remote_addr": rr.address, "remote_gen": rr.generation,
                "status": 0, "served_by": "", "owner_hint": "", "hit_on_repeat": None,
            }
            try:
                for rep in range(args.reps):
                    status, headers = backends.get(lr.address, f"/kv/{k}")
                    row["status"] = status
                    row["served_by"] = headers.get("x-served-by", "")
                    row["owner_hint"] = headers.get("x-ranger-owner", "")
                    if rep > 0:
                        row["hit_on_repeat"] = headers.get("x-cache") == "hit"
                    if status != 200:
                        break
            except (OSError, http.client.HTTPException) as err:
                row["error"] = str(err)
            results.append(row)
        backends.close()
        print(json.dumps({"local_generation": local.generation, "results": results}), flush=True)
    finally:
        local.close()
        remote.close()


def zipf_sampler(n: int, s: float, rng: random.Random):
    cum = list(itertools.accumulate(1.0 / (i ** s) for i in range(1, n + 1)))
    return lambda: rng.choices(range(n), cum_weights=cum)[0]


def load(args: argparse.Namespace) -> None:
    keys = [key_name(args.prefix, i) for i in range(args.keys)]
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    router = LocalRouter(args.router)
    router.wait_ready(args.ready_timeout)
    lock = threading.Lock()
    served: Counter = Counter()
    stats = Counter()

    def worker(seed: int) -> None:
        pick = zipf_sampler(len(keys), args.zipf, random.Random(seed))
        backends = Backends()
        while not stop.is_set():
            key = keys[pick()]
            for attempt in (0, 1):
                try:
                    r = router.route(key)
                    status, headers = backends.get(r.address, f"/kv/{key}")
                except (AdapterError, OSError, http.client.HTTPException):
                    with lock:
                        stats["errors"] += 1
                    stop.wait(0.1)
                    break
                if status == 200:
                    with lock:
                        served[headers.get("x-served-by", r.task_id)] += 1
                    break
                with lock:
                    stats["misrouted" if status == 421 else "errors"] += 1
                if status == 421 and attempt == 0:  # our table was stale: wait for the next one
                    g, waited = router.generation, time.monotonic()
                    while router.generation == g and time.monotonic() - waited < 2.0 and not stop.is_set():
                        time.sleep(0.02)
                    continue
                break
            stop.wait(args.pause)
        backends.close()

    threads = [threading.Thread(target=worker, args=(args.seed + i,), daemon=True) for i in range(args.threads)]
    for t in threads:
        t.start()
    deadline = time.monotonic() + args.duration
    while not stop.is_set() and time.monotonic() < deadline:
        stop.wait(args.report)
        with lock:
            print(json.dumps({"t": time.time(), "generation": router.generation,
                              "served": dict(served), **stats}), flush=True)
    stop.set()
    for t in threads:
        t.join(timeout=5)
    router.close()


def subtract(a: List[Tuple[int, int]], b: List[Tuple[int, int]]) -> List[Tuple[int, int]]:
    out = list(a)
    for bs, be in b:
        nxt = []
        for s, e in out:
            if be <= s or bs >= e:
                nxt.append((s, e))
                continue
            if s < bs:
                nxt.append((s, bs))
            if be < e:
                nxt.append((be, e))
        out = nxt
    return out


def width(ranges: List[Tuple[int, int]]) -> int:
    return sum(e - s for s, e in ranges)


def watch(args: argparse.Namespace) -> None:
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    rl = RangeletClient(args.adapter)
    lock = threading.Lock()
    owned: List[Tuple[int, int]] = []

    def on_change(acquired, released, initial) -> None:  # noqa: ANN001
        nonlocal owned
        with lock:
            acq = [(int(r.start), int(r.end)) for r in acquired]
            rel = [(int(r.start), int(r.end)) for r in released]
            # A change may release and re-acquire overlapping ranges (a range
            # whose continuity restarted): apply releases, then acquisitions.
            kept = [] if initial else subtract(owned, rel)
            owned = kept + subtract(acq, kept)
            print(json.dumps({
                "t": time.time(), "initial": bool(initial),
                "acquired": [list(r) for r in acq], "released": [list(r) for r in rel],
                "owned_fraction": width(owned) / KEYSPACE,
            }), flush=True)

    rl.on_change(on_change)
    stop.wait()
    rl.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)

    def keys_args(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--router", required=True, help="router-mode adapter target, unix:///path")
        sp.add_argument("--keys", type=int, default=300)
        sp.add_argument("--prefix", default="user-")
        sp.add_argument("--ready-timeout", type=float, default=60)

    sp = sub.add_parser("probe")
    keys_args(sp)
    sp.add_argument("--reps", type=int, default=2, help="GETs per key; later ones should hit the owner's cache")
    sp.set_defaults(fn=probe)

    sp = sub.add_parser("load")
    keys_args(sp)
    sp.add_argument("--duration", type=float, default=120)
    sp.add_argument("--report", type=float, default=4)
    sp.add_argument("--threads", type=int, default=6)
    sp.add_argument("--pause", type=float, default=0.01, help="seconds each thread sleeps between requests")
    sp.add_argument("--zipf", type=float, default=1.1)
    sp.add_argument("--seed", type=int, default=1)
    sp.set_defaults(fn=load)

    sp = sub.add_parser("watch")
    sp.add_argument("--adapter", required=True, help="rangelet-mode adapter target, unix:///path")
    sp.set_defaults(fn=watch)

    args = p.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()
