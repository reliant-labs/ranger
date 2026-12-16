"""The python-kvcache client: routes keys through a router-mode adapter and sends each
GET to the backend that owns it, printing per-backend counts.

By default it routes in-process with LocalRouter (no RPC per key; the adapter only
distributes the routing table). --via-adapter asks the adapter to route every key.
"""

from __future__ import annotations

import argparse
import http.client
import itertools
import logging
import os
import random
import time
from collections import Counter
from typing import Dict, List, Optional, Tuple

from ranger_adapter import AdapterError, LocalRouter, RouterClient


class Backends:
    """Keep-alive HTTP connections, one per backend address."""

    def __init__(self) -> None:
        self._conns: Dict[str, http.client.HTTPConnection] = {}

    def get(self, address: str, path: str) -> Tuple[int, Dict[str, str], bytes]:
        for attempt in (0, 1):
            conn = self._conns.get(address)
            if conn is None:
                conn = self._conns[address] = http.client.HTTPConnection(address, timeout=5)
            try:
                conn.request("GET", path)
                resp = conn.getresponse()
                return resp.status, {k.lower(): v for k, v in resp.getheaders()}, resp.read()
            except (OSError, http.client.HTTPException):
                conn.close()
                del self._conns[address]
                if attempt:
                    raise
        raise AssertionError("unreachable")


def zipf_sampler(n: int, s: float, rng: random.Random):
    if s <= 0:
        return lambda: rng.randrange(n)
    cum = list(itertools.accumulate(1.0 / (i ** s) for i in range(1, n + 1)))
    return lambda: rng.choices(range(n), cum_weights=cum)[0]


def run(args: argparse.Namespace) -> None:
    log = logging.getLogger("client")
    local: Optional[LocalRouter] = None
    remote: Optional[RouterClient] = None
    if args.via_adapter:
        remote = RouterClient(args.adapter)
        remote.wait_ready(args.ready_timeout)
        route = remote.route
        generation = lambda: remote.status().generation  # noqa: E731
        log.info("routing through the adapter, one RPC per key")
    else:
        local = LocalRouter(args.adapter)
        local.wait_ready(args.ready_timeout)
        route = local.route
        generation = lambda: local.generation  # noqa: E731
        log.info("routing locally from the adapter's table (generation %d)", local.generation)

    rng = random.Random(args.seed)
    pick_key = zipf_sampler(args.keys, args.zipf, rng)
    backends = Backends()
    window: Counter = Counter()
    hits: Counter = Counter()
    total: Counter = Counter()
    misrouted = errors = sent = 0
    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    start = next_report = time.monotonic()
    next_report += args.report
    next_send = start

    def report(final: bool = False) -> None:
        n = sum(window.values())
        parts = []
        for name in sorted(total):
            share = 100.0 * window[name] / n if n else 0.0
            hit = 100.0 * hits[name] / total[name] if total[name] else 0.0
            parts.append(f"{name} {share:5.1f}% (hit {hit:3.0f}%)")
        print(f"{time.strftime('%H:%M:%S')}  {n:5d} requests | " + "  ".join(parts)
              + f" | gen {generation()} misrouted {misrouted} errors {errors}", flush=True)
        window.clear()

    deadline = start + args.duration if args.duration > 0 else float("inf")
    attempts = 0
    try:
        while time.monotonic() < deadline and not (args.count and attempts >= args.count):
            attempts += 1
            now = time.monotonic()
            if now < next_send:
                time.sleep(next_send - now)
            next_send += interval
            key = f"user:{pick_key()}"
            for attempt in (0, 1):  # a 421 means our table was stale: wait for the new one, retry once
                try:
                    r = route(key)
                    status, headers, _ = backends.get(r.address, f"/kv/{key}")
                except (AdapterError, OSError, http.client.HTTPException) as err:
                    errors += 1
                    log.debug("request failed: %s", err)
                    time.sleep(0.1)
                    break
                if status == 200:
                    name = headers.get("x-served-by", r.task_id)
                    window[name] += 1
                    total[name] += 1
                    hits[name] += headers.get("x-cache") == "hit"
                    sent += 1
                    break
                if status == 421:
                    misrouted += 1
                    if attempt == 0:
                        g = generation()
                        waited = time.monotonic()
                        while generation() == g and time.monotonic() - waited < args.retry_wait:
                            time.sleep(0.02)
                        continue
                errors += 1
                break
            if time.monotonic() >= next_report:
                report()
                next_report += args.report
    except KeyboardInterrupt:
        pass
    report(final=True)
    print(f"done: {sent} ok, {misrouted} misrouted, {errors} errors, per backend {dict(total)}", flush=True)
    if local:
        local.close()
    if remote:
        remote.close()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--adapter", default=os.environ.get("ADAPTER_TARGET", "unix:///run/ranger/adapter.sock"))
    p.add_argument("--via-adapter", action="store_true", help="route each key with an RPC to the adapter instead of locally")
    p.add_argument("--keys", type=int, default=5000, help="key population")
    p.add_argument("--zipf", type=float, default=1.1, help="Zipf exponent (0 = uniform)")
    p.add_argument("--rate", type=float, default=200, help="requests per second (0 = as fast as possible)")
    p.add_argument("--duration", type=float, default=0, help="seconds to run (0 = until interrupted)")
    p.add_argument("--count", type=int, default=0, help="stop after this many requests (0 = no limit)")
    p.add_argument("--report", type=float, default=5, help="seconds between reports")
    p.add_argument("--retry-wait", type=float, default=2.0, help="seconds to wait for a newer assignment after a 421")
    p.add_argument("--ready-timeout", type=float, default=120)
    p.add_argument("--seed", type=int, default=1)
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s", datefmt="%H:%M:%S")
    run(args)


if __name__ == "__main__":
    main()
