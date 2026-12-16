#!/usr/bin/env python3
"""Latency of the Python client against a REAL `ranger adapter`.

    python scripts/bench.py --adapter unix:///tmp/adapter.sock [--calls 20000] [--threads 8]

Measures, after a warmup: RouterClient.route single-threaded; the same from N
threads (aggregate throughput and per-call latency); route_batch of 100 keys
(per call); and LocalRouter.route, in-process (hash + bisect + rendezvous).
The adapter must already hold an assignment. Run with and without
RANGER_ADAPTER_PURE_HASH=1 to compare the two XXH64 implementations.
"""

from __future__ import annotations

import argparse
import os
import statistics
import sys
import threading
import time
from typing import Callable, List

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import grpc  # noqa: E402

from ranger_adapter import LocalRouter, RouterClient, SliceKey, _base, hashing  # noqa: E402


def pct(sorted_ns: List[int], p: float) -> float:
    return sorted_ns[min(len(sorted_ns) - 1, int(len(sorted_ns) * p))] / 1000.0  # microseconds


def timed(fn: Callable[[int], object], n: int, offset: int = 0) -> List[int]:
    out = []
    clock = time.perf_counter_ns
    for i in range(offset, offset + n):
        t = clock()
        fn(i)
        out.append(clock() - t)
    out.sort()
    return out


def row(name: str, ns: List[int], extra: str = "") -> None:
    print(f"| {name:<44} | {pct(ns, .5):>9.1f} | {pct(ns, .99):>9.1f} | {pct(ns, .999):>9.1f} | {extra} |")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--adapter", default=os.environ.get("ADAPTER_TARGET", "unix:///run/ranger/adapter.sock"))
    p.add_argument("--calls", type=int, default=20000, help="measured calls per scenario")
    p.add_argument("--warmup", type=int, default=2000)
    p.add_argument("--threads", type=int, default=8)
    p.add_argument("--batch", type=int, default=100)
    p.add_argument("--batches", type=int, default=2000, help="measured route_batch calls")
    p.add_argument("--gzip", action="store_true", help="advertise gzip like a default grpc channel (the client's default is identity only)")
    args = p.parse_args()
    if args.gzip:
        _base.open_channel = lambda target: grpc.insecure_channel(target, options=[("grpc.enable_http_proxy", 0)])

    keys = [f"user:{i}" for i in range(args.calls + args.warmup)]
    print(f"hash backend: {hashing.BACKEND}; python {sys.version.split()[0]}; load average: {os.getloadavg()[0]:.1f} / {os.cpu_count()} cpus")
    print(f"| {'scenario':<44} | {'p50 us':>9} | {'p99 us':>9} | {'p99.9 us':>9} | notes |")
    print(f"|{'-' * 46}|{'-' * 11}|{'-' * 11}|{'-' * 11}|-------|")

    with RouterClient(args.adapter) as rc:
        st = rc.wait_ready(30)
        print(f"<!-- job {st.job} generation {st.generation} picker {st.picker} -->")
        timed(lambda i: rc.route(keys[i]), args.warmup)
        ns = timed(lambda i: rc.route(keys[i]), args.calls, args.warmup)
        row("RouterClient.route, 1 thread", ns, f"{args.calls / (sum(ns) / 1e9):,.0f} calls/s")

        results: List[List[int]] = [[] for _ in range(args.threads)]
        per = args.calls // args.threads * 2

        def work(t: int) -> None:
            timed(lambda i: rc.route(keys[i % len(keys)]), 200, t)  # warm this thread's call path
            barrier.wait()
            results[t] = timed(lambda i: rc.route(keys[i % len(keys)]), per, t * per)

        barrier = threading.Barrier(args.threads + 1)
        threads = [threading.Thread(target=work, args=(t,)) for t in range(args.threads)]
        for th in threads:
            th.start()
        barrier.wait()
        t0 = time.perf_counter()
        for th in threads:
            th.join()
        wall = time.perf_counter() - t0
        allns = sorted(x for r in results for x in r)
        row(f"RouterClient.route, {args.threads} threads", allns, f"{len(allns) / wall:,.0f} calls/s aggregate")

        batch = [[keys[(b * args.batch + j) % len(keys)] for j in range(args.batch)] for b in range(64)]
        timed(lambda i: rc.route_batch(batch[i % len(batch)]), 200)
        ns = timed(lambda i: rc.route_batch(batch[i % len(batch)]), args.batches)
        row(f"RouterClient.route_batch({args.batch}), per call", ns, f"{pct(ns, .5) / args.batch:.2f} us/key at p50")

    with LocalRouter(args.adapter) as lr:
        lr.wait_ready(30)
        route = lr.route
        timed(lambda i: route(keys[i % len(keys)]), args.warmup)
        ns = timed(lambda i: route(keys[i % len(keys)]), args.calls * 5)
        t = lr.table
        row(f"LocalRouter.route ({hashing.BACKEND} hash)", ns,
            f"{len(t)} ranges, {len(t.tasks)} tasks, {statistics.mean(ns) / 1000:.1f} us mean")
        sk = [SliceKey(hashing.slice_key(k)) for k in keys]
        ns = timed(lambda i: route(sk[i % len(sk)]), args.calls)
        row("LocalRouter.route (SliceKey, no hashing)", ns)


if __name__ == "__main__":
    main()
