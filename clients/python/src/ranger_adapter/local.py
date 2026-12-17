"""LocalRouter: route in-process from the adapter's routing table.

The adapter streams the job's routing table (``WatchAssignment``); this class
keeps the newest one and applies the routing rule of docs/design/adapter.md
itself: hash (XXH64_63), binary search over range starts, rendezvous over the
range's replicas. No RPC per key; the adapter only distributes the table.

A range is *load-replicated* when the table's ``min_replicas`` is positive and
the range lists more replicas than that: the extra replicas exist because the
range was hot. Those ranges are picked with ``hot_picker`` (random by default,
spreading even one hot key), every other range with ``picker``.

A route says where to SEND a key. It is not proof that the replica may SERVE it:
only ``RangeletClient.owns()`` / ``handle()`` on that task say so (in a LEASED job a
route can name a PENDING replica that does not own the key yet).
"""

from __future__ import annotations

import logging
import random
import threading
from bisect import bisect_right
from typing import Callable, List, Optional, Sequence, Tuple, Union

import grpc

from ._base import Backoff, DEFAULT_TARGET
from ._gen import router_pb2
from ._keys import KeyLike, SliceKey, resolve_slice_key
from .errors import (
    AdapterTimeoutError,
    AdapterUnavailableError,
    InvalidArgumentError,
)
from .hashing import KEYSPACE_END, mix64, xxh64
from .router import RouterClient
from .types import Replica, Route

log = logging.getLogger("ranger_adapter")


class RoutingTable:
    """An immutable, indexed copy of a ``RoutingTable`` message."""

    __slots__ = (
        "job_id", "generation", "leased", "starts", "offsets", "replica_tasks",
        "states", "tasks", "task_hashes", "since", "min_replicas",
    )

    def __init__(self, job_id: str, generation: int, leased: bool, msg: "router_pb2.RoutingTable"):
        starts = list(msg.starts)
        offsets = list(msg.replica_offsets)
        rtasks = list(msg.replica_tasks)
        states = list(msg.range_states)
        tasks = [(t.task_id, t.address, t.zone) for t in msg.tasks]
        since = list(msg.replica_since)
        if since and len(since) != len(rtasks):
            raise ValueError("routing table replica_since must parallel replica_tasks")
        if not starts or starts[0] != 0:
            raise ValueError("routing table must start at 0")
        if len(offsets) != len(starts) + 1 or len(states) != len(starts):
            raise ValueError("routing table columns have inconsistent lengths")
        if offsets[0] != 0 or offsets[-1] != len(rtasks):
            raise ValueError("routing table replica offsets do not cover replica_tasks")
        if any(b <= a for a, b in zip(starts, starts[1:])) or starts[-1] >= KEYSPACE_END:
            raise ValueError("routing table starts must strictly increase within the key space")
        if any(b <= a for a, b in zip(offsets, offsets[1:])):
            raise ValueError("every range of a routing table needs at least one replica")
        if rtasks and max(rtasks) >= len(tasks):
            raise ValueError("routing table replica index outside the task table")
        self.min_replicas = int(msg.min_replicas)
        self.job_id = job_id
        self.generation = generation
        self.leased = leased
        self.starts = starts
        self.offsets = offsets
        self.replica_tasks = rtasks
        self.states = states
        self.tasks = tasks
        self.since = since or [0] * len(rtasks)
        self.task_hashes = [xxh64(t[0].encode("utf-8")) for t in tasks]

    def __len__(self) -> int:
        return len(self.starts)

    def locate(self, slice_key: int) -> int:
        """Index of the range containing ``slice_key``."""
        return bisect_right(self.starts, slice_key) - 1

    def load_replicated(self, i: int) -> bool:
        """Whether range ``i`` lists more replicas than a known (positive) ``min_replicas``."""
        return self.min_replicas > 0 and self.offsets[i + 1] - self.offsets[i] > self.min_replicas

    def route(self, slice_key: int, picker: str = "rendezvous", hot_picker: str = "random") -> Route:
        """The route the adapter's ``Route`` would answer for ``slice_key`` (same replicas, state and since).

        ``picker`` chooses among an ordinary range's replicas, ``hot_picker``
        among a load-replicated range's (see :meth:`load_replicated`).

        The defaults (``"rendezvous"``, ``"random"``) are the adapter's own
        defaults. A caller routing for an adapter started with other pickers
        (``--picker``, ``--hot-picker``) must pass the same ones, or its routes
        will differ from the adapter's; :class:`LocalRouter` does, from its own
        ``picker`` and ``hot_picker`` arguments.
        """
        i = self.locate(slice_key)
        lo, hi = self.offsets[i], self.offsets[i + 1]
        pos = range(lo, hi)
        if self.load_replicated(i):
            picker = hot_picker
        if hi - lo == 1:
            chosen = lo
        elif picker == "random":
            chosen = random.choice(pos)
        else:
            chosen = lo
            best = mix64(self.task_hashes[self.replica_tasks[lo]] ^ slice_key)
            for j in range(lo + 1, hi):
                sc = mix64(self.task_hashes[self.replica_tasks[j]] ^ slice_key)
                if sc > best:
                    best, chosen = sc, j
        state = self.states[i]
        tasks = self.tasks
        replicas = tuple(
            Replica(tasks[self.replica_tasks[j]][0], tasks[self.replica_tasks[j]][1],
                    tasks[self.replica_tasks[j]][2], self.since[j], state)
            for j in pos
        )
        task_id, address, _ = tasks[self.replica_tasks[chosen]]
        return Route(slice_key, task_id, address, replicas, self.generation)


class LocalRouter:
    """Routes keys in-process from the adapter's streamed routing table.

    ``source`` is a :class:`RouterClient` (left open on :meth:`close`) or an
    adapter target (a channel the router owns). ``picker`` and ``hot_picker``
    must match the adapter's ``--picker`` and ``--hot-picker`` for ``route`` to
    agree with the adapter's own answers; with ``"random"`` any replica is
    chosen uniformly. ``hot_picker`` (default ``"random"``) applies to
    load-replicated ranges, the replicas Ranger added because a range was hot;
    use ``"rendezvous"`` where per-key affinity (a KV cache) beats spreading.

    The router fails static: when the stream drops it keeps routing from the
    last table and redials with jittered backoff. Before the first table,
    ``route`` raises :class:`~ranger_adapter.AdapterUnavailableError`.

    ``on_change(generation)`` runs on the watcher thread after each new table.

    A route says where to send a key, not what that replica may serve: only its
    ``owns()`` / ``handle()`` decide that (a LEASED route can name a PENDING replica
    that does not own the key yet). Create the router after ``fork()``: its watcher
    thread does not survive one.
    """

    def __init__(
        self,
        source: Union[RouterClient, str] = DEFAULT_TARGET,
        *,
        picker: str = "rendezvous",
        hot_picker: str = "random",
        on_change: Optional[Callable[[int], None]] = None,
        autostart: bool = True,
    ) -> None:
        if picker not in ("rendezvous", "random"):
            raise ValueError("picker must be 'rendezvous' or 'random'")
        if hot_picker not in ("rendezvous", "random"):
            raise ValueError("hot_picker must be 'rendezvous' or 'random'")
        if isinstance(source, RouterClient):
            self._client, self._owns_client = source, False
        else:
            self._client, self._owns_client = RouterClient(source), True
        self.picker = picker
        self.hot_picker = hot_picker
        self.on_change: Optional[Callable[[int], None]] = on_change
        self._table: Optional[RoutingTable] = None
        self._prehashed = False
        self._ready = threading.Event()
        self._stop = threading.Event()
        self._call: Optional["grpc.Call"] = None
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._watch, name="ranger-local-router", daemon=True)
        self._started = False
        if autostart:
            self.start()

    def __enter__(self) -> "LocalRouter":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def start(self) -> None:
        """Begin following the table (done by the constructor unless ``autostart=False``)."""
        if not self._started:
            self._started = True
            self._thread.start()

    @property
    def ready(self) -> bool:
        return self._ready.is_set()

    @property
    def generation(self) -> int:
        """The generation of the table in use (0 before the first)."""
        t = self._table
        return t.generation if t else 0

    @property
    def job_id(self) -> str:
        t = self._table
        return t.job_id if t else ""

    @property
    def table(self) -> Optional[RoutingTable]:
        """The table in use, or None before the first."""
        return self._table

    def wait_ready(self, timeout: Optional[float] = 30.0) -> None:
        """Block until the first table arrives; raises AdapterTimeoutError past ``timeout``."""
        if not self._ready.wait(timeout):
            raise AdapterTimeoutError(f"no routing table within {timeout}s")

    def route(self, key: KeyLike) -> Route:
        """Route one key from the local table."""
        table = self._table
        if table is None:
            raise AdapterUnavailableError("no routing table yet (the adapter has no assignment)")
        if self._prehashed and not isinstance(key, SliceKey):
            raise InvalidArgumentError("the job is PREHASHED: route with SliceKey keys")
        return table.route(resolve_slice_key(key), self.picker, self.hot_picker)

    def route_batch(self, keys: Sequence[KeyLike]) -> List[Route]:
        """Route many keys, all from one table."""
        table = self._table
        if table is None:
            raise AdapterUnavailableError("no routing table yet (the adapter has no assignment)")
        if self._prehashed and any(not isinstance(k, SliceKey) for k in keys):
            raise InvalidArgumentError("the job is PREHASHED: route with SliceKey keys")
        return [table.route(resolve_slice_key(k), self.picker, self.hot_picker) for k in keys]

    def close(self) -> None:
        self._stop.set()
        with self._lock:
            c = self._call
        if c is not None:
            c.cancel()
        if self._started and self._thread is not threading.current_thread():
            self._thread.join(timeout=5)
        if self._owns_client:
            self._client.close()

    def _watch(self) -> None:
        backoff = Backoff()
        while not self._stop.is_set():
            t = self._table
            try:
                call = self._client.watch_assignment(
                    t.job_id if t else "", t.generation if t else 0
                )
                with self._lock:
                    if self._stop.is_set():
                        call.cancel()
                        return
                    self._call = call
                for msg in call:
                    backoff.reset()
                    self._apply(msg)
                err: object = "stream ended"
            except grpc.RpcError as e:
                if self._stop.is_set():
                    return
                err = e.details() if callable(getattr(e, "details", None)) else e
            except Exception as e:  # noqa: BLE001 - a callback or bad table must not kill the watcher
                err = e
            if self._stop.is_set():
                return
            delay = backoff.next()
            log.info("ranger adapter: assignment stream lost (%s); retrying in %.2fs", err, delay)
            self._stop.wait(delay)

    def _apply(self, msg: "router_pb2.WatchAssignmentResponse") -> None:
        if not msg.HasField("table"):
            return
        cur = self._table
        if cur is not None and msg.job_id == cur.job_id and msg.generation < cur.generation:
            return
        try:
            table = RoutingTable(msg.job_id, msg.generation, msg.leased, msg.table)
        except ValueError as e:
            log.warning("ranger adapter: ignoring malformed routing table: %s", e)
            return
        self._prehashed = msg.prehashed
        self._table = table
        self._ready.set()
        cb = self.on_change
        if cb is not None:
            try:
                cb(table.generation)
            except Exception:  # noqa: BLE001
                log.exception("ranger adapter: on_change callback failed")
