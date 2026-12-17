"""RouterClient: route keys through the adapter, one local RPC per call."""

from __future__ import annotations

import threading
from typing import List, Optional, Sequence

import grpc

from . import _base
from ._base import DEFAULT_TARGET, DEFAULT_TIMEOUT, MAX_BATCH, LoadBuffer, call
from ._gen import router_pb2, router_pb2_grpc, types_pb2
from ._keys import KeyLike, to_key
from .types import Replica, Route, RouterStatus


def route_from_pb(r: "router_pb2.Route") -> Route:
    replicas = tuple(
        Replica(x.task_id, x.address, x.zone, x.since, x.state) for x in r.replicas
    )
    return Route(r.slice_key, r.task_id, r.address, replicas, r.generation)


class RouterClient:
    """Client of ``ranger.adapter.v1.RouterService``.

    Keys may be ``str`` (sent as text), ``bytes`` (raw) or
    :class:`~ranger_adapter.SliceKey`. Every failure raises a subclass of
    :class:`~ranger_adapter.AdapterError`; routing before the adapter holds an
    assignment raises :class:`~ranger_adapter.AdapterUnavailableError`.

    A route says where to **send** a key. It is not proof that the replica may
    **serve** it: only ``RangeletClient.owns()`` / ``handle()`` on that task say so
    (in a LEASED job a route can name a PENDING replica that does not own the key yet).

    Create clients after ``fork()`` (a gunicorn ``post_fork`` hook, one per worker):
    background threads do not survive a fork.
    """

    def __init__(
        self,
        target: str = DEFAULT_TARGET,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        channel: Optional[grpc.Channel] = None,
    ) -> None:
        self.target = target
        self.timeout = timeout
        self._owns_channel = channel is None
        self._channel = channel if channel is not None else _base.open_channel(target)
        self._stub = router_pb2_grpc.RouterServiceStub(self._channel)
        self._load = LoadBuffer(self._send_load)
        self._closed = threading.Event()

    def __enter__(self) -> "RouterClient":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def route(self, key: KeyLike, timeout: Optional[float] = None) -> Route:
        """Where to send ``key``: the chosen replica and every routable one."""
        req = router_pb2.RouteRequest(key=to_key(key))
        resp = call(self._stub.Route, req, timeout or self.timeout)
        return route_from_pb(resp.route)

    def route_batch(self, keys: Sequence[KeyLike], timeout: Optional[float] = None) -> List[Route]:
        """Route many keys in as few calls as possible (10,000 per call), in order."""
        out: List[Route] = []
        for part in _base.chunks(list(keys), MAX_BATCH):
            if not part:
                continue
            req = router_pb2.RouteBatchRequest(keys=[to_key(k) for k in part])
            resp = call(self._stub.RouteBatch, req, timeout or self.timeout)
            out.extend(route_from_pb(r) for r in resp.routes)
        return out

    def status(self, wait_ready: bool = False, timeout: Optional[float] = None) -> RouterStatus:
        """The router's state. With ``wait_ready`` the adapter blocks until its first assignment."""
        req = router_pb2.RouterServiceGetStatusRequest(wait_ready=wait_ready)
        s = call(self._stub.GetStatus, req, timeout or self.timeout)
        return RouterStatus(
            s.ready, s.job, s.job_id, s.generation, s.leased, s.prehashed,
            s.reporting_load, s.picker, s.adapter_incarnation,
            s.hot_picker,
        )

    def wait_ready(self, timeout: Optional[float] = 30.0) -> RouterStatus:
        """Block until the adapter holds an assignment (also riding out an adapter that is not up yet)."""
        return _base.wait_until_ready(
            lambda t: self.status(wait_ready=True, timeout=t), timeout, "router", self._closed.is_set
        )

    def record_load(self, key: KeyLike, cost: float = 1.0) -> None:
        """Buffer a load sample; a background thread sends batches (every 50 ms or 512 samples).

        Needs the adapter's ``--report-load`` (and a proxy key). Load is
        advisory: when the buffer is full samples are dropped and counted in
        ``load_dropped``.
        """
        self._load.record(key, cost)

    def flush(self) -> None:
        """Send buffered load now; raises if the adapter refuses it."""
        self._load.flush()

    @property
    def load_dropped(self) -> int:
        """Samples dropped because the buffer was full."""
        return self._load.dropped

    @property
    def load_failed(self) -> int:
        """Samples lost because the adapter could not take them."""
        return self._load.failed

    def watch_assignment(
        self, known_job_id: str = "", known_generation: int = 0
    ) -> "grpc.Call":
        """Open the raw ``WatchAssignment`` stream (iterate it; ``cancel()`` ends it)."""
        req = router_pb2.WatchAssignmentRequest(
            known_job_id=known_job_id, known_generation=known_generation
        )
        return self._stub.WatchAssignment(req)  # type: ignore[no-any-return]

    def close(self) -> None:
        """Flush buffered load and close the channel."""
        self._closed.set()
        self._load.close()
        if self._owns_channel:
            self._channel.close()

    def _send_load(self, samples: List["types_pb2.LoadSample"]) -> None:
        call(
            self._stub.RecordLoad,
            router_pb2.RouterServiceRecordLoadRequest(samples=samples),
            self.timeout,
        )
