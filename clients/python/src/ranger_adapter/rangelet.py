"""RangeletClient: own keys through the adapter (``--mode rangelet``).

Ownership answers come from the adapter and are never guessed: when the
adapter is unreachable every ownership call raises
:class:`~ranger_adapter.AdapterUnavailableError`. In a LEASED job the
adapter's lease is the application's, so an application that cannot reach its
adapter must treat itself as owning nothing.
"""

from __future__ import annotations

import logging
import queue
import threading
from datetime import datetime, timezone
from typing import Callable, List, Optional, Sequence, Tuple

import grpc

from . import _base
from ._base import DEFAULT_TARGET, DEFAULT_TIMEOUT, MAX_BATCH, Backoff, LoadBuffer, call
from ._gen import rangelet_pb2, rangelet_pb2_grpc, types_pb2
from ._keys import KeyLike, to_key
from .errors import AdapterError
from .router import RouterClient
from .types import FencingToken, KeyRange, RangeletStatus

log = logging.getLogger("ranger_adapter")

OnChange = Callable[[List[KeyRange], List[KeyRange], bool], None]


def _ranges(msgs: "Sequence[types_pb2.KeyRange]") -> List[KeyRange]:
    return [KeyRange(r.start, r.end) for r in msgs]


def _normalize(ranges: Sequence[Tuple[int, int]]) -> List[KeyRange]:
    out: List[KeyRange] = []
    for start, end in sorted(ranges):
        if start >= end:
            continue
        if out and start <= out[-1].end:
            if end > out[-1].end:
                out[-1] = KeyRange(out[-1].start, end)
        else:
            out.append(KeyRange(start, end))
    return out


def _subtract(a: Sequence[KeyRange], b: Sequence[KeyRange]) -> List[KeyRange]:
    """The parts of the normalized range list ``a`` not covered by ``b``."""
    out: List[KeyRange] = []
    j = 0
    for start, end in a:
        cur = start
        while j < len(b) and b[j].end <= cur:
            j += 1
        k = j
        while k < len(b) and b[k].start < end:
            if b[k].start > cur:
                out.append(KeyRange(cur, b[k].start))
            cur = max(cur, b[k].end)
            k += 1
        if cur < end:
            out.append(KeyRange(cur, end))
    return out


class Handle:
    """Proof that this task owned a key when the handle was taken.

    Use as a context manager::

        with rl.handle(key) as h:
            if not h.owned:
                ...  # not ours: redirect
            result = compute(key)
            if not h.continuous():
                ...  # ownership moved while we worked: do not externalize

    ``token`` is the key's fencing token (LEASED jobs): pass it with writes to
    storage shared between tasks. Leaving the ``with`` block releases the
    handle unless ``continuous(release=True)`` already did.
    """

    def __init__(
        self,
        client: "RangeletClient",
        owned: bool,
        handle_id: int,
        slice_key: int,
        generation: int,
        token: Optional[FencingToken],
        expires_at: Optional[datetime],
    ) -> None:
        self._client = client
        self.owned = owned
        self.handle_id = handle_id
        self.slice_key = slice_key
        self.generation = generation
        self.token = token
        self.expires_at = expires_at
        self._released = not owned or handle_id == 0

    @property
    def released(self) -> bool:
        return self._released

    def continuous(self, release: bool = False) -> bool:
        """Has the key stayed with this task, uninterrupted, since the handle was taken?

        A handle the adapter no longer holds (released, expired, evicted, or
        from an earlier adapter process) is never continuous. With
        ``release=True`` the handle is forgotten in the same call.
        """
        if self._released:
            return False
        resp = call(
            self._client._stub.CheckHandle,
            rangelet_pb2.CheckHandleRequest(handle_id=self.handle_id, release=release),
            self._client.timeout,
        )
        if release:
            self._released = True
        return bool(resp.continuous)

    def release(self) -> None:
        """Forget the handle (idempotent)."""
        if self._released:
            return
        call(
            self._client._stub.ReleaseHandles,
            rangelet_pb2.ReleaseHandlesRequest(handle_ids=[self.handle_id]),
            self._client.timeout,
        )
        self._released = True

    def __enter__(self) -> "Handle":
        return self

    def __exit__(self, *exc: object) -> None:
        try:
            self.release()
        except AdapterError:
            # Best effort: the adapter forgets the handle after --handle-ttl anyway,
            # and raising here would mask the exception leaving the block.
            log.debug("ranger adapter: releasing handle %d failed", self.handle_id)

    def __repr__(self) -> str:
        return (
            f"Handle(owned={self.owned}, handle_id={self.handle_id}, "
            f"slice_key={self.slice_key}, generation={self.generation})"
        )


class RangeletClient:
    """Client of ``ranger.adapter.v1.RangeletService``.

    Ownership calls (``owns``, ``handle``) raise when the adapter is unreachable
    and never default to "owned". After :meth:`start` a small daemon thread
    (``keepalive_interval`` seconds, default 1) notices an adapter restart and
    sends ``Start`` again; :meth:`drain` ends that for good.

    Background threads do not survive ``fork()``: create the client after forking
    (a gunicorn ``post_fork`` hook, one per worker), never before it.
    """

    def __init__(
        self,
        target: str = DEFAULT_TARGET,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        channel: Optional[grpc.Channel] = None,
        keepalive_interval: float = 1.0,
    ) -> None:
        self.target = target
        self.timeout = timeout
        self.keepalive_interval = keepalive_interval
        self._owns_channel = channel is None
        self._channel = channel if channel is not None else _base.open_channel(target)
        self._stub = rangelet_pb2_grpc.RangeletServiceStub(self._channel)
        self._load = LoadBuffer(self._send_load)
        self._router: Optional[RouterClient] = None
        self._started = False
        self._drained = False
        self._incarnation = ""
        self._start_lock = threading.Lock()
        self._keepalive: Optional[threading.Thread] = None
        self._cb_lock = threading.Lock()
        self._callbacks: List[OnChange] = []
        self._owned: Optional[List[KeyRange]] = None
        self._events: "queue.Queue[Optional[tuple]]" = queue.Queue()
        self._dispatcher: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._watch_call: Optional["grpc.Call"] = None
        self._watch_lock = threading.Lock()
        self._watcher: Optional[threading.Thread] = None
        self.reconnects = 0

    def __enter__(self) -> "RangeletClient":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    @property
    def router(self) -> RouterClient:
        """A :class:`RouterClient` on the same adapter (a rangelet-mode adapter also routes).

        A route says where to **send** a key (use it for a redirect hint), not what
        this task may **serve**: only :meth:`owns` / :meth:`handle` say that. In a
        LEASED job a route can name a PENDING replica that does not own the key yet.
        """
        if self._router is None:
            self._router = RouterClient(self.target, timeout=self.timeout, channel=self._channel)
        return self._router

    def start(self) -> None:
        """Register the task and begin serving ownership. Idempotent.

        Call it once the application can serve (after binding its port). It
        returns at once; ``wait_ready`` waits for the first assignment. If the
        adapter restarts, a keepalive thread calls Start again by itself. Raises
        :class:`~ranger_adapter.AdapterError` after :meth:`drain`: a draining task
        must not register again.
        """
        if self._drained:
            raise AdapterError("this task was drained (drain() was called); it cannot start again")
        call(self._stub.Start, rangelet_pb2.StartRequest(), self.timeout)
        with self._start_lock:
            self._started = True
            if self._keepalive is None and not self._stop.is_set():
                self._keepalive = threading.Thread(
                    target=self._keepalive_loop, name="ranger-keepalive", daemon=True
                )
                self._keepalive.start()
        try:
            self._incarnation = self.status().adapter_incarnation
        except AdapterError:
            pass

    def status(self, wait_ready: bool = False, timeout: Optional[float] = None) -> RangeletStatus:
        """The task's state. With ``wait_ready`` the adapter blocks until its first assignment."""
        req = rangelet_pb2.RangeletServiceGetStatusRequest(wait_ready=wait_ready)
        s = call(self._stub.GetStatus, req, timeout or self.timeout)
        lease = None
        if s.HasField("lease_expiry"):
            lease = s.lease_expiry.ToDatetime(tzinfo=timezone.utc)
        return RangeletStatus(
            s.started, s.registered, s.ready, s.draining, s.superseded, s.task_id, s.address,
            s.job, s.job_id, s.generation, s.leased, s.prehashed, lease, s.owned_fraction,
            s.misrouted, s.adapter_incarnation,
        )

    def wait_ready(self, timeout: Optional[float] = 30.0) -> RangeletStatus:
        """Block until the task holds an assignment (riding out an adapter that is not up yet)."""
        return _base.wait_until_ready(
            lambda t: self.status(wait_ready=True, timeout=t), timeout, "rangelet", self._stop.is_set
        )

    def owns(self, key: KeyLike) -> bool:
        """Does this task serve ``key`` now? Raises when the adapter cannot answer."""
        return self.owns_many([key])[0]

    def owns_many(self, keys: Sequence[KeyLike]) -> List[bool]:
        """``owns`` for many keys (10,000 per call), in order; one raise fails them all."""
        out: List[bool] = []
        for part in _base.chunks(list(keys), MAX_BATCH):
            if not part:
                continue
            resp = call(
                self._stub.Owns,
                rangelet_pb2.OwnsRequest(keys=[to_key(k) for k in part]),
                self.timeout,
            )
            if len(resp.owned) != len(part):
                raise AdapterError("adapter answered a different number of keys than asked")
            out.extend(bool(x) for x in resp.owned)
        return out

    def handle(self, key: KeyLike, wait: bool = False, timeout: Optional[float] = None) -> Handle:
        """Take a proof of ownership of ``key``.

        A key this task does not serve gets ``owned=False`` (no handle kept).
        With ``wait`` (LEASED jobs) the adapter first waits, up to ``timeout``
        seconds, for a handoff to this task to complete.
        """
        resp = call(
            self._stub.AcquireHandle,
            rangelet_pb2.AcquireHandleRequest(key=to_key(key), wait=wait),
            timeout or self.timeout,
        )
        token = None
        if resp.owned and resp.HasField("token"):
            token = FencingToken(resp.token.job_id, resp.token.generation)
        expires = None
        if resp.owned and resp.HasField("expires_at"):
            expires = resp.expires_at.ToDatetime(tzinfo=timezone.utc)
        return Handle(
            self, resp.owned, resp.handle_id, resp.slice_key, resp.generation, token, expires
        )

    def owned_ranges(self) -> List[KeyRange]:
        """The key ranges this task serves now, adjacent ranges merged."""
        resp = call(self._stub.OwnedRanges, rangelet_pb2.OwnedRangesRequest(), self.timeout)
        return _ranges(resp.ranges)

    def on_change(self, callback: OnChange) -> None:
        """Call ``callback(acquired, released, initial)`` whenever ownership changes.

        For **cache upkeep** (drop state of released ranges), never for gating
        ownership: decide each request with :meth:`owns` / :meth:`handle`, which ask
        the adapter at that moment.

        Callbacks run in order on one background thread (never on the caller's
        thread, so a callback may call back into the client). The first call has
        ``initial=True`` and everything owned in ``acquired``; a callback added later
        gets that first call, with what is owned at that time, from the same thread.
        When the stream to the adapter drops (the adapter died or restarted, and a
        LEASED lease may have lapsed) everything owned is reported as ``released`` at
        once, and the acquisitions after it reconnects arrive as an ordinary change
        (``initial=False``). So a callback that drops state for ``released`` ranges
        never misses one.
        """
        with self._cb_lock:
            self._callbacks.append(callback)
            if self._owned is not None:
                self._events.put((callback, list(self._owned), [], True))
        self._ensure_threads()

    def _ensure_threads(self) -> None:
        with self._watch_lock:
            if self._stop.is_set():
                return
            if self._dispatcher is None:
                self._dispatcher = threading.Thread(
                    target=self._dispatch, name="ranger-ownership-callbacks", daemon=True
                )
                self._dispatcher.start()
            if self._watcher is None:
                self._watcher = threading.Thread(
                    target=self._watch, name="ranger-ownership-watch", daemon=True
                )
                self._watcher.start()

    def record_load(self, key: KeyLike, cost: float = 1.0) -> None:
        """Buffer a load sample; a background thread sends batches (every 50 ms or 512 samples).

        Load is advisory: when the buffer is full samples are dropped and
        counted in ``load_dropped``.
        """
        self._load.record(key, cost)

    def flush(self) -> None:
        """Send buffered load now; raises if the adapter cannot take it."""
        self._load.flush()

    @property
    def load_dropped(self) -> int:
        return self._load.dropped

    @property
    def load_failed(self) -> int:
        return self._load.failed

    def drain(self, wait: bool = True, timeout: Optional[float] = None) -> bool:
        """Tell Ranger this task is shutting down, so its ranges move elsewhere.

        With ``wait`` it blocks, up to ``timeout`` seconds (None: no limit),
        until the task serves no range. Returns whether the task served no
        range when the call returned. One-way, and shared with the adapter's
        own SIGTERM drain: after it this client never registers the task again
        (no keepalive Start; :meth:`start` raises).
        """
        with self._start_lock:
            self._drained = True
            self._started = False
        resp = call(self._stub.Drain, rangelet_pb2.DrainRequest(wait=wait), timeout)
        return bool(resp.released)

    def close(self) -> None:
        """Stop the background threads, flush buffered load, close the channel."""
        self._stop.set()
        with self._watch_lock:
            c = self._watch_call
        if c is not None:
            c.cancel()
        self._events.put(None)
        me = threading.current_thread()
        for t in (self._watcher, self._dispatcher, self._keepalive):
            if t is not None and t is not me:
                t.join(timeout=5)
        if self._router is not None:
            self._router.close()
        self._load.close()
        if self._owns_channel:
            self._channel.close()

    def _send_load(self, samples: List["types_pb2.LoadSample"]) -> None:
        call(
            self._stub.RecordLoad,
            rangelet_pb2.RangeletServiceRecordLoadRequest(samples=samples),
            self.timeout,
        )

    def _resync_start(self) -> None:
        """Re-send Start if the adapter restarted (a new process forgets it)."""
        if not self._started or self._drained:
            return
        s = self.status()
        if self._drained or not self._started:
            return
        if s.adapter_incarnation != self._incarnation or not s.started:
            log.info("ranger adapter: restarted (incarnation changed); calling Start again")
            call(self._stub.Start, rangelet_pb2.StartRequest(), self.timeout)
        self._incarnation = s.adapter_incarnation

    def _keepalive_loop(self) -> None:
        while not self._stop.wait(self.keepalive_interval):
            try:
                self._resync_start()
            except Exception as err:  # noqa: BLE001 - keep trying; the adapter may be restarting
                log.debug("ranger adapter: keepalive: %s", err)

    def _watch(self) -> None:
        backoff = Backoff()
        while not self._stop.is_set():
            err: object = "stream ended"
            try:
                self._resync_start()
                call_ = self._stub.WatchOwnership(rangelet_pb2.WatchOwnershipRequest())
                with self._watch_lock:
                    if self._stop.is_set():
                        call_.cancel()
                        return
                    self._watch_call = call_
                first = True
                for msg in call_:
                    if first:
                        first = False
                        self.reconnects += 1
                    backoff.reset()
                    self._deliver(msg)
            except grpc.RpcError as e:
                if self._stop.is_set():
                    return
                err = e.details() if callable(getattr(e, "details", None)) else e
            except Exception as e:  # noqa: BLE001
                err = e
            if self._stop.is_set():
                return
            self._lose_ownership()
            delay = backoff.next()
            log.info("ranger adapter: ownership stream lost (%s); retrying in %.2fs", err, delay)
            self._stop.wait(delay)

    def _lose_ownership(self) -> None:
        """The stream dropped: the adapter died or restarted and a lease may have lapsed, so
        everything owned is released until the next stream says otherwise."""
        with self._cb_lock:
            prev = self._owned
            if prev is None:
                return  # nothing reported yet: the first call is still the initial one
            self._owned = []
            if not prev:
                return
            self._publish([], list(prev), False)

    def _publish(self, acquired: List[KeyRange], released: List[KeyRange], initial: bool) -> None:
        for cb in list(self._callbacks):  # caller holds _cb_lock: enqueue order is event order
            self._events.put((cb, acquired, released, initial))

    def _dispatch(self) -> None:
        while True:
            item = self._events.get()
            if item is None or self._stop.is_set():
                return
            cb, acquired, released, initial = item
            self._invoke(cb, acquired, released, initial)

    def _deliver(self, msg: "rangelet_pb2.WatchOwnershipResponse") -> None:
        with self._cb_lock:
            prev = self._owned
            if msg.initial:
                cur = _normalize(_ranges(msg.acquired))
                if prev is None:
                    acquired, released, initial = cur, [], True
                else:
                    acquired, released, initial = _subtract(cur, prev), _subtract(prev, cur), False
                    if not acquired and not released:
                        self._owned = cur
                        return
            else:
                base = prev or []
                acq = _ranges(msg.acquired)
                rel = _ranges(msg.released)
                cur = _normalize(_subtract(base, _normalize(rel)) + _normalize(acq))
                acquired, released, initial = _normalize(acq), _normalize(rel), False
            self._owned = cur
            self._publish(acquired, released, initial)

    @staticmethod
    def _invoke(cb: OnChange, acquired: List[KeyRange], released: List[KeyRange], initial: bool) -> None:
        try:
            cb(acquired, released, initial)
        except Exception:  # noqa: BLE001
            log.exception("ranger adapter: on_change callback failed")
