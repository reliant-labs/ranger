"""Shared plumbing: channels, error mapping, backoff, batched load recording."""

from __future__ import annotations

import logging
import random
import threading
import time
from typing import Any, Callable, List, Optional, Sequence

import grpc

from ._gen import types_pb2
from ._keys import KeyLike, to_key
from .errors import (
    AdapterError,
    AdapterTimeoutError,
    AdapterUnavailableError,
    from_rpc_error,
)

log = logging.getLogger("ranger_adapter")

DEFAULT_TARGET = "unix:///run/ranger/adapter.sock"
DEFAULT_TIMEOUT = 5.0
MAX_BATCH = 10_000  # the adapter's bound on keys / samples per call

LOAD_FLUSH_INTERVAL = 0.05
LOAD_FLUSH_SAMPLES = 512
LOAD_BUFFER_CAPACITY = 8192


def open_channel(target: str) -> grpc.Channel:
    # No env proxy: the adapter is local (a unix socket or loopback).
    return grpc.insecure_channel(
        target,
        options=[
            ("grpc.enable_http_proxy", 0),
            # Identity encoding only: compressing ~100-byte messages over a local socket
            # costs CPU for nothing, and grpcio (seen with 1.86) occasionally hands a
            # gzip-compressed message to the application undecompressed (about 1 call in
            # 10^5) although the frame is correctly flagged and the stream says
            # grpc-encoding: gzip (grpc/grpc#44267). The adapter no longer compresses
            # responses either.
            ("grpc.compression_enabled_algorithms_bitset", 1),
            # An adapter that starts after the app, or restarts, should be found
            # again within a second or two, not after gRPC's default 2-minute backoff.
            # (Do not set min_reconnect_backoff_ms: gRPC also uses it as the
            # connect-attempt timeout, and a loaded host needs more than 100 ms.)
            ("grpc.initial_reconnect_backoff_ms", 100),
            ("grpc.max_reconnect_backoff_ms", 2000),
        ],
    )


def call(method: Callable[..., Any], request: Any, timeout: Optional[float]) -> Any:
    """Invoke a unary stub method, mapping ``grpc.RpcError`` to ``AdapterError``."""
    try:
        return method(request, timeout=timeout)
    except grpc.RpcError as err:
        raise from_rpc_error(err) from err


def chunks(items: Sequence[Any], size: int = MAX_BATCH) -> List[Sequence[Any]]:
    return [items[i : i + size] for i in range(0, len(items), size)] or [items]


class Backoff:
    """Jittered exponential backoff for redialing a stream."""

    def __init__(self, initial: float = 0.1, maximum: float = 5.0) -> None:
        self._initial = initial
        self._max = maximum
        self._cur = initial

    def reset(self) -> None:
        self._cur = self._initial

    def next(self) -> float:
        delay = random.uniform(self._cur / 2, self._cur)
        self._cur = min(self._cur * 2, self._max)
        return delay


class LoadBuffer:
    """Buffers load samples and sends them in batches from a background thread.

    Load is advisory: when the buffer is full the new sample is dropped and
    counted in ``dropped``; a batch the adapter refuses or cannot receive is
    dropped and counted in ``failed``. A batch goes out 50 ms after the first
    sample of a batch, or as soon as 512 samples are waiting.

    The flusher is a daemon thread that survives any exception (it logs and counts
    the lost batch). Threads do not survive ``fork()``: create clients after forking
    (in a gunicorn ``post_fork`` hook, or per worker), never before it.
    """

    def __init__(
        self,
        send: Callable[[List["types_pb2.LoadSample"]], None],
        *,
        interval: float = LOAD_FLUSH_INTERVAL,
        batch: int = LOAD_FLUSH_SAMPLES,
        capacity: int = LOAD_BUFFER_CAPACITY,
    ) -> None:
        self._send = send
        self._interval = interval
        self._batch = batch
        self._capacity = capacity
        self._lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._buf: List[Any] = []
        self._nonempty = threading.Event()
        self._full = threading.Event()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._failing = False
        self.dropped = 0
        self.failed = 0
        self.sent = 0

    def record(self, key: KeyLike, cost: float = 1.0) -> None:
        sample = types_pb2.LoadSample(key=to_key(key), cost=cost)
        with self._lock:
            if self._stop.is_set():
                raise AdapterError("client is closed")
            if len(self._buf) >= self._capacity:
                self.dropped += 1
                return
            self._buf.append(sample)
            if self._thread is None:
                self._thread = threading.Thread(
                    target=self._run, name="ranger-load-flusher", daemon=True
                )
                self._thread.start()
            self._nonempty.set()
            if len(self._buf) >= self._batch:
                self._full.set()

    def flush(self) -> None:
        """Send everything buffered now; raises if the adapter refuses or is unreachable."""
        self._flush(swallow=False)

    def close(self) -> None:
        with self._lock:
            self._stop.set()
            thread = self._thread
        self._nonempty.set()
        self._full.set()
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=5)
        self._flush(swallow=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            self._nonempty.wait()
            if self._stop.is_set():
                return
            self._full.wait(self._interval)
            try:
                self._flush(swallow=True)
            except Exception:  # noqa: BLE001 - load is advisory; the flusher must keep running
                log.exception("ranger adapter: load flusher error (continuing)")

    def _flush(self, swallow: bool) -> None:
        with self._send_lock:
            with self._lock:
                batch, self._buf = self._buf, []
                self._nonempty.clear()
                self._full.clear()
            parts = [p for p in chunks(batch) if len(p)]
            for i, part in enumerate(parts):
                try:
                    self._send(list(part))
                except Exception as err:  # noqa: BLE001 - see swallow below
                    self.failed += sum(len(p) for p in parts[i:])
                    if swallow:
                        if not self._failing:
                            log.warning("ranger adapter: dropping load samples: %s", err)
                        self._failing = True
                        return
                    raise
                self.sent += len(part)
                self._failing = False

    @property
    def pending(self) -> int:
        with self._lock:
            return len(self._buf)


def wait_until_ready(
    fetch: Callable[[Optional[float]], Any],
    timeout: Optional[float],
    what: str,
    closed: Callable[[], bool] = lambda: False,
) -> Any:
    """Poll ``fetch(per_call_timeout)`` (a ``GetStatus`` with wait_ready) until ``.ready``.

    The adapter blocks each call until its first assignment; this loop also rides
    out an adapter that is not listening yet (UNAVAILABLE) and calls that time out.
    With ``timeout=None`` it waits for as long as it takes, until the client is closed.
    """
    deadline = None if timeout is None else time.monotonic() + timeout
    while True:
        if closed():
            raise AdapterError("client is closed")
        left: Optional[float] = None
        if deadline is not None:
            left = deadline - time.monotonic()
            if left <= 0:
                raise AdapterTimeoutError(f"{what} not ready within {timeout}s")
        try:
            status = fetch(left)
            if status.ready:
                return status
        except AdapterTimeoutError:
            if deadline is not None and time.monotonic() >= deadline:
                raise AdapterTimeoutError(f"{what} not ready within {timeout}s") from None
        except AdapterUnavailableError:
            pass
        except (AdapterError, ValueError):
            if closed():
                raise AdapterError("client is closed") from None
            raise
        time.sleep(0.05)
