"""Key hashing and replica choice, exactly as the adapter and the Go SDK do them.

* ``slice_key(key)`` is ``XXH64(key bytes, seed 0) & (2**63 - 1)``
  (docs/concepts.md, "How keys become positions").
* ``score(slice_key, task_id)`` and ``pick(slice_key, task_ids)`` are the
  rendezvous rule of docs/design/adapter.md ("Routing rule"): the replica with
  the highest ``mix64(XXH64(task_id) ^ slice_key)`` wins, the earliest on a tie.

XXH64 comes from the ``xxhash`` package when it is importable (set
``RANGER_ADAPTER_PURE_HASH=1`` to ignore it) and from a pure-Python
implementation otherwise; both give identical results.
"""

from __future__ import annotations

import os
import struct
from typing import Callable, Optional, Sequence, Union

KEYSPACE_END = 1 << 63
_MASK63 = KEYSPACE_END - 1
_M64 = (1 << 64) - 1

_P1 = 11400714785074694791
_P2 = 14029467366897019727
_P3 = 1609587929392839161
_P4 = 9650029242287828579
_P5 = 2870177450012600261

_unpack4 = struct.Struct("<4Q").unpack_from
_unpack_q = struct.Struct("<Q").unpack_from
_unpack_i = struct.Struct("<I").unpack_from


def _rotl(x: int, r: int) -> int:
    return ((x << r) | (x >> (64 - r))) & _M64


def _round(acc: int, lane: int) -> int:
    acc = (acc + lane * _P2) & _M64
    return (_rotl(acc, 31) * _P1) & _M64


def _merge_round(h: int, v: int) -> int:
    h ^= _round(0, v)
    return (h * _P1 + _P4) & _M64


def xxh64_pure(data: Union[bytes, bytearray, memoryview], seed: int = 0) -> int:
    """XXH64 of ``data`` as an unsigned 64-bit integer, in pure Python."""
    data = bytes(data)
    n = len(data)
    i = 0
    if n >= 32:
        v1 = (seed + _P1 + _P2) & _M64
        v2 = (seed + _P2) & _M64
        v3 = seed & _M64
        v4 = (seed - _P1) & _M64
        limit = n - 32
        while i <= limit:
            a, b, c, d = _unpack4(data, i)
            v1 = _round(v1, a)
            v2 = _round(v2, b)
            v3 = _round(v3, c)
            v4 = _round(v4, d)
            i += 32
        h = (_rotl(v1, 1) + _rotl(v2, 7) + _rotl(v3, 12) + _rotl(v4, 18)) & _M64
        h = _merge_round(h, v1)
        h = _merge_round(h, v2)
        h = _merge_round(h, v3)
        h = _merge_round(h, v4)
    else:
        h = (seed + _P5) & _M64
    h = (h + n) & _M64
    while i + 8 <= n:
        (lane,) = _unpack_q(data, i)
        h ^= _round(0, lane)
        h = (_rotl(h, 27) * _P1 + _P4) & _M64
        i += 8
    if i + 4 <= n:
        (lane,) = _unpack_i(data, i)
        h ^= (lane * _P1) & _M64
        h = (_rotl(h, 23) * _P2 + _P3) & _M64
        i += 4
    while i < n:
        h ^= (data[i] * _P5) & _M64
        h = (_rotl(h, 11) * _P1) & _M64
        i += 1
    h ^= h >> 33
    h = (h * _P2) & _M64
    h ^= h >> 29
    h = (h * _P3) & _M64
    h ^= h >> 32
    return h


def _load_native() -> Optional[Callable[..., int]]:
    if os.environ.get("RANGER_ADAPTER_PURE_HASH"):
        return None
    try:
        import xxhash  # type: ignore[import-not-found]
    except ImportError:
        return None
    return xxhash.xxh64_intdigest  # type: ignore[no-any-return]


xxh64_native: Optional[Callable[..., int]] = _load_native()
"""``xxhash.xxh64_intdigest`` when usable, else ``None``."""

xxh64: Callable[..., int] = xxh64_native or xxh64_pure
"""The XXH64 in use: ``xxh64(data, seed=0) -> int``."""

BACKEND = "xxhash" if xxh64_native else "pure"


def _to_bytes(key: Union[bytes, bytearray, memoryview, str]) -> bytes:
    if isinstance(key, str):
        return key.encode("utf-8")
    if isinstance(key, (bytes, bytearray, memoryview)):
        return bytes(key)
    raise TypeError(f"key must be str or bytes, not {type(key).__name__}")


def slice_key(key: Union[bytes, bytearray, memoryview, str]) -> int:
    """The key's position in ``[0, 2**63)``: ``XXH64(key bytes) & (2**63 - 1)``.

    A ``str`` is hashed as its UTF-8 bytes.
    """
    return xxh64(_to_bytes(key)) & _MASK63


def mix64(x: int) -> int:
    """splitmix64's finalizer, arithmetic mod 2**64."""
    x &= _M64
    x ^= x >> 30
    x = (x * 0xBF58476D1CE4E5B9) & _M64
    x ^= x >> 27
    x = (x * 0x94D049BB133111EB) & _M64
    x ^= x >> 31
    return x


def score(slice_key: int, task_id: str) -> int:
    """The rendezvous score of ``task_id`` for ``slice_key`` (unsigned 64-bit)."""
    return mix64(xxh64(task_id.encode("utf-8")) ^ slice_key)


def pick(slice_key: int, task_ids: Sequence[str]) -> str:
    """The task with the highest rendezvous score; the earliest wins a tie."""
    if not task_ids:
        raise ValueError("pick: no task ids")
    best_id = task_ids[0]
    best = score(slice_key, best_id)
    for task_id in task_ids[1:]:
        s = score(slice_key, task_id)
        if s > best:
            best, best_id = s, task_id
    return best_id
