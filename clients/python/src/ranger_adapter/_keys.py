"""Key types accepted by the clients, and their conversion to ``Key`` messages."""

from __future__ import annotations

from typing import Union

from ._gen import types_pb2
from .hashing import KEYSPACE_END


class SliceKey(int):
    """A ready-made position in ``[0, 2**63)``, sent as ``Key.slice_key``.

    Use it when you hash keys yourself or the job is PREHASHED. Values outside
    the key space are refused, never masked: masking would hide a hashing bug.
    """

    def __new__(cls, value: int) -> "SliceKey":
        value = int(value)
        if not 0 <= value < KEYSPACE_END:
            raise ValueError(f"slice key {value} is outside [0, 2**63)")
        return super().__new__(cls, value)


KeyLike = Union[str, bytes, bytearray, memoryview, SliceKey]


def to_key(key: KeyLike) -> "types_pb2.Key":
    """Build the ``Key`` message: str -> text, bytes -> raw, SliceKey -> slice_key."""
    if isinstance(key, SliceKey):
        return types_pb2.Key(slice_key=int(key))
    if isinstance(key, str):
        return types_pb2.Key(text=key)
    if isinstance(key, (bytes, bytearray, memoryview)):
        return types_pb2.Key(raw=bytes(key))
    raise TypeError(f"key must be str, bytes or SliceKey, not {type(key).__name__}")


def resolve_slice_key(key: KeyLike) -> int:
    """The key's position, hashed locally (a ``SliceKey`` is used as is)."""
    from .hashing import slice_key

    if isinstance(key, SliceKey):
        return int(key)
    if isinstance(key, (str, bytes, bytearray, memoryview)):
        return slice_key(key)
    raise TypeError(f"key must be str, bytes or SliceKey, not {type(key).__name__}")
