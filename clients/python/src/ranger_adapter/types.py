"""Plain-Python result types of the adapter clients."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import NamedTuple, Optional, Tuple

REPLICA_ACTIVE = 1
REPLICA_PENDING = 2
REPLICA_REVOKING = 3


@dataclass(frozen=True)
class Replica:
    """One task serving a range. ``since`` is 0 when routed from a local table."""

    task_id: str
    address: str
    zone: str = ""
    since: int = 0
    state: int = REPLICA_ACTIVE


@dataclass(frozen=True)
class Route:
    """Where one key should be sent.

    ``replicas`` lists every replica a route may use for the key's range (the
    chosen one included), for failover.
    """

    slice_key: int
    task_id: str
    address: str
    replicas: Tuple[Replica, ...]
    generation: int


class KeyRange(NamedTuple):
    """A half-open interval ``[start, end)`` of the key space; ``end`` is at most 2**63."""

    start: int
    end: int


class FencingToken(NamedTuple):
    """Orders the holders of a key; compare tokens only within one ``job_id``."""

    job_id: str
    generation: int


@dataclass(frozen=True)
class RouterStatus:
    ready: bool
    job: str
    job_id: str
    generation: int
    leased: bool
    prehashed: bool
    reporting_load: bool
    picker: str
    adapter_incarnation: str
    hot_picker: str = ""


@dataclass(frozen=True)
class RangeletStatus:
    started: bool
    registered: bool
    ready: bool
    draining: bool
    superseded: bool
    task_id: str
    address: str
    job: str
    job_id: str
    generation: int
    leased: bool
    prehashed: bool
    lease_expiry: Optional[datetime]
    owned_fraction: float
    misrouted: int
    adapter_incarnation: str
