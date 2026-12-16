"""Thin Python client for Ranger's language-neutral adapter (``ranger adapter``).

* :class:`RouterClient` - route keys with one local RPC each.
* :class:`LocalRouter` - route keys in-process from the streamed routing table.
* :class:`RangeletClient` - own keys: ``owns``, handles, ownership changes, load, drain.

See the package README and docs/adapter.md in the Ranger repository.
"""

from ._base import DEFAULT_TARGET
from ._keys import SliceKey
from .errors import (
    AdapterError,
    AdapterTimeoutError,
    AdapterUnavailableError,
    FailedPreconditionError,
    InvalidArgumentError,
)
from .hashing import pick, score, slice_key
from .local import LocalRouter, RoutingTable
from .rangelet import Handle, RangeletClient
from .router import RouterClient
from .types import (
    FencingToken,
    KeyRange,
    RangeletStatus,
    Replica,
    Route,
    RouterStatus,
)

__version__ = "0.6.0.dev0"

__all__ = [
    "DEFAULT_TARGET",
    "AdapterError",
    "AdapterTimeoutError",
    "AdapterUnavailableError",
    "FailedPreconditionError",
    "FencingToken",
    "Handle",
    "InvalidArgumentError",
    "KeyRange",
    "LocalRouter",
    "RangeletClient",
    "RangeletStatus",
    "Replica",
    "Route",
    "RouterClient",
    "RouterStatus",
    "RoutingTable",
    "SliceKey",
    "pick",
    "score",
    "slice_key",
]
