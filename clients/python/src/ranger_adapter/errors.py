"""Exceptions raised by the adapter clients.

Every failed call raises a subclass of :class:`AdapterError`; the original
``grpc.RpcError`` is chained as ``__cause__``. Ownership calls never turn a
failure into an answer: an application that cannot reach its adapter must
treat itself as owning nothing (in a LEASED job the adapter's lease *is* the
application's lease).
"""

from __future__ import annotations

from typing import Optional

import grpc


class AdapterError(Exception):
    """A call to the adapter failed. ``code`` is the gRPC status code, if any."""

    def __init__(self, message: str, code: Optional[grpc.StatusCode] = None) -> None:
        super().__init__(message)
        self.code = code


class AdapterUnavailableError(AdapterError):
    """The adapter cannot answer: not running, still starting, or no assignment yet."""


class InvalidArgumentError(AdapterError):
    """The adapter refused the request: a bad key, or a batch over 10,000."""


class FailedPreconditionError(AdapterError):
    """The adapter is not configured for the call (e.g. router RecordLoad without --report-load)."""


class AdapterTimeoutError(AdapterError, TimeoutError):
    """The call's deadline passed before the adapter answered."""


_BY_CODE = {
    grpc.StatusCode.UNAVAILABLE: AdapterUnavailableError,
    grpc.StatusCode.INVALID_ARGUMENT: InvalidArgumentError,
    grpc.StatusCode.FAILED_PRECONDITION: FailedPreconditionError,
    grpc.StatusCode.DEADLINE_EXCEEDED: AdapterTimeoutError,
}


def from_rpc_error(err: grpc.RpcError) -> AdapterError:
    """Map a ``grpc.RpcError`` to the matching :class:`AdapterError`."""
    code = err.code() if callable(getattr(err, "code", None)) else None
    details = err.details() if callable(getattr(err, "details", None)) else str(err)
    cls = _BY_CODE.get(code, AdapterError)  # type: ignore[arg-type]
    name = code.name if code is not None else "UNKNOWN"
    return cls(f"{name}: {details}", code)
