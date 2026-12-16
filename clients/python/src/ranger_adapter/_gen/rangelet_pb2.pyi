from google.protobuf import timestamp_pb2 as _timestamp_pb2
from . import types_pb2 as _types_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Iterable as _Iterable, Mapping as _Mapping, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class StartRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class StartResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class RangeletServiceGetStatusRequest(_message.Message):
    __slots__ = ("wait_ready",)
    WAIT_READY_FIELD_NUMBER: _ClassVar[int]
    wait_ready: bool
    def __init__(self, wait_ready: bool = ...) -> None: ...

class RangeletServiceGetStatusResponse(_message.Message):
    __slots__ = ("started", "registered", "ready", "draining", "superseded", "task_id", "address", "job", "job_id", "generation", "leased", "prehashed", "lease_expiry", "owned_fraction", "misrouted", "adapter_incarnation")
    STARTED_FIELD_NUMBER: _ClassVar[int]
    REGISTERED_FIELD_NUMBER: _ClassVar[int]
    READY_FIELD_NUMBER: _ClassVar[int]
    DRAINING_FIELD_NUMBER: _ClassVar[int]
    SUPERSEDED_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    JOB_FIELD_NUMBER: _ClassVar[int]
    JOB_ID_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    LEASED_FIELD_NUMBER: _ClassVar[int]
    PREHASHED_FIELD_NUMBER: _ClassVar[int]
    LEASE_EXPIRY_FIELD_NUMBER: _ClassVar[int]
    OWNED_FRACTION_FIELD_NUMBER: _ClassVar[int]
    MISROUTED_FIELD_NUMBER: _ClassVar[int]
    ADAPTER_INCARNATION_FIELD_NUMBER: _ClassVar[int]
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
    lease_expiry: _timestamp_pb2.Timestamp
    owned_fraction: float
    misrouted: int
    adapter_incarnation: str
    def __init__(self, started: bool = ..., registered: bool = ..., ready: bool = ..., draining: bool = ..., superseded: bool = ..., task_id: _Optional[str] = ..., address: _Optional[str] = ..., job: _Optional[str] = ..., job_id: _Optional[str] = ..., generation: _Optional[int] = ..., leased: bool = ..., prehashed: bool = ..., lease_expiry: _Optional[_Union[_timestamp_pb2.Timestamp, _Mapping]] = ..., owned_fraction: _Optional[float] = ..., misrouted: _Optional[int] = ..., adapter_incarnation: _Optional[str] = ...) -> None: ...

class OwnsRequest(_message.Message):
    __slots__ = ("keys",)
    KEYS_FIELD_NUMBER: _ClassVar[int]
    keys: _containers.RepeatedCompositeFieldContainer[_types_pb2.Key]
    def __init__(self, keys: _Optional[_Iterable[_Union[_types_pb2.Key, _Mapping]]] = ...) -> None: ...

class OwnsResponse(_message.Message):
    __slots__ = ("owned", "generation")
    OWNED_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    owned: _containers.RepeatedScalarFieldContainer[bool]
    generation: int
    def __init__(self, owned: _Optional[_Iterable[bool]] = ..., generation: _Optional[int] = ...) -> None: ...

class AcquireHandleRequest(_message.Message):
    __slots__ = ("key", "wait")
    KEY_FIELD_NUMBER: _ClassVar[int]
    WAIT_FIELD_NUMBER: _ClassVar[int]
    key: _types_pb2.Key
    wait: bool
    def __init__(self, key: _Optional[_Union[_types_pb2.Key, _Mapping]] = ..., wait: bool = ...) -> None: ...

class AcquireHandleResponse(_message.Message):
    __slots__ = ("owned", "handle_id", "slice_key", "generation", "token", "expires_at")
    OWNED_FIELD_NUMBER: _ClassVar[int]
    HANDLE_ID_FIELD_NUMBER: _ClassVar[int]
    SLICE_KEY_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_FIELD_NUMBER: _ClassVar[int]
    owned: bool
    handle_id: int
    slice_key: int
    generation: int
    token: FencingToken
    expires_at: _timestamp_pb2.Timestamp
    def __init__(self, owned: bool = ..., handle_id: _Optional[int] = ..., slice_key: _Optional[int] = ..., generation: _Optional[int] = ..., token: _Optional[_Union[FencingToken, _Mapping]] = ..., expires_at: _Optional[_Union[_timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class FencingToken(_message.Message):
    __slots__ = ("job_id", "generation")
    JOB_ID_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    job_id: str
    generation: int
    def __init__(self, job_id: _Optional[str] = ..., generation: _Optional[int] = ...) -> None: ...

class CheckHandleRequest(_message.Message):
    __slots__ = ("handle_id", "release")
    HANDLE_ID_FIELD_NUMBER: _ClassVar[int]
    RELEASE_FIELD_NUMBER: _ClassVar[int]
    handle_id: int
    release: bool
    def __init__(self, handle_id: _Optional[int] = ..., release: bool = ...) -> None: ...

class CheckHandleResponse(_message.Message):
    __slots__ = ("continuous", "known")
    CONTINUOUS_FIELD_NUMBER: _ClassVar[int]
    KNOWN_FIELD_NUMBER: _ClassVar[int]
    continuous: bool
    known: bool
    def __init__(self, continuous: bool = ..., known: bool = ...) -> None: ...

class ReleaseHandlesRequest(_message.Message):
    __slots__ = ("handle_ids",)
    HANDLE_IDS_FIELD_NUMBER: _ClassVar[int]
    handle_ids: _containers.RepeatedScalarFieldContainer[int]
    def __init__(self, handle_ids: _Optional[_Iterable[int]] = ...) -> None: ...

class ReleaseHandlesResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class OwnedRangesRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class OwnedRangesResponse(_message.Message):
    __slots__ = ("ranges", "generation")
    RANGES_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    ranges: _containers.RepeatedCompositeFieldContainer[_types_pb2.KeyRange]
    generation: int
    def __init__(self, ranges: _Optional[_Iterable[_Union[_types_pb2.KeyRange, _Mapping]]] = ..., generation: _Optional[int] = ...) -> None: ...

class WatchOwnershipRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class WatchOwnershipResponse(_message.Message):
    __slots__ = ("acquired", "released", "generation", "initial")
    ACQUIRED_FIELD_NUMBER: _ClassVar[int]
    RELEASED_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    INITIAL_FIELD_NUMBER: _ClassVar[int]
    acquired: _containers.RepeatedCompositeFieldContainer[_types_pb2.KeyRange]
    released: _containers.RepeatedCompositeFieldContainer[_types_pb2.KeyRange]
    generation: int
    initial: bool
    def __init__(self, acquired: _Optional[_Iterable[_Union[_types_pb2.KeyRange, _Mapping]]] = ..., released: _Optional[_Iterable[_Union[_types_pb2.KeyRange, _Mapping]]] = ..., generation: _Optional[int] = ..., initial: bool = ...) -> None: ...

class RangeletServiceRecordLoadRequest(_message.Message):
    __slots__ = ("samples",)
    SAMPLES_FIELD_NUMBER: _ClassVar[int]
    samples: _containers.RepeatedCompositeFieldContainer[_types_pb2.LoadSample]
    def __init__(self, samples: _Optional[_Iterable[_Union[_types_pb2.LoadSample, _Mapping]]] = ...) -> None: ...

class RangeletServiceRecordLoadResponse(_message.Message):
    __slots__ = ("accepted",)
    ACCEPTED_FIELD_NUMBER: _ClassVar[int]
    accepted: int
    def __init__(self, accepted: _Optional[int] = ...) -> None: ...

class DrainRequest(_message.Message):
    __slots__ = ("wait",)
    WAIT_FIELD_NUMBER: _ClassVar[int]
    wait: bool
    def __init__(self, wait: bool = ...) -> None: ...

class DrainResponse(_message.Message):
    __slots__ = ("released",)
    RELEASED_FIELD_NUMBER: _ClassVar[int]
    released: bool
    def __init__(self, released: bool = ...) -> None: ...
