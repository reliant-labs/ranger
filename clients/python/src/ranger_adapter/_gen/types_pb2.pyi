from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Mapping as _Mapping, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class ReplicaState(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    REPLICA_STATE_UNSPECIFIED: _ClassVar[ReplicaState]
    REPLICA_STATE_ACTIVE: _ClassVar[ReplicaState]
    REPLICA_STATE_PENDING: _ClassVar[ReplicaState]
    REPLICA_STATE_REVOKING: _ClassVar[ReplicaState]
REPLICA_STATE_UNSPECIFIED: ReplicaState
REPLICA_STATE_ACTIVE: ReplicaState
REPLICA_STATE_PENDING: ReplicaState
REPLICA_STATE_REVOKING: ReplicaState

class Key(_message.Message):
    __slots__ = ("raw", "text", "slice_key")
    RAW_FIELD_NUMBER: _ClassVar[int]
    TEXT_FIELD_NUMBER: _ClassVar[int]
    SLICE_KEY_FIELD_NUMBER: _ClassVar[int]
    raw: bytes
    text: str
    slice_key: int
    def __init__(self, raw: _Optional[bytes] = ..., text: _Optional[str] = ..., slice_key: _Optional[int] = ...) -> None: ...

class Replica(_message.Message):
    __slots__ = ("task_id", "address", "zone", "since", "state")
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    ZONE_FIELD_NUMBER: _ClassVar[int]
    SINCE_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    task_id: str
    address: str
    zone: str
    since: int
    state: ReplicaState
    def __init__(self, task_id: _Optional[str] = ..., address: _Optional[str] = ..., zone: _Optional[str] = ..., since: _Optional[int] = ..., state: _Optional[_Union[ReplicaState, str]] = ...) -> None: ...

class KeyRange(_message.Message):
    __slots__ = ("start", "end")
    START_FIELD_NUMBER: _ClassVar[int]
    END_FIELD_NUMBER: _ClassVar[int]
    start: int
    end: int
    def __init__(self, start: _Optional[int] = ..., end: _Optional[int] = ...) -> None: ...

class LoadSample(_message.Message):
    __slots__ = ("key", "cost")
    KEY_FIELD_NUMBER: _ClassVar[int]
    COST_FIELD_NUMBER: _ClassVar[int]
    key: Key
    cost: float
    def __init__(self, key: _Optional[_Union[Key, _Mapping]] = ..., cost: _Optional[float] = ...) -> None: ...
