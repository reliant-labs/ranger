from . import types_pb2 as _types_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Iterable as _Iterable, Mapping as _Mapping, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class RouteRequest(_message.Message):
    __slots__ = ("key",)
    KEY_FIELD_NUMBER: _ClassVar[int]
    key: _types_pb2.Key
    def __init__(self, key: _Optional[_Union[_types_pb2.Key, _Mapping]] = ...) -> None: ...

class Route(_message.Message):
    __slots__ = ("slice_key", "task_id", "address", "replicas", "generation")
    SLICE_KEY_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    REPLICAS_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    slice_key: int
    task_id: str
    address: str
    replicas: _containers.RepeatedCompositeFieldContainer[_types_pb2.Replica]
    generation: int
    def __init__(self, slice_key: _Optional[int] = ..., task_id: _Optional[str] = ..., address: _Optional[str] = ..., replicas: _Optional[_Iterable[_Union[_types_pb2.Replica, _Mapping]]] = ..., generation: _Optional[int] = ...) -> None: ...

class RouteResponse(_message.Message):
    __slots__ = ("route",)
    ROUTE_FIELD_NUMBER: _ClassVar[int]
    route: Route
    def __init__(self, route: _Optional[_Union[Route, _Mapping]] = ...) -> None: ...

class RouteBatchRequest(_message.Message):
    __slots__ = ("keys",)
    KEYS_FIELD_NUMBER: _ClassVar[int]
    keys: _containers.RepeatedCompositeFieldContainer[_types_pb2.Key]
    def __init__(self, keys: _Optional[_Iterable[_Union[_types_pb2.Key, _Mapping]]] = ...) -> None: ...

class RouteBatchResponse(_message.Message):
    __slots__ = ("routes",)
    ROUTES_FIELD_NUMBER: _ClassVar[int]
    routes: _containers.RepeatedCompositeFieldContainer[Route]
    def __init__(self, routes: _Optional[_Iterable[_Union[Route, _Mapping]]] = ...) -> None: ...

class WatchAssignmentRequest(_message.Message):
    __slots__ = ("known_job_id", "known_generation", "summary_only")
    KNOWN_JOB_ID_FIELD_NUMBER: _ClassVar[int]
    KNOWN_GENERATION_FIELD_NUMBER: _ClassVar[int]
    SUMMARY_ONLY_FIELD_NUMBER: _ClassVar[int]
    known_job_id: str
    known_generation: int
    summary_only: bool
    def __init__(self, known_job_id: _Optional[str] = ..., known_generation: _Optional[int] = ..., summary_only: bool = ...) -> None: ...

class WatchAssignmentResponse(_message.Message):
    __slots__ = ("job_id", "generation", "leased", "table", "prehashed")
    JOB_ID_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    LEASED_FIELD_NUMBER: _ClassVar[int]
    TABLE_FIELD_NUMBER: _ClassVar[int]
    PREHASHED_FIELD_NUMBER: _ClassVar[int]
    job_id: str
    generation: int
    leased: bool
    table: RoutingTable
    prehashed: bool
    def __init__(self, job_id: _Optional[str] = ..., generation: _Optional[int] = ..., leased: bool = ..., table: _Optional[_Union[RoutingTable, _Mapping]] = ..., prehashed: bool = ...) -> None: ...

class RoutingTable(_message.Message):
    __slots__ = ("starts", "replica_offsets", "replica_tasks", "range_states", "tasks", "replica_since", "min_replicas")
    STARTS_FIELD_NUMBER: _ClassVar[int]
    REPLICA_OFFSETS_FIELD_NUMBER: _ClassVar[int]
    REPLICA_TASKS_FIELD_NUMBER: _ClassVar[int]
    RANGE_STATES_FIELD_NUMBER: _ClassVar[int]
    TASKS_FIELD_NUMBER: _ClassVar[int]
    REPLICA_SINCE_FIELD_NUMBER: _ClassVar[int]
    MIN_REPLICAS_FIELD_NUMBER: _ClassVar[int]
    starts: _containers.RepeatedScalarFieldContainer[int]
    replica_offsets: _containers.RepeatedScalarFieldContainer[int]
    replica_tasks: _containers.RepeatedScalarFieldContainer[int]
    range_states: _containers.RepeatedScalarFieldContainer[_types_pb2.ReplicaState]
    tasks: _containers.RepeatedCompositeFieldContainer[Task]
    replica_since: _containers.RepeatedScalarFieldContainer[int]
    min_replicas: int
    def __init__(self, starts: _Optional[_Iterable[int]] = ..., replica_offsets: _Optional[_Iterable[int]] = ..., replica_tasks: _Optional[_Iterable[int]] = ..., range_states: _Optional[_Iterable[_Union[_types_pb2.ReplicaState, str]]] = ..., tasks: _Optional[_Iterable[_Union[Task, _Mapping]]] = ..., replica_since: _Optional[_Iterable[int]] = ..., min_replicas: _Optional[int] = ...) -> None: ...

class Task(_message.Message):
    __slots__ = ("task_id", "address", "zone")
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    ZONE_FIELD_NUMBER: _ClassVar[int]
    task_id: str
    address: str
    zone: str
    def __init__(self, task_id: _Optional[str] = ..., address: _Optional[str] = ..., zone: _Optional[str] = ...) -> None: ...

class RouterServiceRecordLoadRequest(_message.Message):
    __slots__ = ("samples",)
    SAMPLES_FIELD_NUMBER: _ClassVar[int]
    samples: _containers.RepeatedCompositeFieldContainer[_types_pb2.LoadSample]
    def __init__(self, samples: _Optional[_Iterable[_Union[_types_pb2.LoadSample, _Mapping]]] = ...) -> None: ...

class RouterServiceRecordLoadResponse(_message.Message):
    __slots__ = ("accepted",)
    ACCEPTED_FIELD_NUMBER: _ClassVar[int]
    accepted: int
    def __init__(self, accepted: _Optional[int] = ...) -> None: ...

class RouterServiceGetStatusRequest(_message.Message):
    __slots__ = ("wait_ready",)
    WAIT_READY_FIELD_NUMBER: _ClassVar[int]
    wait_ready: bool
    def __init__(self, wait_ready: bool = ...) -> None: ...

class RouterServiceGetStatusResponse(_message.Message):
    __slots__ = ("ready", "job", "job_id", "generation", "leased", "prehashed", "reporting_load", "picker", "adapter_incarnation", "hot_picker")
    READY_FIELD_NUMBER: _ClassVar[int]
    JOB_FIELD_NUMBER: _ClassVar[int]
    JOB_ID_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    LEASED_FIELD_NUMBER: _ClassVar[int]
    PREHASHED_FIELD_NUMBER: _ClassVar[int]
    REPORTING_LOAD_FIELD_NUMBER: _ClassVar[int]
    PICKER_FIELD_NUMBER: _ClassVar[int]
    ADAPTER_INCARNATION_FIELD_NUMBER: _ClassVar[int]
    HOT_PICKER_FIELD_NUMBER: _ClassVar[int]
    ready: bool
    job: str
    job_id: str
    generation: int
    leased: bool
    prehashed: bool
    reporting_load: bool
    picker: str
    adapter_incarnation: str
    hot_picker: str
    def __init__(self, ready: bool = ..., job: _Optional[str] = ..., job_id: _Optional[str] = ..., generation: _Optional[int] = ..., leased: bool = ..., prehashed: bool = ..., reporting_load: bool = ..., picker: _Optional[str] = ..., adapter_incarnation: _Optional[str] = ..., hot_picker: _Optional[str] = ...) -> None: ...
