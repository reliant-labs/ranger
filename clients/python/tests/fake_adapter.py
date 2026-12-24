"""An in-process fake of `ranger adapter`: both services over a unix socket.

Simple in-memory semantics, enough to exercise the clients: routing by the
documented rule, table and ownership streams, handles, load, drain, and a
`restart()` that behaves like a new adapter process (new incarnation, Start and
handles forgotten, streams cut).
"""

from __future__ import annotations

import os
import queue
import shutil
import tempfile
import threading
import uuid
from concurrent import futures
from typing import Dict, List, Optional, Tuple

import grpc
from google.protobuf import timestamp_pb2

from ranger_adapter import hashing
from ranger_adapter._gen import (
    rangelet_pb2,
    rangelet_pb2_grpc,
    router_pb2,
    router_pb2_grpc,
    types_pb2,
)

END = 1 << 63


def make_table(
    ranges: List[Tuple[int, List[str]]],
    state: int = types_pb2.REPLICA_STATE_ACTIVE,
    addresses: Optional[Dict[str, str]] = None,
    since: int = 1,
) -> "router_pb2.RoutingTable":
    """Build a RoutingTable from [(start, [task ids...])]; every range in ``state``, every replica ``since`` it."""
    t = router_pb2.RoutingTable()
    index: Dict[str, int] = {}
    offsets = [0]
    for start, tasks in ranges:
        t.starts.append(start)
        for task in tasks:
            if task not in index:
                index[task] = len(t.tasks)
                t.tasks.add(task_id=task, address=(addresses or {}).get(task, f"{task}:8000"))
            t.replica_tasks.append(index[task])
            t.replica_since.append(since + len(t.replica_since))
        offsets.append(len(t.replica_tasks))
        t.range_states.append(state)
    t.replica_offsets.extend(offsets)
    return t


class _Router(router_pb2_grpc.RouterServiceServicer):
    def __init__(self, fake: "FakeAdapter") -> None:
        self.f = fake

    def _route(self, key: "types_pb2.Key", context) -> "router_pb2.Route":
        f = self.f
        with f.lock:
            table, gen = f.table, f.generation
        if table is None:
            context.abort(grpc.StatusCode.UNAVAILABLE, "no assignment yet")
        sk = f.slice_key_of(key, context)
        import bisect

        i = bisect.bisect_right(list(table.starts), sk) - 1
        idxs = list(table.replica_tasks[table.replica_offsets[i] : table.replica_offsets[i + 1]])
        ids = [table.tasks[j].task_id for j in idxs]
        chosen = hashing.pick(sk, ids)
        r = router_pb2.Route(slice_key=sk, generation=gen)
        for pos in range(table.replica_offsets[i], table.replica_offsets[i + 1]):
            tk = table.tasks[table.replica_tasks[pos]]
            r.replicas.add(task_id=tk.task_id, address=tk.address, zone=tk.zone,
                           since=table.replica_since[pos], state=table.range_states[i])
            if tk.task_id == chosen:
                r.task_id, r.address = tk.task_id, tk.address
        return r

    def Route(self, request, context):
        self.f.count("Route")
        return router_pb2.RouteResponse(route=self._route(request.key, context))

    def RouteBatch(self, request, context):
        self.f.count("RouteBatch")
        if len(request.keys) > 10_000:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "batch too large")
        return router_pb2.RouteBatchResponse(routes=[self._route(k, context) for k in request.keys])

    def WatchAssignment(self, request, context):
        f = self.f
        q: "queue.Queue" = queue.Queue()
        with f.lock:
            f.table_watchers.append(q)
            f.watch_requests.append((request.known_job_id, request.known_generation))
            if f.table is not None:
                q.put(f.assignment_message())
        try:
            while context.is_active() and not f.stopped.is_set():
                try:
                    msg = q.get(timeout=0.05)
                except queue.Empty:
                    continue
                if msg is None:
                    return
                yield msg
        finally:
            with f.lock:
                if q in f.table_watchers:
                    f.table_watchers.remove(q)

    def RecordLoad(self, request, context):
        f = self.f
        if not f.report_load:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, "--report-load is off")
        with f.lock:
            f.router_load.append([s for s in request.samples])
        return router_pb2.RouterServiceRecordLoadResponse(accepted=len(request.samples))

    def GetStatus(self, request, context):
        f = self.f
        if request.wait_ready:
            f.wait_for_table(context)
        with f.lock:
            return router_pb2.RouterServiceGetStatusResponse(
                ready=f.table is not None, job="default/j", job_id=f.job_id,
                generation=f.generation, prehashed=f.prehashed, reporting_load=f.report_load,
                picker="rendezvous", adapter_incarnation=f.incarnation,
            )


class _Rangelet(rangelet_pb2_grpc.RangeletServiceServicer):
    def __init__(self, fake: "FakeAdapter") -> None:
        self.f = fake

    def Start(self, request, context):
        with self.f.lock:
            self.f.started = True
            self.f.start_calls += 1
        return rangelet_pb2.StartResponse()

    def GetStatus(self, request, context):
        f = self.f
        if request.wait_ready:
            f.wait_for_table(context)
        with f.lock:
            return rangelet_pb2.RangeletServiceGetStatusResponse(
                started=f.started, registered=f.started, ready=f.table is not None,
                draining=f.draining, task_id="me", address="me:8000", job="default/j",
                job_id=f.job_id, generation=f.generation, prehashed=f.prehashed,
                owned_fraction=sum(e - s for s, e in f.owned) / END,
                adapter_incarnation=f.incarnation,
            )

    def Owns(self, request, context):
        f = self.f
        if len(request.keys) > 10_000:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "batch too large")
        sks = [f.slice_key_of(k, context) for k in request.keys]
        with f.lock:
            return rangelet_pb2.OwnsResponse(
                owned=[f.owns_locked(sk) for sk in sks], generation=f.generation
            )

    def AcquireHandle(self, request, context):
        f = self.f
        sk = f.slice_key_of(request.key, context)
        with f.lock:
            if not f.owns_locked(sk):
                return rangelet_pb2.AcquireHandleResponse(owned=False, slice_key=sk, generation=f.generation)
            hid = f.next_handle
            f.next_handle += 1
            f.handles[hid] = sk
            exp = timestamp_pb2.Timestamp()
            exp.GetCurrentTime()
            return rangelet_pb2.AcquireHandleResponse(
                owned=True, handle_id=hid, slice_key=sk, generation=f.generation,
                token=rangelet_pb2.FencingToken(job_id=f.job_id, generation=f.generation),
                expires_at=exp,
            )

    def CheckHandle(self, request, context):
        f = self.f
        with f.lock:
            sk = f.handles.get(request.handle_id)
            known = sk is not None
            cont = known and f.owns_locked(sk)
            if known and request.release:
                del f.handles[request.handle_id]
            f.checks.append((request.handle_id, request.release))
        return rangelet_pb2.CheckHandleResponse(continuous=cont, known=known)

    def ReleaseHandles(self, request, context):
        with self.f.lock:
            for h in request.handle_ids:
                self.f.handles.pop(h, None)
            self.f.released.extend(request.handle_ids)
        return rangelet_pb2.ReleaseHandlesResponse()

    def OwnedRanges(self, request, context):
        with self.f.lock:
            return rangelet_pb2.OwnedRangesResponse(
                ranges=[types_pb2.KeyRange(start=s, end=e) for s, e in self.f.owned],
                generation=self.f.generation,
            )

    def WatchOwnership(self, request, context):
        f = self.f
        q: "queue.Queue" = queue.Queue()
        with f.lock:
            if f.own_watch_failures > 0:  # an adapter that has not read its job yet
                f.own_watch_failures -= 1
                context.abort(grpc.StatusCode.UNAVAILABLE, "adapter starting: the job has not been read yet")
            f.own_watchers.append(q)
            q.put(rangelet_pb2.WatchOwnershipResponse(
                acquired=[types_pb2.KeyRange(start=s, end=e) for s, e in f.owned],
                generation=f.generation, initial=True))
        try:
            while context.is_active() and not f.stopped.is_set():
                try:
                    msg = q.get(timeout=0.05)
                except queue.Empty:
                    continue
                if msg is None:
                    return
                yield msg
        finally:
            with f.lock:
                if q in f.own_watchers:
                    f.own_watchers.remove(q)

    def RecordLoad(self, request, context):
        with self.f.lock:
            self.f.rangelet_load.append([s for s in request.samples])
        return rangelet_pb2.RangeletServiceRecordLoadResponse(accepted=len(request.samples))

    def Drain(self, request, context):
        f = self.f
        with f.lock:
            f.draining = True
            f.drain_calls.append(request.wait)
        if request.wait and not f.drained.wait(timeout=context.time_remaining() or 5):
            context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "still owns ranges")
        with f.lock:
            return rangelet_pb2.DrainResponse(released=not f.owned)


class FakeAdapter:
    def __init__(self) -> None:
        self.dir = tempfile.mkdtemp(dir="/tmp", prefix="ra")
        self.path = os.path.join(self.dir, "a.sock")
        self.target = f"unix://{self.path}"
        self.lock = threading.RLock()
        self.server: Optional[grpc.Server] = None
        self.stopped = threading.Event()
        self.report_load = True
        self.prehashed = False
        self.job_id = "job-1"
        self.generation = 0
        self.table: Optional["router_pb2.RoutingTable"] = None
        self.table_event = threading.Event()
        self.owned: List[Tuple[int, int]] = []
        self.handles: Dict[int, int] = {}
        self.next_handle = 100
        self.calls: Dict[str, int] = {}
        self.router_load: List[list] = []
        self.rangelet_load: List[list] = []
        self.watch_requests: List[Tuple[str, int]] = []
        self.checks: List[Tuple[int, bool]] = []
        self.released: List[int] = []
        self.drain_calls: List[bool] = []
        self.drained = threading.Event()
        self.table_watchers: List[queue.Queue] = []
        self.own_watchers: List[queue.Queue] = []
        self.own_watch_failures = 0  # WatchOwnership calls still to refuse
        self._reset_process()

    def _reset_process(self) -> None:
        self.incarnation = uuid.uuid4().hex
        self.started = False
        self.draining = False
        self.start_calls = 0
        self.handles = {}

    def count(self, name: str) -> None:
        with self.lock:
            self.calls[name] = self.calls.get(name, 0) + 1

    def slice_key_of(self, key, context) -> int:
        which = key.WhichOneof("value")
        if which == "slice_key":
            if key.slice_key >= END:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "slice_key out of range")
            return key.slice_key
        if self.prehashed:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "job is PREHASHED")
        if which == "raw":
            return hashing.slice_key(key.raw)
        if which == "text":
            return hashing.slice_key(key.text)
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, "empty key")

    def owns_locked(self, sk: int) -> bool:
        return any(s <= sk < e for s, e in self.owned)

    def wait_for_table(self, context) -> None:
        while not self.table_event.wait(0.02):
            if not context.is_active() or (context.time_remaining() or 1) <= 0.05:
                context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "no assignment yet")

    def assignment_message(self) -> "router_pb2.WatchAssignmentResponse":
        return router_pb2.WatchAssignmentResponse(
            job_id=self.job_id, generation=self.generation, table=self.table,
            prehashed=self.prehashed,
        )

    # ---- controls used by tests

    def set_table(self, table: "router_pb2.RoutingTable", generation: Optional[int] = None) -> None:
        with self.lock:
            self.generation = generation if generation is not None else self.generation + 1
            self.table = table
            self.table_event.set()
            msg = self.assignment_message()
            for q in self.table_watchers:
                q.put(msg)

    def set_owned(self, ranges: List[Tuple[int, int]]) -> None:
        """Change what this task owns; streams the net difference."""
        with self.lock:
            from ranger_adapter.rangelet import _normalize, _subtract
            from ranger_adapter.types import KeyRange

            old = _normalize([KeyRange(*r) for r in self.owned])
            new = _normalize([KeyRange(*r) for r in ranges])
            self.owned = [tuple(r) for r in new]
            self.generation += 1
            acq, rel = _subtract(new, old), _subtract(old, new)
            msg = rangelet_pb2.WatchOwnershipResponse(
                acquired=[types_pb2.KeyRange(start=s, end=e) for s, e in acq],
                released=[types_pb2.KeyRange(start=s, end=e) for s, e in rel],
                generation=self.generation,
            )
            for q in self.own_watchers:
                q.put(msg)
            if not self.owned:
                self.drained.set()

    def cut_streams(self) -> None:
        with self.lock:
            for q in self.table_watchers + self.own_watchers:
                q.put(None)

    def wait_for(self, predicate, timeout: float = 5.0) -> bool:
        end = threading.Event()
        import time

        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.lock:
                if predicate():
                    return True
            end.wait(0.01)
        return False

    # ---- lifecycle

    def start(self) -> "FakeAdapter":
        self.stopped.clear()
        self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=24))
        router_pb2_grpc.add_RouterServiceServicer_to_server(_Router(self), self.server)
        rangelet_pb2_grpc.add_RangeletServiceServicer_to_server(_Rangelet(self), self.server)
        if os.path.exists(self.path):
            os.unlink(self.path)
        self.server.add_insecure_port(self.target)
        self.server.start()
        return self

    def stop(self) -> None:
        self.stopped.set()
        if self.server is not None:
            self.server.stop(0.2).wait(2)
            self.server = None

    def restart(self, forget: bool = True) -> None:
        """Like a new adapter process: new incarnation, Start and handles forgotten."""
        self.stop()
        with self.lock:
            self.table_watchers.clear()
            self.own_watchers.clear()
            if forget:
                self._reset_process()
        self.start()

    def close(self) -> None:
        self.stop()
        shutil.rmtree(self.dir, ignore_errors=True)
