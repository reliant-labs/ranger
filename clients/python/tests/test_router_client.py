import threading
import time

import grpc
import pytest

from fake_adapter import FakeAdapter, make_table
from ranger_adapter import (
    AdapterError,
    AdapterTimeoutError,
    AdapterUnavailableError,
    FailedPreconditionError,
    InvalidArgumentError,
    RouterClient,
    SliceKey,
    hashing,
)

END = 1 << 63


@pytest.fixture
def routed(adapter):
    adapter.set_table(make_table([(0, ["a", "b", "c"])]), generation=2)
    return adapter


def test_route_key_kinds_hash_identically(routed):
    with RouterClient(routed.target) as rc:
        want = hashing.slice_key("user:42")
        r_text = rc.route("user:42")
        r_raw = rc.route(b"user:42")
        r_sk = rc.route(SliceKey(want))
        assert r_text == r_raw == r_sk
        assert r_text.slice_key == want == 0x5C1FEA7DA8D2D1C2
        assert r_text.task_id == "a" and r_text.address == "a:8000"
        assert [x.task_id for x in r_text.replicas] == ["a", "b", "c"]
        assert r_text.generation == 2


def test_route_batch_in_order_and_chunked(routed):
    keys = [f"k{i}" for i in range(25_000)]
    with RouterClient(routed.target, timeout=30) as rc:
        routes = rc.route_batch(keys)
        assert len(routes) == len(keys)
        assert [r.slice_key for r in routes[:50]] == [hashing.slice_key(k) for k in keys[:50]]
        assert routed.calls["RouteBatch"] == 3
        assert rc.route_batch([]) == []


def test_status_and_wait_ready(adapter):
    with RouterClient(adapter.target) as rc:
        s = rc.status()
        assert not s.ready and s.picker == "rendezvous" and s.adapter_incarnation
        with pytest.raises(AdapterTimeoutError):
            rc.wait_ready(0.3)
        adapter.set_table(make_table([(0, ["a"])]))
        s = rc.wait_ready(5)
        assert s.ready and s.generation == 1 and s.job == "default/j"


def test_wait_ready_rides_out_an_adapter_that_is_not_up_yet(adapter):
    adapter.stop()
    with RouterClient(adapter.target) as rc:
        def later():
            time.sleep(0.4)
            adapter.start()
            adapter.set_table(make_table([(0, ["a"])]))

        t = threading.Thread(target=later)
        t.start()
        assert rc.wait_ready(10).ready
        t.join()


def test_wait_ready_blocks_server_side_until_first_assignment(adapter):
    threading.Timer(0.3, lambda: adapter.set_table(make_table([(0, ["a"])]))).start()
    with RouterClient(adapter.target) as rc:
        assert rc.status(wait_ready=True, timeout=5).ready


def test_error_mapping(adapter):
    with RouterClient(adapter.target) as rc:
        with pytest.raises(AdapterUnavailableError) as ei:
            rc.route("k")  # no assignment yet
        assert ei.value.code == grpc.StatusCode.UNAVAILABLE
        assert isinstance(ei.value.__cause__, grpc.RpcError)
        adapter.set_table(make_table([(0, ["a"])]))
        adapter.prehashed = True
        with pytest.raises(InvalidArgumentError) as ei:
            rc.route("text-key")  # raw/text keys on a PREHASHED job
        assert ei.value.code == grpc.StatusCode.INVALID_ARGUMENT
    assert issubclass(AdapterUnavailableError, AdapterError)


def test_unreachable_adapter_raises_unavailable(tmp_path):
    with RouterClient("unix:///tmp/ra-does-not-exist.sock", timeout=0.5) as rc:
        with pytest.raises(AdapterUnavailableError):
            rc.route("k")


def test_bad_key_types():
    rc = RouterClient("unix:///tmp/ra-none.sock")
    try:
        with pytest.raises(TypeError):
            rc.route(12345)  # type: ignore[arg-type]
    finally:
        rc.close()


def test_record_load_flushes_on_interval(routed):
    with RouterClient(routed.target) as rc:
        for i in range(10):
            rc.record_load(f"k{i}", 2.0)
        assert routed.wait_for(lambda: sum(map(len, routed.router_load)) == 10, timeout=3)
        sent = [s for batch in routed.router_load for s in batch]
        assert sent[0].key.text == "k0" and sent[0].cost == 2.0
        assert len(routed.router_load) <= 2  # batched, not one call per sample


def test_record_load_flushes_at_batch_size(routed):
    with RouterClient(routed.target) as rc:
        rc._load._interval = 30.0  # only the size trigger may fire
        for i in range(512):
            rc.record_load(SliceKey(i))
        assert routed.wait_for(lambda: len(routed.router_load) == 1, timeout=3)
        assert len(routed.router_load[0]) == 512
        assert routed.router_load[0][3].key.slice_key == 3


def test_record_load_explicit_flush_and_close_flushes(routed):
    rc = RouterClient(routed.target)
    rc._load._interval = 30.0
    rc.record_load(b"raw")
    rc.flush()
    assert sum(map(len, routed.router_load)) == 1
    assert routed.router_load[0][0].key.raw == b"raw"
    rc.record_load("last")
    rc.close()
    assert sum(map(len, routed.router_load)) == 2


def test_record_load_buffer_is_bounded_and_counts_drops(adapter):
    adapter.stop()
    rc = RouterClient(adapter.target, timeout=0.2)
    try:
        rc._load._capacity = 100
        rc._load._interval = 30.0
        rc._load._batch = 10**9
        for i in range(150):
            rc.record_load(f"k{i}")
        assert rc.load_dropped == 50
        assert rc._load.pending == 100
        with pytest.raises(AdapterUnavailableError):
            rc.flush()
        assert rc.load_failed == 100
    finally:
        rc.close()


def test_record_load_failed_precondition_without_report_load(routed):
    routed.report_load = False
    with RouterClient(routed.target) as rc:
        rc._load._interval = 30.0
        rc.record_load("k")
        with pytest.raises(FailedPreconditionError):
            rc.flush()


def test_record_load_background_failure_does_not_raise(routed):
    routed.report_load = False
    with RouterClient(routed.target) as rc:
        rc.record_load("k")
        deadline = time.monotonic() + 3
        while rc.load_failed == 0 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert rc.load_failed == 1


def test_close_is_idempotent_and_blocks_new_load(routed):
    rc = RouterClient(routed.target)
    rc.close()
    rc.close()
    with pytest.raises(AdapterError):
        rc.record_load("k")
