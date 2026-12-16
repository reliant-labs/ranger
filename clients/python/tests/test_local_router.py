import bisect
import random
import time

import pytest

from fake_adapter import END, make_table
from ranger_adapter import (
    AdapterTimeoutError,
    AdapterUnavailableError,
    InvalidArgumentError,
    LocalRouter,
    RouterClient,
    RoutingTable,
    SliceKey,
    hashing,
)
from ranger_adapter._gen import router_pb2, types_pb2

PENDING = types_pb2.REPLICA_STATE_PENDING


def wait_until(pred, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.01)
    return pred()


def table_of(msg, gen=7):
    return RoutingTable("job-1", gen, False, msg)


def test_single_range_single_replica():
    t = table_of(make_table([(0, ["a"])]))
    r = t.route(hashing.slice_key("user:42"))
    assert (r.task_id, r.address, r.generation) == ("a", "a:8000", 7)
    assert [x.task_id for x in r.replicas] == ["a"]
    assert r.slice_key == 0x5C1FEA7DA8D2D1C2


def test_multi_range_boundaries_and_last_range_to_end():
    mid = 1 << 62
    t = table_of(make_table([(0, ["a"]), (1000, ["b"]), (mid, ["c"])]))
    assert t.route(0).task_id == "a"
    assert t.route(999).task_id == "a"
    assert t.route(1000).task_id == "b"
    assert t.route(mid - 1).task_id == "b"
    assert t.route(mid).task_id == "c"
    assert t.route(END - 1).task_id == "c"


def test_rendezvous_over_replicas_matches_spec_vectors():
    t = table_of(make_table([(0, ["a", "b", "c"])]))
    sk = hashing.slice_key("user:42")
    r = t.route(sk)
    assert r.task_id == "a"  # 0xa2c2.. > 0x5d47.. > 0x347b..
    assert [x.task_id for x in r.replicas] == ["a", "b", "c"]  # assignment order
    # Dropping the winner moves the key to the next best, and only that key.
    t2 = table_of(make_table([(0, ["b", "c"])]))
    assert t2.route(sk).task_id == "c"


def test_rendezvous_agrees_with_pick_for_random_keys():
    rng = random.Random(1)
    ranges = [(0, ["a", "b"]), (1 << 60, ["c", "d", "e"]), (1 << 62, ["f"])]
    t = table_of(make_table(ranges))
    starts = [s for s, _ in ranges]
    for _ in range(500):
        sk = rng.randrange(END)
        _, ids = ranges[bisect.bisect_right(starts, sk) - 1]
        assert t.route(sk).task_id == hashing.pick(sk, ids)


def test_random_picker_uses_every_replica():
    t = table_of(make_table([(0, ["a", "b", "c"])]))
    seen = {t.route(5, picker="random").task_id for _ in range(200)}
    assert seen == {"a", "b", "c"}


def test_pending_ranges_route_to_pending_replicas_and_report_state():
    t = table_of(make_table([(0, ["a"]), (1 << 40, ["b", "c"])], state=PENDING))
    r = t.route(1 << 41)
    assert r.task_id in ("b", "c")
    assert {x.state for x in r.replicas} == {PENDING}


def test_replica_since_state_and_zone_reach_the_route():
    msg = make_table([(0, ["a", "b"])], state=PENDING, since=40)
    msg.tasks[1].zone = "z1"
    r = table_of(msg).route(5)
    assert [(x.task_id, x.since, x.state, x.zone) for x in r.replicas] == [
        ("a", 40, PENDING, ""), ("b", 41, PENDING, "z1")]


def test_missing_replica_since_defaults_to_zero():
    msg = make_table([(0, ["a"])])
    del msg.replica_since[:]
    assert table_of(msg).route(5).replicas[0].since == 0
    msg = make_table([(0, ["a", "b"])])
    del msg.replica_since[1:]
    with pytest.raises(ValueError):
        table_of(msg)


def test_local_route_equals_adapter_route(adapter):
    adapter.set_table(make_table([(0, ["a", "b"]), (1 << 62, ["c"])], state=PENDING, since=7), generation=4)
    with LocalRouter(adapter.target) as lr, RouterClient(adapter.target) as rc:
        lr.wait_ready(5)
        for k in ["user:42", "x", b"\x00raw", SliceKey(1 << 62), SliceKey(3)]:
            assert lr.route(k) == rc.route(k)


def test_malformed_tables_are_rejected():
    ok = make_table([(0, ["a"]), (10, ["b"])])
    bad = router_pb2.RoutingTable()
    bad.CopyFrom(ok)
    bad.starts[0] = 1
    with pytest.raises(ValueError):
        table_of(bad)
    bad.CopyFrom(ok)
    bad.starts[1] = 0
    with pytest.raises(ValueError):
        table_of(bad)
    bad.CopyFrom(ok)
    bad.replica_tasks[0] = 9
    with pytest.raises(ValueError):
        table_of(bad)
    bad.CopyFrom(ok)
    del bad.replica_offsets[-1]
    with pytest.raises(ValueError):
        table_of(bad)
    bad.CopyFrom(ok)
    bad.replica_offsets[1] = 0  # a range without a replica
    with pytest.raises(ValueError):
        table_of(bad)


def test_local_router_follows_stream_and_agrees_with_route(adapter):
    adapter.set_table(make_table([(0, ["a", "b"]), (1 << 62, ["c"])]), generation=3)
    seen = []
    with LocalRouter(adapter.target, on_change=seen.append) as lr, RouterClient(adapter.target) as rc:
        lr.wait_ready(5)
        assert lr.ready and lr.generation == 3 and lr.job_id == "job-1"
        keys = [f"key-{i}" for i in range(200)] + [b"raw\x00bytes", SliceKey(5), SliceKey(END - 1)]
        local = lr.route_batch(keys)
        remote = rc.route_batch(keys)
        assert [r.task_id for r in local] == [r.task_id for r in remote]
        assert [r.slice_key for r in local] == [r.slice_key for r in remote]
        assert [r.address for r in local] == [r.address for r in remote]
        assert lr.route("user:42") == lr.route_batch(["user:42"])[0]
        assert adapter.calls.get("Route", 0) == 0  # no per-key RPC

        adapter.set_table(make_table([(0, ["z"])]), generation=4)
        assert wait_until(lambda: lr.generation == 4)
        assert lr.route("anything").task_id == "z"
        assert seen == [3, 4]


def test_local_router_fails_static_and_resumes_with_known_generation(adapter):
    adapter.set_table(make_table([(0, ["a"])]), generation=5)
    with LocalRouter(adapter.target) as lr:
        lr.wait_ready(5)
        adapter.stop()
        # The stream is gone; routing keeps answering from the last table.
        assert lr.route("k").task_id == "a"
        assert lr.generation == 5
        adapter.start()
        assert adapter.wait_for(lambda: ("job-1", 5) in adapter.watch_requests, timeout=10)
        adapter.set_table(make_table([(0, ["b"])]), generation=6)
        assert wait_until(lambda: lr.generation == 6)
        assert lr.route("k").task_id == "b"


def test_local_router_before_first_table_is_unavailable(adapter):
    with LocalRouter(adapter.target) as lr:
        with pytest.raises(AdapterUnavailableError):
            lr.route("k")
        with pytest.raises(AdapterTimeoutError):
            lr.wait_ready(0.1)


def test_local_router_ignores_older_generations_of_the_same_job(adapter):
    adapter.set_table(make_table([(0, ["a"])]), generation=9)
    with LocalRouter(adapter.target) as lr:
        lr.wait_ready(5)
        adapter.set_table(make_table([(0, ["old"])]), generation=8)
        time.sleep(0.2)
        assert lr.route("k").task_id == "a"


def test_local_router_refuses_hashed_keys_on_prehashed_job(adapter):
    adapter.prehashed = True
    adapter.set_table(make_table([(0, ["a"])]))
    with LocalRouter(adapter.target) as lr:
        lr.wait_ready(5)
        assert lr.table.job_id == "job-1"
        with pytest.raises(InvalidArgumentError):
            lr.route("text")
        with pytest.raises(InvalidArgumentError):
            lr.route_batch([SliceKey(1), b"raw"])
        assert lr.route(SliceKey(1)).task_id == "a"


def test_slice_key_validation():
    with pytest.raises(ValueError):
        SliceKey(END)
    with pytest.raises(ValueError):
        SliceKey(-1)
    assert SliceKey(END - 1) == END - 1
