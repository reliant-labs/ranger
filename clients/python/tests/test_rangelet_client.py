import threading
import time

import pytest

from fake_adapter import END, make_table
from ranger_adapter import (
    AdapterError,
    AdapterTimeoutError,
    AdapterUnavailableError,
    InvalidArgumentError,
    KeyRange,
    RangeletClient,
    SliceKey,
    hashing,
)

QUARTER = 1 << 61  # ranges below are in [0, 2**63)


@pytest.fixture
def owner(adapter):
    adapter.set_table(make_table([(0, ["me"])]))
    adapter.set_owned([(0, 1 << 62)])
    return adapter


def key_in(lo, hi, prefix="k"):
    i = 0
    while True:
        k = f"{prefix}{i}"
        if lo <= hashing.slice_key(k) < hi:
            return k
        i += 1


def test_start_status_wait_ready(adapter):
    with RangeletClient(adapter.target) as rl:
        s = rl.status()
        assert not s.started and not s.ready and s.adapter_incarnation
        with pytest.raises(AdapterTimeoutError):
            rl.wait_ready(0.3)
        rl.start()
        rl.start()  # idempotent
        assert adapter.start_calls == 2  # the fake counts calls; the adapter treats them as no-ops
        adapter.set_table(make_table([(0, ["me"])]))
        s = rl.wait_ready(5)
        assert s.started and s.ready and s.task_id == "me" and s.job == "default/j"
        assert s.lease_expiry is None


def test_owns_and_owns_many(owner):
    mine = key_in(0, 1 << 62)
    other = key_in(1 << 62, END)
    with RangeletClient(owner.target) as rl:
        assert rl.owns(mine) is True
        assert rl.owns(other.encode()) is False
        assert rl.owns(SliceKey(5)) is True
        assert rl.owns_many([mine, other, SliceKey(END - 1)]) == [True, False, False]
        assert rl.owns_many([]) == []
        assert rl.owned_ranges() == [KeyRange(0, 1 << 62)]


def test_owns_raises_when_adapter_unreachable_never_true(owner):
    with RangeletClient(owner.target, timeout=0.5) as rl:
        assert rl.owns("anything-in-range-or-not") in (True, False)
        owner.stop()
        for call in (
            lambda: rl.owns(SliceKey(1)),
            lambda: rl.owns_many([SliceKey(1)]),
            lambda: rl.handle(SliceKey(1)),
            lambda: rl.owned_ranges(),
        ):
            with pytest.raises(AdapterUnavailableError):
                call()


def test_owns_invalid_arguments(owner):
    with RangeletClient(owner.target) as rl:
        owner.prehashed = True
        with pytest.raises(InvalidArgumentError):
            rl.owns("text")
        assert rl.owns(SliceKey(1)) is True


def test_handle_context_manager_releases(owner):
    with RangeletClient(owner.target) as rl:
        with rl.handle(SliceKey(10)) as h:
            assert h.owned and h.handle_id >= 100 and h.slice_key == 10
            assert h.token is not None and h.token.job_id == "job-1"
            assert h.token == ("job-1", h.generation)
            assert h.continuous() is True
            assert owner.handles
        assert h.released
        assert not owner.handles and owner.released == [h.handle_id]
        assert h.continuous() is False  # released: never continuous


def test_handle_continuous_release_skips_second_call(owner):
    with RangeletClient(owner.target) as rl:
        with rl.handle(SliceKey(10)) as h:
            assert h.continuous(release=True) is True
            assert h.released
        assert owner.released == []  # no ReleaseHandles: the check already released
        assert owner.checks == [(h.handle_id, True)]


def test_handle_for_unowned_key_has_no_handle_and_no_calls(owner):
    with RangeletClient(owner.target) as rl:
        with rl.handle(SliceKey(END - 1)) as h:
            assert not h.owned and h.handle_id == 0 and h.token is None
            assert h.continuous() is False
        assert owner.checks == [] and owner.released == []


def test_handle_stops_being_continuous_after_ownership_moves(owner):
    with RangeletClient(owner.target) as rl:
        with rl.handle(SliceKey(10)) as h:
            assert h.continuous()
            owner.set_owned([(1 << 40, 1 << 62)])
            assert h.continuous() is False


def test_handle_unknown_after_adapter_restart_is_not_continuous(owner):
    with RangeletClient(owner.target) as rl:
        h = rl.handle(SliceKey(10))
        owner.restart()
        owner.set_table(make_table([(0, ["me"])]))
        owner.set_owned([(0, 1 << 62)])
        assert h.continuous() is False
        h.release()  # still fine to release


def test_handle_exit_does_not_mask_the_users_exception(owner):
    with RangeletClient(owner.target, timeout=0.3) as rl:
        with pytest.raises(RuntimeError):
            with rl.handle(SliceKey(10)):
                owner.stop()
                raise RuntimeError("boom")


def test_handle_wait_passes_through(owner):
    with RangeletClient(owner.target) as rl:
        with rl.handle(SliceKey(1), wait=True, timeout=2) as h:
            assert h.owned


def test_on_change_initial_then_changes(owner):
    events = []
    with RangeletClient(owner.target) as rl:
        rl.on_change(lambda a, r, i: events.append((a, r, i)))
        assert owner.wait_for(lambda: events)
        assert events[0] == ([KeyRange(0, 1 << 62)], [], True)
        owner.set_owned([(0, 1 << 61), (1 << 62, (1 << 62) + 5)])
        assert owner.wait_for(lambda: len(events) == 2)
        assert events[1] == ([KeyRange(1 << 62, (1 << 62) + 5)], [KeyRange(1 << 61, 1 << 62)], False)


@pytest.mark.parametrize("owned", [[(0, 100)], []])
def test_on_change_first_call_is_initial_after_refused_streams(adapter, owned):
    # A backend starts beside its adapter: the first streams fail before any set is sent.
    adapter.set_owned(owned)
    adapter.own_watch_failures = 2
    events = []
    with RangeletClient(adapter.target) as rl:
        rl.on_change(lambda a, r, i: events.append((a, r, i)))
        assert adapter.wait_for(lambda: events)
        assert events[0] == ([KeyRange(*r) for r in owned], [], True)


def test_on_change_late_subscriber_gets_initial_state(owner):
    first, second = [], []
    with RangeletClient(owner.target) as rl:
        rl.on_change(lambda a, r, i: first.append((a, r, i)))
        assert owner.wait_for(lambda: first)
        rl.on_change(lambda a, r, i: second.append((a, r, i)))
        assert owner.wait_for(lambda: second)  # delivered from the callback thread
        assert second == [([KeyRange(0, 1 << 62)], [], True)]


def test_on_change_reconnect_reports_the_difference(owner):
    events = []
    with RangeletClient(owner.target) as rl:
        rl.on_change(lambda a, r, i: events.append((a, r, i)))
        assert owner.wait_for(lambda: events)
        owner.stop()
        # Ownership changes while the client is disconnected.
        owner.owned = [(0, 1 << 61), (1 << 62, (1 << 62) + 10)]
        owner.start()
        # The dropped stream released everything; the new stream's set is an ordinary change.
        assert owner.wait_for(lambda: len(events) == 3, timeout=10)
        assert events[1] == ([], [KeyRange(0, 1 << 62)], False)
        assert events[2] == (
            [KeyRange(0, 1 << 61), KeyRange(1 << 62, (1 << 62) + 10)], [], False)
        # Later changes keep flowing on the new stream.
        owner.set_owned([(0, 1 << 61)])
        assert owner.wait_for(lambda: len(events) == 4)
        assert events[3] == ([], [KeyRange(1 << 62, (1 << 62) + 10)], False)


def test_on_change_stream_cut_releases_then_reacquires(owner):
    events = []
    with RangeletClient(owner.target) as rl:
        rl.on_change(lambda a, r, i: events.append((a, r, i)))
        assert owner.wait_for(lambda: events)
        owner.cut_streams()
        assert owner.wait_for(lambda: len(events) == 3, timeout=5)
        assert events[1] == ([], [KeyRange(0, 1 << 62)], False)  # the stream dropped: all released
        assert events[2] == ([KeyRange(0, 1 << 62)], [], False)  # redialed: reacquired
        owner.set_owned([(0, 5)])
        assert owner.wait_for(lambda: len(events) == 4, timeout=5)
        assert events[3][2] is False and events[3][1] == [KeyRange(5, 1 << 62)]


def test_restarted_adapter_gets_start_again(adapter):
    adapter.set_table(make_table([(0, ["me"])]))
    adapter.set_owned([(0, 100)])
    events = []
    with RangeletClient(adapter.target) as rl:
        rl.start()
        rl.on_change(lambda a, r, i: events.append((a, r, i)))
        assert adapter.wait_for(lambda: events)
        assert adapter.start_calls == 1
        first_incarnation = adapter.incarnation
        adapter.restart()  # new process: forgets Start
        assert adapter.incarnation != first_incarnation
        assert not adapter.started
        assert adapter.wait_for(lambda: adapter.started, timeout=10)
        assert adapter.start_calls == 1  # counter reset with the new process


def test_no_restart_start_when_start_was_never_called(adapter):
    events = []
    with RangeletClient(adapter.target) as rl:
        rl.on_change(lambda a, r, i: events.append(1))
        assert adapter.wait_for(lambda: events)
        adapter.restart()
        assert adapter.wait_for(lambda: len(adapter.own_watchers) == 1, timeout=10)
        assert adapter.start_calls == 0 and not adapter.started


def test_callback_exception_does_not_kill_the_stream(owner):
    events = []

    def cb(a, r, i):
        events.append(i)
        raise RuntimeError("bad callback")

    with RangeletClient(owner.target) as rl:
        rl.on_change(cb)
        assert owner.wait_for(lambda: events)
        owner.set_owned([(0, 5)])
        assert owner.wait_for(lambda: len(events) == 2)


def test_rangelet_record_load_batches(owner):
    with RangeletClient(owner.target) as rl:
        for i in range(600):
            rl.record_load(f"k{i}")
        assert owner.wait_for(lambda: sum(map(len, owner.rangelet_load)) == 600, timeout=5)
        assert len(owner.rangelet_load) < 600
        rl.record_load(SliceKey(1), 3.5)
        rl.flush()
        last = owner.rangelet_load[-1][-1]
        assert last.key.slice_key == 1 and last.cost == 3.5


def test_drain_wait_returns_when_released(owner):
    with RangeletClient(owner.target) as rl:
        threading.Timer(0.3, lambda: owner.set_owned([])).start()
        assert rl.drain(wait=True, timeout=5) is True
        assert owner.drain_calls == [True]
        assert rl.status().draining


def test_drain_without_wait_and_with_timeout(owner):
    with RangeletClient(owner.target) as rl:
        assert rl.drain(wait=False) is False  # still owns ranges
        with pytest.raises(AdapterTimeoutError):
            owner.drained.clear()
            rl.drain(wait=True, timeout=0.01)


def test_same_adapter_also_routes(owner):
    with RangeletClient(owner.target) as rl:
        assert rl.router.route("k").task_id == "me"
        assert rl.router.status().ready
    # the borrowed channel is closed with the rangelet client; no error expected


def test_close_stops_watcher_and_is_idempotent(owner):
    rl = RangeletClient(owner.target)
    rl.on_change(lambda a, r, i: None)
    assert owner.wait_for(lambda: owner.own_watchers)
    rl.close()
    rl.close()
    assert owner.wait_for(lambda: not owner.own_watchers)
    with pytest.raises(AdapterError):
        rl.record_load("k")
