"""Regression tests for the PR review of the Python client (H1-H2, M1-M3, L4-L8)."""

import threading
import time

import pytest

from fake_adapter import END, make_table
from ranger_adapter import (
    AdapterError,
    AdapterTimeoutError,
    KeyRange,
    LocalRouter,
    RangeletClient,
    RouterClient,
    SliceKey,
    hashing,
)


def wait_until(pred, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.01)
    return pred()


def within(seconds, fn):
    """Run fn on a thread; fail (instead of hanging the suite) if it does not finish."""
    box = {}

    def run():
        try:
            box["result"] = fn()
        except BaseException as e:  # noqa: BLE001
            box["error"] = e

    t = threading.Thread(target=run, daemon=True)
    t.start()
    t.join(seconds)
    assert not t.is_alive(), f"did not finish within {seconds}s (deadlock?)"
    if "error" in box:
        raise box["error"]
    return box.get("result")


@pytest.fixture
def owner(adapter):
    adapter.set_table(make_table([(0, ["me"])]))
    adapter.set_owned([(0, 100), (200, 300)])
    return adapter


# ---- H1: a dropped ownership stream releases everything -------------------------------

def test_h1_stream_loss_releases_everything_then_reacquires(owner):
    events = []
    with RangeletClient(owner.target) as rl:
        rl.on_change(lambda a, r, i: events.append((a, r, i)))
        assert wait_until(lambda: len(events) == 1)
        assert events[0] == ([KeyRange(0, 100), KeyRange(200, 300)], [], True)

        owner.stop()  # the adapter dies mid-stream: its lease lapses
        assert wait_until(lambda: len(events) == 2), "no release after the stream dropped"
        assert events[1] == ([], [KeyRange(0, 100), KeyRange(200, 300)], False)

        owner.start()  # back (same ownership): acquisitions are an ordinary change
        assert wait_until(lambda: len(events) == 3, timeout=10)
        assert events[2] == ([KeyRange(0, 100), KeyRange(200, 300)], [], False)


def test_h1_restart_with_less_ownership_reports_release_then_the_new_ranges(owner):
    events = []
    with RangeletClient(owner.target) as rl:
        rl.on_change(lambda a, r, i: events.append((a, r, i)))
        assert wait_until(lambda: len(events) == 1)
        owner.stop()
        owner.owned = [(200, 250)]
        owner.start()
        assert wait_until(lambda: len(events) == 3, timeout=10)
        assert events[1] == ([], [KeyRange(0, 100), KeyRange(200, 300)], False)
        assert events[2] == ([KeyRange(200, 250)], [], False)


def test_h1_no_release_event_when_nothing_was_owned(adapter):
    adapter.set_table(make_table([(0, ["me"])]))
    events = []
    with RangeletClient(adapter.target) as rl:
        rl.on_change(lambda a, r, i: events.append((a, r, i)))
        assert wait_until(lambda: len(events) == 1)
        adapter.stop()
        time.sleep(0.4)
        assert len(events) == 1


def test_h1_close_does_not_report_a_release(owner):
    events = []
    rl = RangeletClient(owner.target)
    rl.on_change(lambda a, r, i: events.append((a, r, i)))
    assert wait_until(lambda: len(events) == 1)
    rl.close()
    time.sleep(0.2)
    assert len(events) == 1


# ---- H2: routes say where to send a key, not what we may serve ------------------------

def test_h2_docs_warn_that_a_route_is_not_ownership():
    from ranger_adapter import local, rangelet

    for doc in (LocalRouter.__doc__, RangeletClient.router.__doc__, local.__doc__):
        assert "PENDING" in doc and "owns" in doc, doc
    assert "never" in RangeletClient.on_change.__doc__.lower()
    assert "owns`" in RangeletClient.on_change.__doc__ or "owns()" in RangeletClient.on_change.__doc__
    assert rangelet.RangeletClient.router is not None  # the attribute stays (documented, not renamed)


def test_h2_readme_server_example_uses_a_named_hint():
    import pathlib

    text = (pathlib.Path(__file__).parents[1] / "README.md").read_text()
    assert "owner_hint" in text
    assert "redirect(rl.router.route(key).address)" not in text
    assert "PENDING" in text


# ---- M1: Start is re-sent after an adapter restart even without on_change -------------

def test_m1_keepalive_resends_start_after_adapter_restart(owner):
    with RangeletClient(owner.target) as rl:
        rl.keepalive_interval = 0.05
        rl.start()
        assert owner.start_calls == 1
        owner.restart()  # a new process: new incarnation, Start forgotten
        assert not owner.started
        assert wait_until(lambda: owner.started, timeout=5), "Start was not re-sent"
        assert owner.start_calls == 1  # the counter was reset with the new process


def test_m1_keepalive_does_not_start_a_client_that_never_started(owner):
    with RangeletClient(owner.target, keepalive_interval=0.05) as rl:
        owner.restart()
        time.sleep(0.4)
        assert not owner.started and owner.start_calls == 0


def test_m1_keepalive_interval_is_configurable(owner):
    with RangeletClient(owner.target, keepalive_interval=0.05) as rl:
        rl.start()
        owner.restart()
        assert wait_until(lambda: owner.started, timeout=3)


# ---- M2: after drain() the client never re-registers ----------------------------------

def test_m2_drain_stops_restart_and_start_after_drain_raises(owner):
    with RangeletClient(owner.target) as rl:
        rl.keepalive_interval = 0.05
        rl.on_change(lambda a, r, i: None)  # the watcher also reconnects
        rl.start()
        owner.set_owned([])
        assert rl.drain(wait=True, timeout=3) is True
        owner.restart()  # the adapter comes back as a new process
        time.sleep(0.6)
        assert not owner.started and owner.start_calls == 0, "re-registered after drain()"
        with pytest.raises(AdapterError, match="drain"):
            rl.start()
        assert owner.start_calls == 0


def test_m2_drain_without_wait_also_blocks_a_later_start(owner):
    with RangeletClient(owner.target) as rl:
        rl.drain(wait=False)
        with pytest.raises(AdapterError):
            rl.start()


# ---- M3: wait_ready(timeout=None) waits for as long as it takes ------------------------

def test_m3_wait_ready_without_timeout_outlasts_one_call_timeout(adapter):
    with RangeletClient(adapter.target, timeout=0.3) as rl:
        threading.Timer(1.0, lambda: adapter.set_table(make_table([(0, ["me"])]))).start()
        assert within(8, lambda: rl.wait_ready(timeout=None)).ready


def test_m3_router_wait_ready_without_timeout_outlasts_one_call_timeout(adapter):
    with RouterClient(adapter.target, timeout=0.3) as rc:
        threading.Timer(1.0, lambda: adapter.set_table(make_table([(0, ["me"])]))).start()
        assert within(8, lambda: rc.wait_ready(timeout=None)).ready


def test_m3_timeout_message_names_the_timeout(adapter):
    with RouterClient(adapter.target) as rc:
        with pytest.raises(AdapterTimeoutError, match=r"within 0\.3s"):
            rc.wait_ready(timeout=0.3)


def test_m3_wait_ready_stops_when_the_client_is_closed(adapter):
    rc = RouterClient(adapter.target, timeout=0.2)
    threading.Timer(0.5, rc.close).start()
    with pytest.raises(AdapterError, match="closed"):
        within(8, lambda: rc.wait_ready(timeout=None))


# ---- L4: callbacks run on the background thread, never under the client's lock --------

def test_l4_late_subscriber_callback_runs_on_a_background_thread(owner):
    seen = []
    with RangeletClient(owner.target) as rl:
        rl.on_change(lambda a, r, i: None)
        assert wait_until(lambda: rl._owned is not None)
        rl.on_change(lambda a, r, i: seen.append((threading.current_thread(), i)))
        assert wait_until(lambda: seen)
        assert seen[0][1] is True
        assert seen[0][0] is not threading.main_thread()


def test_l4_callback_may_call_back_into_the_client(owner):
    results = []

    def reentrant(acquired, released, initial):
        results.append(rl.owned_ranges())
        rl.on_change(lambda a, r, i: results.append("nested"))

    rl = RangeletClient(owner.target)
    try:
        rl.on_change(lambda a, r, i: None)
        assert wait_until(lambda: rl._owned is not None)
        within(3, lambda: rl.on_change(reentrant))
        assert wait_until(lambda: "nested" in results)
        assert results[0] == [KeyRange(0, 100), KeyRange(200, 300)]
    finally:
        rl.close()


def test_l4_callbacks_see_events_in_order(owner):
    events = []
    with RangeletClient(owner.target) as rl:
        rl.on_change(lambda a, r, i: events.append((a, r, i)))
        assert wait_until(lambda: len(events) == 1)
        for end in (310, 320, 330):
            owner.set_owned([(0, 100), (200, end)])
        assert wait_until(lambda: len(events) == 4)
        assert [e[0] for e in events[1:]] == [[KeyRange(300, 310)], [KeyRange(310, 320)], [KeyRange(320, 330)]]


# ---- L5: the load flusher survives any exception ---------------------------------------

def test_l5_flusher_survives_unexpected_exceptions(owner):
    with RangeletClient(owner.target) as rl:
        real = rl._send_load
        boom = {"left": 1}

        def flaky(samples):
            if boom["left"]:
                boom["left"] -= 1
                raise RuntimeError("unexpected")
            real(samples)

        rl._load._send = flaky
        rl.record_load(SliceKey(1))
        assert wait_until(lambda: rl.load_failed == 1)
        rl.record_load(SliceKey(2))
        assert wait_until(lambda: sum(map(len, owner.rangelet_load)) == 1), "flusher thread died"
        assert owner.rangelet_load[0][0].key.slice_key == 2


# ---- L6: closing a RangeletClient closes its router's load buffer ----------------------

def test_l6_close_flushes_and_stops_the_routers_load_thread(owner):
    rl = RangeletClient(owner.target)
    router = rl.router
    router._load._interval = 30.0
    router.record_load("k")
    thread = router._load._thread
    assert thread is not None and thread.is_alive()
    rl.close()
    assert sum(map(len, owner.router_load)) == 1
    thread.join(2)
    assert not thread.is_alive()


# ---- L8: multibyte keys of every length hash as UTF-8 bytes ----------------------------

def test_l8_multibyte_keys_hash_as_utf8_pure_and_native():
    samples = []
    alphabet = ["a", "é", "日", "😀", "\u0000", "z"]
    for n in range(0, 101):
        samples.append("".join(alphabet[(i * 7 + n) % len(alphabet)] for i in range(n)))
    for s in samples:
        want = hashing.xxh64_pure(s.encode("utf-8")) & ((1 << 63) - 1)
        assert hashing.slice_key(s) == want
        assert hashing.slice_key(s.encode("utf-8")) == want
        if hashing.xxh64_native is not None:
            assert hashing.xxh64_native(s.encode("utf-8")) & ((1 << 63) - 1) == want


def test_l8_conformance_accepts_both_field_spellings():
    import test_conformance as tc

    assert tc.case_text({"key_text": "é", "slice_key": "1", "task_id": "a"}) == "é"
    assert tc.case_text({"text": "日本", "slice_key": "1", "task_id": "a"}) == "日本"
