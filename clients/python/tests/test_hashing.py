import importlib
import os
import random

import pytest

from ranger_adapter import hashing

SLICE_VECTORS = [
    ("", 0x6F46DB3751D8E999),
    ("a", 0x524EC4F1A98C6E5B),
    ("hello", 0x26C7827D889F6DA3),
    ("user:42", 0x5C1FEA7DA8D2D1C2),
    ("The quick brown fox jumps over the lazy dog", 0x0B242D361FDA71BC),
]

SCORE_VECTORS = [
    ("", "a", 0xF6541D4D6D1F5BC2),
    ("user:42", "a", 0xA2C2211CDA2564F5),
    ("user:42", "b", 0x347BBF73F9C35872),
    ("user:42", "c", 0x5D472A26F839D7BF),
    ("hello", "backend-0", 0xAE33B8646EACBED9),
]


@pytest.fixture(params=["pure", "native"])
def impl(request, monkeypatch):
    """Run a test with the pure-Python XXH64 and (if installed) the xxhash package."""
    if request.param == "pure":
        monkeypatch.setattr(hashing, "xxh64", hashing.xxh64_pure)
    else:
        if hashing.xxh64_native is None:
            pytest.skip("xxhash package not in use")
        monkeypatch.setattr(hashing, "xxh64", hashing.xxh64_native)
    return request.param


def test_slice_key_vectors(impl):
    for key, want in SLICE_VECTORS:
        assert hashing.slice_key(key) == want, key
        assert hashing.slice_key(key.encode()) == want, key


def test_published_xxh64_values():
    # docs/concepts.md: the unmasked published values for "" and "a".
    assert hashing.xxh64_pure(b"") == 0xEF46DB3751D8E999
    assert hashing.xxh64_pure(b"a") == 0xD24EC4F1A98C6E5B


def test_score_vectors(impl):
    for key, task, want in SCORE_VECTORS:
        assert hashing.score(hashing.slice_key(key), task) == want, (key, task)


def test_pick_earliest_on_tie_and_best_score(impl):
    sk = hashing.slice_key("user:42")
    # scores: a 0xa2c2.., b 0x347b.., c 0x5d47.. -> a wins
    assert hashing.pick(sk, ["c", "b", "a"]) == "a"
    assert hashing.pick(sk, ["b", "c"]) == "c"
    assert hashing.pick(sk, ["b", "b"]) == "b"
    with pytest.raises(ValueError):
        hashing.pick(sk, [])


def test_pure_matches_native_on_random_inputs():
    if hashing.xxh64_native is None:
        pytest.skip("xxhash package not in use")
    rng = random.Random(7)
    for n in list(range(0, 80)) + [127, 128, 1000]:
        data = bytes(rng.randrange(256) for _ in range(n))
        assert hashing.xxh64_pure(data) == hashing.xxh64_native(data), n
        assert hashing.xxh64_pure(data, 12345) == hashing.xxh64_native(data, 12345), n


def test_slice_key_is_63_bits_and_utf8():
    assert hashing.slice_key("é") == hashing.slice_key("é".encode("utf-8"))
    assert all(hashing.slice_key(str(i)) < 1 << 63 for i in range(200))
    with pytest.raises(TypeError):
        hashing.slice_key(42)  # type: ignore[arg-type]


def test_env_forces_pure_hash(monkeypatch):
    monkeypatch.setenv("RANGER_ADAPTER_PURE_HASH", "1")
    try:
        mod = importlib.reload(hashing)
        assert mod.BACKEND == "pure"
        assert mod.xxh64 is mod.xxh64_pure
        assert mod.slice_key("user:42") == 0x5C1FEA7DA8D2D1C2
    finally:
        monkeypatch.delenv("RANGER_ADAPTER_PURE_HASH")
        importlib.reload(hashing)
    if os.environ.get("RANGER_ADAPTER_PURE_HASH"):
        assert hashing.BACKEND == "pure"
