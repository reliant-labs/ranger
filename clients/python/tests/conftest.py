import pytest

from fake_adapter import FakeAdapter


@pytest.fixture
def adapter():
    f = FakeAdapter().start()
    try:
        yield f
    finally:
        f.close()
