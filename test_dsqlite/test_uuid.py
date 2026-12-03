"""UUID version 7 keys. All tests here are AI-authored (Claude Code)."""

import time
import uuid
from collections.abc import Callable

import pytest

from dsqlite import uuid7
from dsqlite._uuid import _uuid7_fallback


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize("make", [uuid7, _uuid7_fallback])
def test_uuid7_is_a_version_7_uuid_that_starts_with_the_time(make: Callable[[], uuid.UUID]) -> None:
    before = time.time_ns() // 1_000_000
    made = [make() for _index in range(1000)]
    after = time.time_ns() // 1_000_000
    assert len(set(made)) == 1000
    for value in made:
        assert value.version == 7
        assert value.variant == uuid.RFC_4122
        assert before <= value.int >> 80 <= after
    time.sleep(0.002)
    assert make() > made[-1]  # a later one sorts after an earlier one
