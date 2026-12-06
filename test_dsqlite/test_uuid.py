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


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize("make", [uuid7, _uuid7_fallback])
def test_uuid7s_sort_in_the_order_they_were_made_also_within_a_millisecond(make: Callable[[], uuid.UUID]) -> None:
    made = [make() for _index in range(20000)]  # many per millisecond
    assert made == sorted(made)
    assert len({value.int >> 80 for value in made}) < len(made)  # some did share a millisecond
    assert [str(value) for value in made] == sorted(str(value) for value in made)  # as text keys too


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_uuid7_fallback_carries_on_in_the_next_millisecond_when_its_counter_is_used_up_or_the_clock_is_set_back(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("dsqlite._uuid._new_counter", lambda: (1 << 42) - 1)  # the last value of the counter
    monkeypatch.setattr("dsqlite._uuid.time.time_ns", lambda: 2_000_000_000_000_000_000)  # the clock stands still
    monkeypatch.setattr("dsqlite._uuid._last_ms", 0)
    first, second = _uuid7_fallback(), _uuid7_fallback()
    assert (first.int >> 80, second.int >> 80) == (2_000_000_000_000, 2_000_000_000_001)
    monkeypatch.setattr("dsqlite._uuid.time.time_ns", lambda: 1_000_000_000_000_000_000)  # the clock is set back
    third = _uuid7_fallback()
    assert first < second < third
    assert all(value.version == 7 and value.variant == uuid.RFC_4122 for value in (first, second, third))
