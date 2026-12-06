"""UUID version 7, for primary keys that are unique on every replica."""

import os
import sys
import threading
import time
import uuid

_lock = threading.Lock()  # guards the two below
_last_ms = 0  # the time of the last UUID made by the fallback
_counter = 0  # its counter, of 42 bits


def _new_counter() -> int:
    """A counter to start a millisecond with: 41 random bits, which leaves the 42nd to count into."""
    return int.from_bytes(os.urandom(6)) >> 7


def _uuid7_fallback() -> uuid.UUID:
    """
    A version 7 UUID (RFC 9562) for Pythons before 3.14, made as the standard library makes it from 3.14: 48 bits of
    Unix time in milliseconds, a 42-bit counter, and 32 random bits. The counter starts each millisecond at a random
    value and goes up by one for each UUID made in that millisecond (or while the clock is set back), so the UUIDs
    of a process sort in the order they were made.
    """
    global _last_ms, _counter
    now_ms = time.time_ns() // 1_000_000
    with _lock:
        if now_ms > _last_ms:
            _last_ms, _counter = now_ms, _new_counter()
        else:
            _counter += 1
            if _counter >> 42:  # the counter is used up: carry on in the next millisecond
                _last_ms, _counter = _last_ms + 1, _new_counter()
        ms, counter = _last_ms, _counter
    # time (48 bits), version 7 (4), the counter's high 12 bits, the RFC variant (2), its low 30 bits, random (32)
    return uuid.UUID(int=ms << 80 | 7 << 76 | (counter >> 30) << 64 | 0x2 << 62 | (counter & 0x3FFFFFFF) << 32 | int.from_bytes(os.urandom(4)))


def uuid7() -> uuid.UUID:
    """
    A new version 7 UUID: unique wherever it is made, so rows created on different replicas never share a primary
    key, and starting with the time, so new rows sit together in the primary key index and those made by one process
    sort in the order they were made. Use ``str(uuid7())`` or
    ``uuid7().hex`` as a TEXT key, or ``uuid7().bytes`` as a BLOB key.

    This is ``uuid.uuid7()`` where the standard library has it (Python 3.14 and later).
    """
    if sys.version_info >= (3, 14):
        return uuid.uuid7()
    return _uuid7_fallback()
