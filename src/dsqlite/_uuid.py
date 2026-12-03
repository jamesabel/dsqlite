"""UUID version 7, for primary keys that are unique on every replica."""

import os
import sys
import time
import uuid


def _uuid7_fallback() -> uuid.UUID:
    """
    A version 7 UUID (RFC 9562) for Pythons before 3.14: 48 bits of Unix time in milliseconds, then random bits.
    Unlike the standard library's, two made in the same millisecond are not ordered by creation.
    """
    value = (time.time_ns() // 1_000_000) << 80 | int.from_bytes(os.urandom(10))
    value = value & ~(0xF << 76) | (7 << 76)  # version 7
    value = value & ~(0x3 << 62) | (0x2 << 62)  # RFC variant
    return uuid.UUID(int=value)


def uuid7() -> uuid.UUID:
    """
    A new version 7 UUID: unique wherever it is made, so rows created on different replicas never share a primary
    key, and starting with the time, so new rows sit together in the primary key index. Use ``str(uuid7())`` or
    ``uuid7().hex`` as a TEXT key, or ``uuid7().bytes`` as a BLOB key.

    This is ``uuid.uuid7()`` where the standard library has it (Python 3.14 and later).
    """
    if sys.version_info >= (3, 14):
        return uuid.uuid7()
    return _uuid7_fallback()
