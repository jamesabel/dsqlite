"""Timestamps: stored as UTC ISO 8601 text, shown as local time."""

from datetime import UTC, datetime


def now() -> str:
    """The current time as it is stored."""
    return datetime.now(UTC).isoformat(timespec="seconds")


def local_time(timestamp: str | None) -> str:
    """A stored UTC timestamp as local time for display."""
    return "" if timestamp is None else datetime.fromisoformat(timestamp).astimezone().strftime("%Y-%m-%d %H:%M")
