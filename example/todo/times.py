"""
Times: stored as UTC ISO 8601 text, shown to the user in words with humanize ("5 minutes ago", "yesterday").

What is shown takes a time either as it is stored (ISO 8601 text) or as seconds since the epoch (as time.time()
gives it and dsqlite's stamps hold it), and is an empty text for None: a time that is not there.
"""

from datetime import UTC, datetime, timedelta

import humanize

type When = str | float | None

JUST_NOW = "just now"  # what ago() gives for the first minute


def now() -> str:
    """The current time as it is stored."""
    return datetime.now(UTC).isoformat(timespec="seconds")


def _local(when: str | float) -> datetime:
    """A time as a local time without a time zone, which is what humanize compares with the current time."""
    moment = datetime.fromisoformat(when) if isinstance(when, str) else datetime.fromtimestamp(when, UTC)
    return moment.astimezone().replace(tzinfo=None)


def ago(when: When) -> str:
    """
    How long ago a time was, e.g. "just now", "5 minutes ago", "a day ago". For a time that changes what it reads as
    while it is shown.

    The first minute is "just now" and not a count of seconds: a text that changes every second reads as something
    happening every second.
    """
    if when is None:
        return ""
    current = datetime.now()
    # Another computer's clock can be ahead of this one's: what it wrote was written now, not "3 seconds from now".
    moment = min(_local(when), current)
    return JUST_NOW if current - moment < timedelta(minutes=1) else humanize.naturaltime(moment, when=current)


def day_and_time(when: When) -> str:
    """The day and the time of day, e.g. "today 14:02:07", "yesterday 09:15:00", "Dec 03 09:15:00". For times that are compared with each other."""
    if when is None:
        return ""
    moment = _local(when)
    return f"{humanize.naturaldate(moment)} {moment:%H:%M:%S}"


def exact(when: When) -> str:
    """The full local date and time, for where the words are not enough (a tool tip)."""
    return "" if when is None else f"{_local(when):%Y-%m-%d %H:%M:%S}"
