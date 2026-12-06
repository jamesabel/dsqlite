"""
The sync log: the syncs of this computer that moved data, and its checks and clearings of the list, kept in a table
of the local database that is not synced (each computer has its own).
"""

import time
from dataclasses import dataclass
from typing import Literal

from msqlite import Database

from dsqlite import SyncEvent, Trigger

from .status import TRIGGERS
from .times import day_and_time

KEEP = 500  # entries: older ones are dropped

HEADERS = ("When", "Reason", "Changes sent", "Changes received", "Received but outdated", "Result")

# What is logged besides syncs: a check of the database (the DB check button), and the list being cleared, on this
# computer (the Clear button) or on another.
type Event = Literal["check", "clear", "cleared"]
EVENTS: dict[Event, str] = {
    "check": "DB check",
    "clear": "the list was cleared here",
    "cleared": "the list was cleared on another computer",
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS sync_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    synced REAL NOT NULL,           -- seconds since the epoch
    reason TEXT NOT NULL,           -- dsqlite's Trigger, or an Event
    sent INTEGER NOT NULL,
    received INTEGER NOT NULL,
    outdated INTEGER NOT NULL,
    note TEXT NOT NULL DEFAULT ''   -- the result of an Event
)
"""


@dataclass(frozen=True)
class Entry:
    """One sync that moved data, or one event with its result."""

    synced: float  # when, in seconds since the epoch
    reason: Trigger | Event  # what made the syncing sync, or what happened
    sent: int = 0  # row changes of this computer that were uploaded
    received: int = 0  # row changes of other computers that were written to the list
    outdated: int = 0  # row changes of other computers that were not, because this computer's row was newer
    note: str = ""  # the result of an event: what the check found, or how the clearing went

    def cells(self) -> tuple[str, ...]:
        """The texts of the entry's row in the table, in the order of HEADERS."""
        if self.reason in EVENTS:
            return (day_and_time(self.synced), EVENTS[self.reason], "", "", "", self.note)
        return (day_and_time(self.synced), TRIGGERS[self.reason], str(self.sent), str(self.received), str(self.outdated), "")


class SyncLog:
    """The log of a database."""

    def __init__(self, db: Database) -> None:
        """Create the table in the database if it is not there yet, and bring one of an earlier version of the application up to date."""
        self._db = db
        with db.write() as tx:
            tx.execute(SCHEMA)
            if "note" not in [row[1] for row in tx.execute("PRAGMA table_info(sync_log)").fetchall()]:
                tx.execute("ALTER TABLE sync_log ADD COLUMN note TEXT NOT NULL DEFAULT ''")

    def _add(self, entry: Entry) -> None:
        """Add an entry, and drop the oldest beyond KEEP."""
        with self._db.write() as tx:
            tx.execute(
                "INSERT INTO sync_log (synced, reason, sent, received, outdated, note) VALUES (?, ?, ?, ?, ?, ?)",
                (entry.synced, entry.reason, entry.sent, entry.received, entry.outdated, entry.note),
            )
            tx.execute("DELETE FROM sync_log WHERE id <= (SELECT MAX(id) FROM sync_log) - ?", (KEEP,))

    def record(self, event: SyncEvent) -> None:
        """
        Add a sync to the log if it moved data: a sync that found nothing to send or receive is not logged. This is
        what dsqlite calls after each background sync (``Sync(on_sync=...)``), on its thread.
        """
        result = event.result
        if result.pushed or result.applied or result.superseded:
            self._add(Entry(event.when, event.trigger, result.pushed, result.applied, result.superseded))

    def note(self, event: Event, result: str) -> None:
        """Add an event that has just happened to the log, with its result."""
        self._add(Entry(time.time(), event, note=result))

    def entries(self) -> list[Entry]:
        """What is logged, newest first."""
        with self._db.read() as tx:
            rows = tx.execute("SELECT synced, reason, sent, received, outdated, note FROM sync_log ORDER BY id DESC").fetchall()
        return [Entry(*row) for row in rows]
