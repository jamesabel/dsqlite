"""
The sync log: the syncs of this computer that moved data, kept in a table of the local database that is not synced
(each computer has its own).
"""

from dataclasses import dataclass

from msqlite import Database

from dsqlite import SyncEvent, Trigger

from .status import TRIGGERS
from .times import day_and_time

KEEP = 500  # entries: older ones are dropped

HEADERS = ("When", "Reason", "Changes sent", "Changes received", "Received but outdated")

SCHEMA = """
CREATE TABLE IF NOT EXISTS sync_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    synced REAL NOT NULL,           -- seconds since the epoch
    reason TEXT NOT NULL,           -- dsqlite's Trigger
    sent INTEGER NOT NULL,
    received INTEGER NOT NULL,
    outdated INTEGER NOT NULL
)
"""


@dataclass(frozen=True)
class Entry:
    """One sync that moved data."""

    synced: float  # when, in seconds since the epoch
    reason: Trigger  # what made the syncing sync
    sent: int  # row changes of this computer that were uploaded
    received: int  # row changes of other computers that were written to the list
    outdated: int  # row changes of other computers that were not, because this computer's row was newer

    def cells(self) -> tuple[str, ...]:
        """The texts of the entry's row in the table, in the order of HEADERS."""
        return (day_and_time(self.synced), TRIGGERS[self.reason], str(self.sent), str(self.received), str(self.outdated))


class SyncLog:
    """The log of a database."""

    def __init__(self, db: Database) -> None:
        """Create the table in the database if it is not there yet."""
        self._db = db
        with db.write() as tx:
            tx.execute(SCHEMA)

    def record(self, event: SyncEvent) -> None:
        """
        Add a sync to the log if it moved data: a sync that found nothing to send or receive is not logged. This is
        what dsqlite calls after each background sync (``Sync(on_sync=...)``), on its thread.
        """
        result = event.result
        if result.pushed or result.applied or result.superseded:
            with self._db.write() as tx:
                tx.execute(
                    "INSERT INTO sync_log (synced, reason, sent, received, outdated) VALUES (?, ?, ?, ?, ?)", (event.when, event.trigger, result.pushed, result.applied, result.superseded)
                )
                tx.execute("DELETE FROM sync_log WHERE id <= (SELECT MAX(id) FROM sync_log) - ?", (KEEP,))

    def entries(self) -> list[Entry]:
        """The logged syncs, newest first."""
        with self._db.read() as tx:
            rows = tx.execute("SELECT synced, reason, sent, received, outdated FROM sync_log ORDER BY id DESC").fetchall()
        return [Entry(*row) for row in rows]
