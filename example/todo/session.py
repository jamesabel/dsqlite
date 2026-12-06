"""The local database and its sync. This is all the syncing there is in the application."""

import logging

from msqlite import Database

from dsqlite import Sync, TargetChangedError, Usage, start_over

from .constants import APPLICATION_NAME, TABLE
from .preferences import TodoPreferences
from .storage import StorageMeter
from .store import TodoStore
from .sync_log import SyncLog

log = logging.getLogger(APPLICATION_NAME)

# The version of the list that this database file syncs as, in a table of its own that is not synced. Clearing the
# list makes the next version (see Session.clear()).
VERSION_SCHEMA = "CREATE TABLE IF NOT EXISTS todo_list_version (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL)"


class Session:
    """
    The local database and its sync, opened from the preferences and syncing in the background until closed.

    :param preferences: which database file, bucket, list, AWS profile and poll interval
    """

    def __init__(self, preferences: TodoPreferences) -> None:
        self._preferences = preferences
        path = preferences.database_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = Database(path)
        self.store = TodoStore(self.db)
        with self.db.write() as tx:
            tx.execute(VERSION_SCHEMA)
            tx.execute("INSERT OR IGNORE INTO todo_list_version (id, version) VALUES (1, 1)")
        # Everything dsqlite needs: which table to sync, and where. It notifies the other computers of each push, so
        # they pull within seconds; the poll interval is for a notification that does not arrive.
        # dsqlite tells the log of each background sync (on_sync), and the log keeps those that moved data.
        self.log = SyncLog(self.db)
        self._usage_of_replaced_syncs = Usage()
        try:
            self.sync = self._new_sync()
        except TargetChangedError as e:
            # The preferences now name another bucket or list for this database file. What dsqlite recorded belongs
            # to the old one, so it starts over: the items stay, and are sent to the new place as they are now.
            log.warning(f"starting over: {e}")
            self._start_over(version=1)
            self.sync = self._new_sync()
        self._start()

    @property
    def version(self) -> int:
        """The version of the list that this database file syncs as."""
        with self.db.read() as tx:
            return int(tx.execute("SELECT version FROM todo_list_version").fetchone()[0])

    @property
    def usage(self) -> Usage:
        """What the syncing of this session has used of S3, by every Sync it has had."""
        return self._usage_of_replaced_syncs + self.sync.usage

    def _new_sync(self) -> Sync:
        """The Sync of the database with the bucket and list of the preferences, as the version of the list that the database has."""
        preferences = self._preferences
        return Sync(
            self.db,
            preferences.bucket,
            preferences.list_name,
            [TABLE],
            poll_s=preferences.poll_s,
            schema_version=self.version,
            on_sync=self.log.record,
            profile_name=preferences.profile_name(),
        )

    def _start(self) -> None:
        """Sync in the background from now on, and measure what the list holds in the bucket."""
        self.sync.start()  # push local changes and pull the other computers' from now on, in the background
        self.storage = StorageMeter(self.sync)  # what the list holds in the bucket, for the usage tab
        self.storage.start()

    def _stop(self) -> None:
        """Stop the background syncing and measuring."""
        self.storage.stop()
        self.sync.stop()  # it does not raise: a fault that ended the syncing is in sync.failure, and the window has shown it

    def _start_over(self, version: int) -> None:
        """Remove what dsqlite keeps in the database, so that the next Sync starts from scratch, as a version of the list."""
        start_over(self.db)
        with self.db.write() as tx:
            tx.execute("UPDATE todo_list_version SET version = ?", (version,))

    def _replace_sync(self, version: int, clear: bool) -> None:
        """Stop syncing, start over as a version of the list (without its items, if so), and make the Sync of that version. It is not started."""
        self._stop()
        self._usage_of_replaced_syncs += self.sync.usage
        if clear:
            self.store.clear()
        self._start_over(version)
        self.sync = self._new_sync()

    def clear(self) -> None:
        """
        Delete the entire list: every item, on every computer, and everything that was synced of it.

        dsqlite's way of throwing everything away is a schema change (Sync.change_schema()), and it does not need
        the schema to be another one: the list is given its next version, of which this computer is the first
        replica, and change_schema() deletes all that was synced under the versions before. The other computers
        learn of the new version at their next sync (see follow()).

        It asks the bucket first, so it raises, with nothing changed, if the bucket can not be reached.
        """
        newest = self.sync.global_schema()  # the version to go beyond, which another computer may have made
        self._replace_sync(max(self.version, 0 if newest is None else newest.version) + 1, clear=True)
        try:
            self.sync.change_schema()  # writes the new version to the bucket, and deletes what was synced before
        finally:
            self._start()  # if the change did not get made, the syncing stops for it, and follow() makes it

    def follow(self) -> bool:
        """
        The syncing has stopped because this computer's version of the list is not the one in the bucket
        (SchemaMismatchError). If the bucket has a later one, the list was cleared on another computer: clear it
        here too, and sync as that version. Otherwise it was cleared here and the bucket has not been told yet: tell
        it. Returns True if the list was cleared here. It asks the bucket, so it raises if that can not be reached.
        """
        newest = self.sync.global_schema()
        cleared = newest is not None and newest.version > self.version
        if newest is not None and cleared:
            self._replace_sync(newest.version, clear=True)
        else:
            self._stop()
        try:
            self.sync.change_schema()  # does nothing if the bucket has this version, and raises if this is another mismatch
        finally:
            self._start()
        return cleared

    def close(self) -> None:
        """Stop syncing and close the database."""
        try:
            self._stop()
        finally:
            self.db.close()
