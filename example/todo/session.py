"""The local database and its sync. This is all the syncing there is in the application."""

import logging

from msqlite import Database

from dsqlite import Sync, TargetChangedError, start_over

from .constants import APPLICATION_NAME, TABLE
from .preferences import TodoPreferences
from .storage import StorageMeter
from .store import TodoStore
from .sync_log import SyncLog

log = logging.getLogger(APPLICATION_NAME)


class Session:
    """
    The local database and its sync, opened from the preferences and syncing in the background until closed.

    :param preferences: which database file, bucket, list, AWS profile and poll interval
    """

    def __init__(self, preferences: TodoPreferences) -> None:
        path = preferences.database_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = Database(path)
        self.store = TodoStore(self.db)
        # Everything dsqlite needs: which table to sync, and where. It notifies the other computers of each push, so
        # they pull within seconds; the poll interval is for a notification that does not arrive.
        # dsqlite tells the log of each background sync (on_sync), and the log keeps those that moved data.
        self.log = SyncLog(self.db)
        try:
            self.sync = self._new_sync(preferences)
        except TargetChangedError as e:
            # The preferences now name another bucket or list for this database file. What dsqlite recorded belongs
            # to the old one, so it starts over: the items stay, and are sent to the new place as they are now.
            log.warning(f"starting over: {e}")
            start_over(self.db)
            self.sync = self._new_sync(preferences)
        self.sync.start()  # push local changes and pull the other computers' from now on, in the background
        self.storage = StorageMeter(self.sync)  # what the list holds in the bucket, for the usage tab
        self.storage.start()

    def _new_sync(self, preferences: TodoPreferences) -> Sync:
        """The Sync of the database with the bucket and list of the preferences."""
        return Sync(self.db, preferences.bucket, preferences.list_name, [TABLE], poll_s=preferences.poll_s, on_sync=self.log.record, profile_name=preferences.profile_name())

    def close(self) -> None:
        """Stop syncing and close the database."""
        self.storage.stop()
        try:
            self.sync.stop()  # it does not raise: a fault that ended the syncing is in sync.failure, and the window has shown it
        finally:
            self.db.close()
