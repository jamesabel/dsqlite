"""The local database and its sync. This is all the syncing there is in the application."""

from msqlite import Database

from dsqlite import Sync

from .constants import TABLE
from .preferences import TodoPreferences
from .storage import StorageMeter
from .store import TodoStore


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
        self.sync = Sync(self.db, preferences.bucket, preferences.list_name, [TABLE], poll_s=preferences.poll_s, profile_name=preferences.profile_name())
        self.sync.start()  # push local changes and pull the other computers' from now on, in the background
        self.storage = StorageMeter(self.sync)  # what the list holds in the bucket, for the usage tab
        self.storage.start()

    def close(self) -> None:
        """Stop syncing and close the database."""
        self.storage.stop()
        try:
            if self.sync.failure is None:  # a failure has ended the background thread already, and the window has shown it
                self.sync.stop()
        finally:
            self.db.close()
