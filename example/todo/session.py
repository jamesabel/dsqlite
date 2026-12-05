"""The local database and its sync. This is all the syncing there is in the application."""

from msqlite import Database

from dsqlite import Sync

from .constants import POLL_S, TABLE
from .preferences import TodoPreferences
from .store import TodoStore


class Session:
    """
    The local database and its sync, opened from the preferences and syncing in the background until closed.

    :param preferences: which database file, bucket, list and AWS profile
    """

    def __init__(self, preferences: TodoPreferences) -> None:
        path = preferences.database_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = Database(path)
        self.store = TodoStore(self.db)
        # Everything dsqlite needs: which table to sync, and where. It notifies the other computers of each push, so
        # they pull within seconds; the poll interval is for a notification that does not arrive.
        self.sync = Sync(self.db, preferences.bucket, preferences.list_name, [TABLE], poll_s=POLL_S, profile_name=preferences.profile_name())
        self.sync.start()  # push local changes and pull the other computers' from now on, in the background

    def close(self) -> None:
        """Stop syncing and close the database."""
        try:
            if self.sync.failure is None:  # a failure has ended the background thread already, and the window has shown it
                self.sync.stop()
        finally:
            self.db.close()
