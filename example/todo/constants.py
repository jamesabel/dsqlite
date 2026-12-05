"""The application's names, what it syncs, and the texts used in more than one place."""

import getpass

APPLICATION_NAME = "dsqlite_todo"  # of the preferences, the log and its logger, and the per-user directories
APPLICATION_AUTHOR = getpass.getuser()  # the local user: where the platform's per-user directories have an author level (Windows), it is the user
APPLICATION_TITLE = "Todo"  # what the user sees: the window, its message boxes and the system tray icon

TABLE = "todo"  # the one synced table
POLL_S = 60.0  # seconds between looking for other computers' changes when no notification arrives; each look costs S3 requests

SYNC_STOPPED = "Syncing has stopped. Local changes are still saved."
