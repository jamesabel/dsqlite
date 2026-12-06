"""The application's names, what it syncs, and the texts used in more than one place."""

import getpass

APPLICATION_NAME = "dsqlite_todo"  # of the preferences, the log and its logger, and the per-user directories
APPLICATION_AUTHOR = getpass.getuser()  # the local user: where the platform's per-user directories have an author level (Windows), it is the user
APPLICATION_TITLE = "Todo"  # what the user sees: the window, its message boxes and the system tray icon

TABLE = "todo"  # the one synced table
DEFAULT_POLL_S = 60  # the poll interval preference until the user changes it (dsqlite has no default: it is the application's to choose)
POLL_UNITS = {"seconds": 1, "minutes": 60, "hours": 60 * 60}  # the units the poll interval can be entered in, and their seconds
MIN_POLL_S = 5  # the shortest poll interval that can be entered: each look for changes costs S3 requests
MAX_POLL_S = 24 * 60 * 60  # the longest

SYNC_STOPPED = "Syncing has stopped. Local changes are still saved."
