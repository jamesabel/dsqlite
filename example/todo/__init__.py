"""
A distributed "todo" list: a system tray application whose items are shared by every computer that runs it against
the same S3 bucket.

The list is an ordinary local SQLite table. dsqlite syncs it in the background, so the application only ever reads
and writes the local database, and it works offline. Run it on each computer, from the root of the repository, and
give each the same bucket and list name in its preferences:

    uv run --group example python -m example.todo

The preferences (asked for on the first run, then under Preferences) are kept with the pref library. Logging is done
with Balsa, to a log file: as a GUI application it writes nothing to stdout or stderr.

The modules, from the data outwards:

- ``constants``: the application's name and what it syncs
- ``times``: times as stored, and as shown in words with humanize
- ``store``: the todo table (plain msqlite, nothing about syncing)
- ``preferences``: the stored preferences and the default database file
- ``session``: the local database and its ``dsqlite.Sync``, which is all the syncing there is
- ``errors``: what a request to the bucket can raise
- ``bucket``: creating the S3 bucket when syncing found that it does not exist
- ``logs``: logging with Balsa
- ``instance``: one running instance per user, which a second start shows
- ``storage``: what the list holds in the bucket, measured in the background
- ``check``: the check of the database and the bucket, made in the background, and what it found in words
- ``status``: how the syncing is doing, in words, for the status line
- ``usage``: what the syncing has used of AWS and what the bucket holds, and an estimate of their cost
- ``sync_log``: the syncs that moved data, kept in a local table
- ``widgets``: what the user interface shares (a read-only table, a tab that is one, a form dialog, saving and restoring where things are)
- ``dialogs``, ``usage_tab``, ``log_tab`` and ``window``: the user interface
- ``app``: the application and its system tray icon
"""
