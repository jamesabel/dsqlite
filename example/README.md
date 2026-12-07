# Distributed "todo" list

A system tray application (PySide6) whose todo items are shared by every computer that runs it against the same
S3 bucket. Each item has a title, description, assignee, and created, modified and finished dates.

```
uv run --group example python -m example.todo
```

Run it from the root of the repository, on each computer. The first run asks for the preferences; give every computer the same bucket and list
name. AWS credentials must be configured. If the bucket does not exist, the application asks whether to create it
(in the region of the AWS profile), and says why if that fails, for example because the name is taken by another
AWS account. An item added, edited, finished or deleted on one computer appears on the others within a few seconds,
and the application keeps working offline: changes sync when the bucket is reachable again.

Closing the window leaves the application in the system tray; click the tray icon to show it again, and use the
tray menu to quit.

## Preferences

Open them from the **Preferences** button or the tray menu. A change takes effect at once: the database is reopened
and syncing restarts.

| Preference | Meaning |
|---|---|
| S3 bucket | The bucket (required) |
| List name | The name of the list in the bucket, so one bucket can hold several lists (default `todo`) |
| Database file | The local database file (default `<list name>.sqlite` in the per-user data directory, see below) |
| AWS profile | The AWS profile to use (default: the default credentials) |
| Poll interval | How often to look for other computers' changes when no notification arrives, in seconds, minutes or hours (default 60 seconds, from 5 seconds to 24 hours). Each look costs S3 requests. A change takes effect at once, without restarting the syncing |

If the preferences name another bucket or list for a database file that has already synced, the application starts
over with `dsqlite.start_over()`: the items stay and are sent to the new place as they are now, and the history of
their earlier changes is dropped.

They are stored with the [pref](https://pypi.org/project/pref/) library, in `dsqlite_todo.db` in the per-user
configuration directory (on Windows, `%LOCALAPPDATA%\<user name>\dsqlite_todo`: the application gives the local user
name where the platform's directories have an author level).

The default database file is in the per-user data directory that
[platformdirs](https://pypi.org/project/platformdirs/) gives for the application: on Windows
`%LOCALAPPDATA%\<user name>\dsqlite_todo`, on macOS `~/Library/Application Support/dsqlite_todo`, and on Linux
`~/.local/share/dsqlite_todo` (or under `$XDG_DATA_HOME`).

The status line at the bottom of the window says how the syncing is doing: syncing now, how long ago it last synced
and what for ("Synced 5 minutes ago (manual sync)": at startup, a scheduled check, a change on this or another
computer, or the **Sync** button), offline and retrying, or stopped and why, and whether this computer has changes
that have not been sent yet. To its right is
the bucket and list that are synced with, and this computer's replica id.

Times are shown in words: "just now" or "5 minutes ago" in the list (the date and time are in the tool tip) and the status line,
and "today 14:02:07" in the history. Sizes are shown the same way ("1.5 kB").

Only one instance runs at a time for each user of a computer. Starting the application again shows the window of the
one that is running, and the new one ends.

The application also remembers how it looked: the position and size of the window and of the history dialog, the tab
that was shown and the widths of the columns are kept with the preferences, and restored the next time it starts.

## AWS usage

The **AWS usage** tab shows what this computer's syncing has used of S3 since the application was started, with an
estimate of what each costs:

| Row | What it counts |
|---|---|
| Uploads | The objects written to the bucket, and their size |
| Downloads | The objects read from the bucket, and their size |
| Bucket listings | The requests that look for other computers' changes |
| Upload checks | The requests that read back what an upload wrote |
| Total | The four rows above |
| Storage, per month | What the list holds in the bucket, from every computer, and what keeping it costs each month |

The storage is a monthly rate, so it is not in the total. It is measured in the background: at the start, after each
upload or download, and every ten minutes (a measurement is itself a bucket listing). The numbers are dsqlite's
`Sync.usage` and `Sync.stored()`; the estimates use list prices of S3 Standard in us-east-1 (in `usage.py`) and
leave out the free tier and the notifications (SNS, SQS and DynamoDB), so the AWS bill is what counts.

The application always notifies the other computers of its changes, which uses SNS, SQS and DynamoDB as well as S3,
so the AWS credentials need access to those too. Changes then arrive within seconds. For a notification that does
not arrive, the application also looks for changes at the poll interval of the preferences: once a minute unless
changed, since every look costs S3 requests.

## Sync log

The **Sync log** tab lists the syncs of this computer that moved data, newest first: when it was, what made it sync
(a change on this computer or on another, a scheduled check, a manual sync, or the start of the application), and
how many changes of items it sent and received. A sync that found nothing to send or receive is not listed.
"Received but outdated" counts changes from other computers that were not applied, because this computer had a newer
change of the same item.

A check of the database (**DB check**) and a clearing of the list (**Clear**, on this computer or on another) are
listed too, each with its result in the last column: what the check found, or how the clearing went.

dsqlite reports each background sync to the function given as `Sync(..., on_sync=...)`. The application keeps the
ones that moved data in a table of the local database that is not synced, so each computer has its own log, which is
still there the next time the application starts. It keeps the newest 500.

## DB check

The **DB check** button checks that this computer's database and the bucket are consistent, with dsqlite's
`Sync.check()`: the database file itself, every item against what dsqlite has recorded of it, and what this
computer and the bucket have of each other. The check runs in the background, and a message shows what it found.
If the bucket can not be reached, the database is checked alone and the message says so.

## Clear

The **Clear** button deletes the entire list, after asking: every item, on every computer, with its history and
everything the bucket holds of the list. dsqlite's way of throwing everything away is a schema change, and the
schema does not have to be another one for it: the application gives the list its next version, starts over
(`dsqlite.start_over()`) with an empty table, and calls `Sync.change_schema()`, which writes the new version to the
bucket and deletes all that was synced before (`Session.clear()` in `session.py`). The other computers' syncing
stops at its next sync because the bucket has a newer version (`SchemaMismatchError`); each then clears its own list,
starts over as that version and says that the list was cleared on another computer (`Session.follow()`). The version
is kept in a table of the local database that is not synced.

## Logging

The application logs with [Balsa](https://pypi.org/project/balsa/) to `dsqlite_todo.log` in the per-user log
directory (on Windows, `%LOCALAPPDATA%\<user name>\dsqlite_todo\Logs`). As a GUI application it writes nothing to stdout or
stderr: what would go there, including Qt's own messages and uncaught exceptions, goes to the log, and Balsa shows
an error in a dialog box.

## The code

The application is the package `example/todo`:

| Module | What is in it |
|---|---|
| `constants.py` | The application's name and the synced table |
| `times.py` | Times as stored (UTC), and as shown in words with [humanize](https://pypi.org/project/humanize/) |
| `store.py` | `TodoStore`, the todo table: plain msqlite |
| `preferences.py` | `TodoPreferences` and the default database file |
| `session.py` | `Session`: the local database and its `dsqlite.Sync` |
| `errors.py` | What a request to the bucket can raise, which the application reports and carries on from |
| `bucket.py` | Creating the bucket when syncing found that it does not exist |
| `logs.py` | Logging with Balsa |
| `instance.py` | `SingleInstance`: one running instance per user of a computer |
| `storage.py` | `StorageMeter`: what the list holds in the bucket, measured in the background |
| `check.py` | `DatabaseCheck`: the check of the database and the bucket, made in the background, and what it found in words |
| `status.py` | The sync status line: how the syncing is doing, in words |
| `usage.py` | The AWS usage and storage as rows of numbers, sizes and estimated costs |
| `sync_log.py` | `SyncLog`: the syncs that moved data, and the checks and clearings, kept in a local table |
| `widgets.py` | What the user interface shares: a read-only table, `TableTab` (a tab that is one, with a note), a form dialog, and saving and restoring positions and column widths |
| `dialogs.py`, `usage_tab.py`, `log_tab.py`, `window.py` | The user interface |
| `app.py`, `__main__.py` | The application and its system tray icon |

## What it shows

- `TodoStore` (`store.py`) is plain msqlite code with no reference to dsqlite. Syncing is added by the `Sync(...)`
  and `sync.start()` lines in `Session` (`session.py`).
- The window shows other computers' changes simply by rereading the local table on a timer.
- Items use a version 7 UUID primary key (`dsqlite.uuid7()`), so items created on different computers never collide.
- The selected item is the one whose box, in the first column, is checked. Check a box or click anywhere in a row
  to select it; uncheck the box to select nothing. **Edit**, **Finish / reopen**, **Delete** and **History** act
  on the selected item, and are disabled while none is selected.
- **Sync** syncs now instead of at the next poll. It is disabled while syncing has stopped.
- **DB check** checks the database and the bucket against each other, and **Clear** deletes the entire list (see above).
- **History** lists every recorded write of the selected item, from any computer, and restores an earlier state.
- If two computers edit the same item, the later edit wins as a whole row.
- `TodoPreferences` is a `pref.Pref` subclass: assigning to an attribute writes it to the preferences database.
