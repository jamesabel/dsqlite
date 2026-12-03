# Distributed "todo" list

A system tray application (PySide6) whose todo items are shared by every computer that runs it against the same
S3 bucket. Each item has a title, description, assignee, and created, modified and finished dates.

```
uv run --group example python example/todo.py
```

Run it on each computer. The first run asks for the preferences; give every computer the same bucket and list
name. The bucket must already exist, and AWS credentials must be configured. An item added, edited, finished or
deleted on one computer appears on the others within a few seconds, and the application keeps working offline:
changes sync when the bucket is reachable again.

Closing the window leaves the application in the system tray; click the tray icon to show it again, and use the
tray menu to quit.

## Preferences

Open them from the **Preferences** button or the tray menu. A change takes effect at once: the database is reopened
and syncing restarts.

| Preference | Meaning |
|---|---|
| S3 bucket | The bucket (required) |
| List name | The name of the list in the bucket, so one bucket can hold several lists (default `todo`) |
| Database file | The local database file (default `~/.dsqlite_todo/<list name>.sqlite`) |
| AWS profile | The AWS profile to use (default: the default credentials) |
| Notify other computers | On by default. Off uses S3 only and polls every 10 seconds, instead of also using SNS, SQS and DynamoDB |

They are stored with the [pref](https://pypi.org/project/pref/) library, in `dsqlite_todo.db` in the per-user
configuration directory (on Windows, `%LOCALAPPDATA%\abel\dsqlite_todo`).

## What it shows

- `TodoStore` is plain msqlite code with no reference to dsqlite. Syncing is added by the `Sync(...)` and
  `sync.start()` lines in `Session`.
- The window shows other computers' changes simply by rereading the local table on a timer.
- Items use a version 7 UUID primary key (`dsqlite.uuid7()`), so items created on different computers never collide.
- **History** lists every recorded write of the selected item, from any computer, and restores an earlier state.
- If two computers edit the same item, the later edit wins as a whole row.
- `TodoPreferences` is a `pref.Pref` subclass: assigning to an attribute writes it to the preferences database.
