# Changelog

## 0.1.0 (unreleased)

### Added

- `Sync`: row-level last-write-wins sync of the tables of an `msqlite.Database` through an S3 bucket.
- Change capture by SQL triggers, with a hybrid logical clock stamp and the full row image of every write.
- Write-once change objects, pushed whole transactions at a time and applied one object per transaction.
- Snapshots, for starting a new replica without replaying every change.
- `history()` and `restore()` for the past states of a row.
- `uuid7()`: version 7 UUIDs for primary keys, on every supported Python.
- Background sync, with push notifications between replicas through awsimple `Pub`/`Sub`.
- `example/todo.py`: a distributed todo list as a PySide6 system tray application.
