# Changelog

## Unreleased

### Added

- `start_over(db)`: removes everything dsqlite keeps in a database, so that the next `Sync` starts from scratch.
  It is how an application changes the schema of its synced tables or moves a database to another bucket or name.
- `TargetChangedError`: a `Sync` is created on a database that has synced with another bucket or name.

### Changed

- A remote change that violates a constraint of the local database no longer raises `sqlite3.IntegrityError` and
  ends the background thread. Its object waits (`SyncResult.held`, and a warning) and is tried again at each sync;
  the other replicas' changes are applied meanwhile, and it is applied in the same sync if it only needed one of
  those.
- A change of another schema raises `SchemaMismatchError` and is no longer held: a schema change needs a new start
  (`start_over()`), and dsqlite takes no other part in a migration. `SyncResult.held` now names the replicas whose
  changes wait for a local constraint.
- One replica's snapshot serves them all: a replica whose snapshot is due uploads none if another has uploaded one
  since it started counting, and replicas differ by up to a quarter of `snapshot_every` in when theirs is due.
  Every replica used to upload its own.

## 0.2.0 (2026-12-05)

### Added

- `Sync(..., on_sync=...)`: a function that is called with a `SyncEvent` (when, what made it sync, and its
  `SyncResult`) after each sync of the background thread.
- `Sync.poll_s` can be assigned while syncing, and takes effect in the wait in progress.
- `BucketNotFoundError`, raised when the bucket does not exist, however S3 says so.
- `example/todo`: a "Sync log" tab that lists the syncs that sent or received changes.

### Changed

- `Sync` has no default `poll_s` any more: the application gives one.
- `Sync.stop()` does not raise the fault that ended the background thread. `Sync.failure` and
  `Sync.raise_if_failed()` have it, now also after `stop()`, and leaving a `with` block raises it.
- A table with a unique index that is partial or on an expression is refused with `TableError`. A row replaced
  through such an index was not recorded as deleted.

- A new snapshot deletes the old ones but the newest two, which are what a bucket would mostly grow by. This needs
  the `s3:DeleteObject` permission; without it the snapshots stay, with a warning. Change objects are still never
  deleted.

### Fixed

- The first push of a run is announced to the other replicas once the notifications have started. It was not
  announced at all, so they found it at their next poll.
- `uuid7()` on Python 3.12 and 3.13 gives UUIDs that sort in the order they were made, also within a millisecond,
  as it does from 3.14.

## 0.1.0 (2026-12-05)

### Added

- `Sync`: row-level last-write-wins sync of the tables of an `msqlite.Database` through an S3 bucket.
- Change capture by SQL triggers, with a hybrid logical clock stamp and the full row image of every write.
- Write-once change objects, pushed whole transactions at a time and applied one object per transaction.
- Snapshots, for starting a new replica without replaying every change.
- `history()` and `restore()` for the past states of a row.
- `Sync.usage`: the S3 requests and bytes a `Sync` has used, which is what AWS charges for.
- `Sync.status`: how the background syncing is doing, for showing to a user.
- `Sync.wake()`: asks the background thread to sync now instead of at its next poll.
- `Sync.stored()`: the number and size of the objects a database holds in the bucket, which is what AWS charges
  storage for.
- `uuid7()`: version 7 UUIDs for primary keys, on every supported Python.
- Background sync, with push notifications between replicas through awsimple `Pub`/`Sub`.
- `example/todo`: a distributed todo list as a PySide6 system tray application, with the poll interval as a
  preference and a tab of the AWS usage and monthly storage with their estimated cost.

### Performance

- A write to a table with unique indexes besides its primary key searches those indexes for the rows it replaces,
  where it read the whole table. The triggers of such tables are recreated the next time a `Sync` is created.
- Putting triggers back on a table (after a schema change, for example) reads the table once to find the recorded
  rows that are gone, where it read it once per recorded row.
