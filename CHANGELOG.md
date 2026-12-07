# Changelog

## Unreleased

### Fixed

- A database that joined with rows which the other replicas had newer writes of, and that wrote nothing after
  it, kept every replica from forgetting deletes until it did write: it said that it had pushed a change which it
  never sends.
- `Sync.retire()` is counted in `Sync.usage` like any other upload.

### Changed

- `Sync.retire()` raises `ValueError` for a replica id that has not synced the database, instead of recording a
  retirement that retires nothing.
- `Sync(...)` refuses a `local_poll_s` that is not greater than 0 and a negative `snapshot_every` with
  `ValueError`, and says what is wrong with its arguments before it does anything to the database.
- The code is in more modules, with what was repeated in one place each (the requests to S3, the keys of the
  bucket, the reads and writes of dsqlite's own state, what a refusal by AWS means). The triggers and the objects
  in the bucket are unchanged. `ReplicaIdConflictError`, `BucketNotFoundError` and `FormatError` are imported
  from `dsqlite` as before.
- The stress test syncs a large database: rows of 1 to 2 MiB, so that snapshots are in several parts and a new
  replica starts from one. The tests share more helpers.
- The stress test that has the replicas write and sync at once runs each in a process of its own (8, or
  `DSQLITE_STRESS_PROCESSES`) instead of a thread, and `DSQLITE_STRESS_STATUS=1` shows a status line while the
  stress test runs.

## 0.4.0 (2026-12-06)

Every computer must run this version: an earlier dsqlite stops with `FormatError` when it reads what this one
writes (object format 2), because it would not notice that change objects are deleted.

### Added

- `Sync(..., keep_changes_s=...)`, default 30 days. A new snapshot deletes the change objects that it and the
  snapshot before it include and that are older than that, so a bucket holds two snapshots and the recent changes
  instead of every write ever made. `None` deletes none, as before. Use the same value on every replica.
- A replica that has not pulled for half of `keep_changes_s` starts from the newest snapshot again, as a new
  replica does, so it can still be away for any time. Its own rows, unpushed changes and history stay.
- A replica forgets that a row was deleted once the delete is older than `keep_changes_s` and every replica has
  applied it, so deleted rows no longer stay in the local state and in every snapshot for ever. Each replica writes
  what it has applied to the bucket (`<name>/acks/...`), about once a day. The history keeps the delete.
- `Sync.retire(replica)` for a replica that will not sync again, which would otherwise keep the others from
  forgetting deletes, `Sync.peers()` (`Peer`) to see which replicas there are and when each last acked, and
  `RetiredError`, which a retired replica raises if it syncs.

### Changed

- A snapshot is uploaded and applied in parts of about 8 MB (`<name>/snapshot-parts/...`), so a database need not
  fit in memory to be uploaded or to start a replica. Snapshots written by earlier versions are still read. A
  replica that starts from a snapshot applies it a part at a time, no longer in one transaction.
- `Sync.history(..., full=True)` finds in the bucket what has not been deleted there: the changes of the last
  `keep_changes_s` at least. The history in the local database is unchanged.
- `Sync.check()` does not report a change whose object was deleted, if the newest snapshot has it or a later write
  of its row.
- A database file that was copied is also detected (`ReplicaIdConflictError`) when it starts from a snapshot that
  has changes of its replica id beyond what it has pushed.
- The first sync after the update reads the newest snapshot once on every replica.
- A replica registers in the bucket at its first sync, no longer at its first push, so one that only reads is
  known to the others.
- A database that is new to the bucket pulls before it pushes for the first time. Once replicas have begun to
  forget deletes, a row it has from more than `keep_changes_s` ago that the bucket does not know is added as a write of that moment, and its earlier
  writes that the bucket's state has beaten are kept in its history and not pushed.
- `Sync.new_replica_id()` makes the copy pull everything again, as a new replica.

### Fixed

- A replica that had just started for the first time (or started over) missed the notifications of what its peers
  pushed until it had subscribed, and found those changes only at its next poll. The background thread now
  publishes a notification for itself until one arrives, which says that its subscription delivers, and then syncs
  once more. `SyncEvent.trigger` and `SyncStatus.last_trigger` are `"start"` for that sync too.
- A snapshot uploaded by a replica that had pushed nothing named that replica among those whose changes it
  includes. A replica that started from it then had `Sync.check()` report a replica that is not registered in the
  bucket. (Found by the new stress test, `uv run pytest -m stress`.)
- About one replica in a thousand, and every replica of about one database in a thousand, could not use
  notifications: awsimple 9.5.0 raised `AssertionError` for a replica id or a bucket and name whose hash was short,
  which ended the background thread. dsqlite now needs awsimple 9.5.1, which has that fixed.

## 0.3.1 (2026-12-05)

### Added

- `NewerSchemaError`, `UnpublishedSchemaError`, `DifferentSchemaError` and `LocalSchemaVersionError`: a
  `SchemaMismatchError` is now one of these subclasses, which says which mismatch it is. `NewerSchemaError.version`
  is the version that the bucket has.
- `SyncStatus.held`: the replicas whose changes waited for a local constraint at the last sync.
- The first sync of each run deletes what is left in the bucket under earlier versions of the schema, which a
  program that still runs one of them may have written after the schema change. `Sync.check()` reports such
  objects. A version's schema in the bucket records the versions it replaced.

### Changed

- The order in which a table declares its columns is no longer part of the schema: replicas whose tables have the
  same columns in another order sync with each other.
- `Sync.snapshot()` pushes the local changes first, so that a snapshot holds no row that the bucket does not have
  as a change. A replica that started from such a snapshot had `Sync.check()` report it until the other pushed.
- A replica of a schema version greater than 1 makes more listing requests at the first sync of each run: three for
  each earlier version it looks at (those that its version replaced, and version 1).

## 0.3.0 (2026-12-05)

### Added

- The bucket holds the one schema of a database's synced tables. The first replica to sync writes it, every other
  compares its own with it before pushing or pulling, and `Sync.global_schema()` reads it.
- `Sync(..., schema_version=...)`: the application's version of that schema. A schema change is the next version;
  its replicas sync apart from the earlier ones (under `<name>/v<version>/` in the bucket), and a replica of an
  earlier version raises `SchemaMismatchError` at its next sync.
- `Sync.change_schema()`: the one way a schema change reaches the bucket. It writes this `Sync`'s schema there as
  its version and deletes what was synced under the earlier ones. A sync never does that: with a version that the
  bucket does not have it raises `SchemaMismatchError`.
- A schema change deletes everything that was synced under the earlier versions from the bucket (their
  registrations, change objects, snapshots and schemas): it is useless from then on.
- A replica that is syncing while another changes the schema, and finds an object it had listed deleted, raises
  `SchemaMismatchError` like any replica of an earlier version, not S3's error for the missing object.
- `Sync.check()`: a scan and consistency check of the local database and the bucket, in both directions, for an
  application to call. It returns a `CheckResult` with a `CheckIssue` for each kind of inconsistency, and changes
  nothing. dsqlite does not run it by itself.
- The todo example has a **DB check** button, which shows what `Sync.check()` finds, and a **Clear** button, which
  deletes the entire list on every computer with `Sync.change_schema()`.
- `start_over(db)`: removes everything dsqlite keeps in a database, so that the next `Sync` starts from scratch.
  It is how an application changes the schema of its synced tables or moves a database to another bucket or name.
- `TargetChangedError`: a `Sync` is created on a database that has synced with another bucket or name.

### Changed

- A remote change that violates a constraint of the local database no longer raises `sqlite3.IntegrityError` and
  ends the background thread. Its object waits (`SyncResult.held`, and a warning) and is tried again at each sync;
  the other replicas' changes are applied meanwhile, and it is applied in the same sync if it only needed one of
  those.
- A replica whose schema is not the bucket's raises `SchemaMismatchError` before it pushes or pulls, so it can not
  write changes that the others can not apply. Changes of another schema are no longer held: a schema change needs
  a new version and a new start (`start_over()`), and dsqlite takes no other part in a migration.
  `SyncResult.held` now names the replicas whose changes wait for a local constraint.
- Each sync makes one more listing request, for the schema versions.
- Rows that a table already has when a `Sync` is first created on it are recorded as there before any synced write
  (a stamp of time 0), not as written at that moment. A replica that joins with rows of its own no longer
  overwrites what the others have synced since: their state of a row wins, and rows only it has are added.
- `Sync.snapshot()` checks the schema first, like `Sync.sync()`.
- A row that was deleted and then written again while dsqlite's triggers were not on its table (the table was
  left out of `tables` for a while) is recorded as written when the triggers return, and syncs. It was left out.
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
