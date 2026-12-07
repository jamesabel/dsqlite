![Tests](https://github.com/jamesabel/dsqlite/actions/workflows/tests.yml/badge.svg)
![Coverage](https://img.shields.io/endpoint?url=https://gist.githubusercontent.com/jamesabel/0aa11c6523cdc90977793abbd030afdd/raw/coverage.json)
![Publish to PyPI](https://github.com/jamesabel/dsqlite/actions/workflows/publish.yml/badge.svg)
![PyPI downloads](https://img.shields.io/pypi/dm/dsqlite)
![Python versions](https://img.shields.io/pypi/pyversions/dsqlite)
![License](https://img.shields.io/github/license/jamesabel/dsqlite)

# dsqlite

Row-level last-write-wins sync of a local SQLite database through an S3 bucket, built on
[msqlite](https://github.com/jamesabel/msqlite) and [awsimple](https://github.com/jamesabel/awsimple).
No service runs anywhere: the bucket is the only thing the replicas share.

- **Local first.** Your reads and writes touch only the local file. They never wait for the network and work offline.
- **Converges.** Every replica ends up with the same rows.
- **Newest write wins**, per row. Writes are ordered by a hybrid logical clock, with ties broken by replica id.
- **Atomic.** A local transaction is pushed whole, and a peer applies each pushed object in one transaction.
- **Crash safe.** A crash loses no committed local change, and bucket objects are written once and never changed.
  What is deleted is what a snapshot has replaced (older snapshots, and change objects once they are old enough),
  and everything from before a schema change.
- **History.** Every write of every row is kept in the local database, so an earlier state of a row can be restored.

## Install

```
pip install dsqlite
```

or `uv add dsqlite`. It needs Python 3.12 or later, and installs [msqlite](https://github.com/jamesabel/msqlite) and
[awsimple](https://github.com/jamesabel/awsimple) with it. AWS credentials come from the usual AWS configuration.

## Quick start

```python
from msqlite import Database
from dsqlite import Sync

db = Database("app.sqlite")
with db.write() as tx:
    tx.execute("CREATE TABLE IF NOT EXISTS files (path TEXT PRIMARY KEY, size INTEGER, digest BLOB)")

sync = Sync(db, bucket="my-bucket", name="app", tables=["files"], poll_s=60)  # no network request yet

with db.write() as tx:  # use the database exactly as before
    tx.execute("INSERT INTO files VALUES ('a.txt', 12, NULL)")

result = sync.sync()  # push local changes, pull and apply the other replicas'
print(result.pushed, result.applied)
```

To keep syncing in the background:

```python
with sync:  # or sync.start() ... sync.stop()
    ...     # local writes are pushed about a second later; peers' pushes arrive by notification
```

Run the same code against the same bucket and `name` on each machine. The bucket must already exist.

`poll_s` is how often, in seconds, the background thread looks for the other replicas' changes when no notification
arrives. It has no default, because each look costs S3 requests: with notifications it is only a fallback and can be
long. Assign `sync.poll_s` to change it while syncing.

A complete application, a todo list in the system tray shared between computers, is in [example/](example/README.md).

## How it works

`Sync` installs triggers on each synced table. A trigger stamps each row write and records it, with the full row,
in dsqlite's own tables inside your database (all named `dsqlite_...`). The triggers are plain SQL, so writes made
through any connection are captured, including ones that do not go through msqlite.

A push uploads the recorded local changes as one compressed JSON object. A pull lists each peer's objects after the
last one applied and applies them: a change is written to its table only if its stamp is greater than the row's
current stamp, and is added to the history either way.

```
<name>/schemas/<version>.json.gz                 the schema of the synced tables, one per version (see Schema changes)
<name>/replicas/<replica id>.json.gz             one per replica, so peers can find each other
<name>/replicas/<replica id>.retired.json.gz     a replica that was retired (see Deleted rows)
<name>/changes/<replica id>/<first seq>.json.gz  one per push
<name>/snapshots/<time>-<replica id>.json.gz     a snapshot: full state, for starting a replica from
<name>/snapshot-parts/<time>-<replica id>/<number>.json.gz   the rows of that snapshot, in parts of about 8 MB
<name>/acks/<replica id>/<time>.json.gz          what a replica has applied, for forgetting deletes (see below)
```

Everything but the schemas is under `<name>/v<version>/` instead of `<name>/` for a schema version after the first.
An object is gzipped JSON, written once and never changed.

A snapshot is uploaded every
`snapshot_every` change objects (default 1000, counted across runs of the application) or by `sync.snapshot()`,
which pushes the local changes first.
One replica's snapshot serves them all: a replica that finds one due first looks whether another has uploaded one
since it started counting, and replicas differ a little in when theirs is due. A new replica starts from the newest snapshot
and reads only the change objects after it. A snapshot is a copy of the whole database, so each new one deletes the
old ones but the newest two: nothing reads them, and they would be most of what the bucket costs to keep. It is
written and read a part at a time, so a database need not fit in memory to be uploaded or to start a new replica.

A new snapshot also deletes the change objects that it and the one before it include, once they are older than
`keep_changes_s` (default 30 days; `None` deletes none). So the bucket holds two snapshots and the changes of about
the last 30 days, not every write ever made. A replica may still be away for any time: one that has not pulled for
half of `keep_changes_s` starts from the newest snapshot again, as a new replica does, and keeps its own rows and
history. Use the same `keep_changes_s` on every replica.

## Deleted rows

A replica remembers that a row was deleted, so that an older write of the row that arrives later does not bring it
back. It forgets once that cannot happen any more: when the delete is older than `keep_changes_s` and every replica
has applied it. To know that, each replica writes to the bucket what it has applied, about once a day (an "ack";
`keep_changes_s / 30`), when it has synced with nothing left to push or pull. A snapshot then no longer has the
deleted row either.

Every replica counts, from its first sync, also one that only reads. So one that never syncs again keeps all the
others from forgetting any delete made since it last did. Retire it:

```python
for peer in sync.peers():  # every replica the bucket knows: its id, whether it is retired, and when it last acked
    print(peer.replica, peer.retired, peer.acked)

sync.retire(replica_id)  # the others no longer wait for it
```

`retire()` raises `ValueError` for an id that has not synced the database, so a mistyped id does not pass for a
retirement.

A retired replica that does sync again raises `RetiredError`. To rejoin, its application calls `start_over(db)`
and syncs as a new replica.

A database that is new to the bucket (a first sync, after `start_over()`, or after `new_replica_id()`) pulls before
it pushes for the first time. A row it has from more than `keep_changes_s` ago (or that was there before dsqlite
recorded its writes) and that the bucket does not know, neither as a row nor as a delete, is added to the others as
a write of that moment, also if they had once deleted it and have forgotten. So before a retired or long unused
database rejoins, delete from it what should not come back. What it wrote more recently keeps its stamp: no delete
that is forgotten can be later.

## History

```python
for change in sync.history("files", "a.txt"):  # oldest first; a tuple for a composite primary key
    print(change.stamp, change.op, change.row)

sync.restore("files", "a.txt", change.stamp)  # writes that state back as a new local write, which then syncs
```

A replica that started from a snapshot holds history from that point on. `sync.history(..., full=True)` also reads
every change object in the bucket, which has those of the last `keep_changes_s` at least.

## Checking

`sync.check()` scans the local database and the bucket and checks that they are consistent, in both directions. It
changes nothing, and dsqlite never runs it by itself: an application calls it when it wants to know, for example
from a button or after restoring a backup.

```python
result = sync.check()
if not result.ok:
    for issue in result.issues:
        print(issue)  # e.g. bucket: changes that this replica has pushed are not in the bucket (table "files", 1, e.g. 'x')
```

- The local database: SQLite's integrity check, the change-capture triggers, and every row of the synced tables
  against what is recorded of it.
- The bucket against the local database: the schema, every change this replica has pushed, and every change of
  another replica that the local history has (or, for one whose change object is deleted, the newest snapshot).
- The local database against the bucket: no change of this replica in the bucket that the local history lacks (a
  database file restored from a backup), and no row older than a change that has been applied.

Each `CheckIssue` says where the fault is (`local` or `bucket`), what it is, and for which table and rows. What is
only waiting to be pushed or pulled is counted (`unpushed`, `unpulled`), not reported as an issue. The check reads
the synced tables whole and every change object in the bucket, so it is slow and costs requests for a large
database, and syncing waits while it runs. `sync.check(bucket=False)` checks the local database alone, with no
request.

## Notifications and AWS permissions

While the background thread runs, each push is announced through awsimple `Pub`/`Sub`, so peers pull within
seconds instead of waiting for the next poll (`poll_s`). This uses SNS, SQS and a DynamoDB table in
addition to S3, and the credentials need access to them. With `Sync(..., notifications=False)` only S3 is used
(`s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket`, `s3:GetBucketLocation`) and peers are found by
polling. Without `s3:DeleteObject` syncing works as before, but old snapshots, old change objects, and what was synced
under earlier schema versions, stay in the bucket, with a warning.

A replica only gets the notifications published after it has subscribed, which it does in its first run (and
after `start_over()`, which makes it a new replica). So each run it publishes a notification for itself until one
arrives, and then syncs once more (as a second `start`): that finds what the peers pushed before it was listening,
which would otherwise wait for the next poll.

Credentials come from the usual AWS configuration, or pass `profile_name`, `aws_access_key_id`,
`aws_secret_access_key` and `region_name`.

Each sync also lists the schema versions in the bucket (one more listing request), which is how a running replica
learns that the schema has changed.

`sync.wake()` asks the background thread to sync now instead of at its next poll, for a "sync now" button. It
returns at once.

`sync.status` says how the background syncing is doing, for a status line: whether it is running and syncing right
now, when it last synced and what made it sync then (its start, the poll interval, a notification, a local change
or `wake()`), whether local changes are waiting to be pushed, which replicas' changes wait for a local constraint
(`held`), and what the problem is if there is one (offline or refused for now, which is retried, or the fault that
stopped it).

`Sync(..., on_sync=function)` has the function called with a `SyncEvent` after each sync of the background thread
that reached the bucket: when it was, what made it sync, and its `SyncResult` (the changes pushed, applied and
superseded, all zero if it found no change). It is for keeping a log of the syncs. The function is called on the
background thread, so it should be quick, and an exception it raises stops the syncing like any other fault.

## Usage and cost

`sync.usage` is what the `Sync` has used of S3 that AWS charges for, since it was created, on every thread:

```python
usage = sync.usage
usage.uploads, usage.uploaded_bytes      # objects written, and their (compressed) size
usage.downloads, usage.downloaded_bytes  # objects read, and their size: what data transfer out is charged for
usage.tier1_requests                     # requests priced as PUT/LIST: the uploads and the bucket listings
usage.tier2_requests                     # requests priced as GET: the downloads and the checks of what was written
```

It has no prices, which differ by region and change, and it does not count the notifications (SNS, SQS and
DynamoDB). Two `Usage` values add up with `+`.

`sync.stored()` asks S3 what the database holds in the bucket, from every replica, which is what AWS charges storage
for:

```python
stored = sync.stored()
stored.objects, stored.size              # the number of objects, and their (compressed) size in bytes
```

The [todo example](example/README.md) turns both into estimated costs.

## Schema changes

- The synced tables have exactly one schema, on every replica, and the bucket holds it: the first replica to sync
  writes it there (the columns of each table with their types, NOT NULL, defaults and primary key, and the
  `CREATE TABLE` statement), and every other replica compares its own with it before it pushes or pulls anything.
  The order in which a table declares its columns is not part of it. `sync.global_schema()` reads it.
- dsqlite takes no part in a migration. An application that changes the schema gives the new one the next
  `schema_version` (1 unless given), and starts over, on every computer: it changes its tables, calls
  `dsqlite.start_over(db)`, which removes everything dsqlite keeps in the database (its triggers and tables, with
  the history and the replica id) and leaves the application's tables alone, creates its `Sync` with the new
  version, and calls `sync.change_schema()`. The version only has to be greater than the one before, so a computer
  that was away for several schema changes goes straight to the newest.
- `sync.change_schema()` is the only thing that makes a schema change in the bucket. On the first computer to call
  it, it writes the new schema there and deletes everything that was synced under the earlier versions:
  registrations, change objects, snapshots and the earlier schemas. On the others, which find the version there
  with the same columns, it does nothing. `sync.sync()` and the background thread never make a schema change: a
  `Sync` whose version the bucket does not have raises `SchemaMismatchError`, so a wrong `schema_version` alone
  deletes nothing. (The first replica ever to sync a database writes its schema without being asked: there is
  nothing to delete.) Call it before `sync.start()`: a background thread whose version the bucket does not have
  ends with `SchemaMismatchError`. It needs the bucket, so a computer that is offline when it migrates calls it
  again once it is online, and starts syncing after that.
- A schema change is the nuclear option, and how to get through one is up to the application. Everything that was
  synced before it is useless from then on. What carries over is only the rows that the application keeps in its
  tables. Schema changes should be rare, ideally never.
- A replica raises `SchemaMismatchError` when it syncs if its schema is not the bucket's. Which mismatch it is, and
  so what there is to do, is the subclass: `NewerSchemaError` (the bucket has a newer version, which is its
  `version`: another replica has changed the schema, and this one must change to it and start over),
  `UnpublishedSchemaError` (the bucket does not have this version: `change_schema()` makes the change),
  `DifferentSchemaError` (other tables or columns under the same version) and `LocalSchemaVersionError` (the local
  database has synced under another version and has not started over). If two replicas publish a new version at
  the same time, the first one written stands and the other is compared with it.
- A program that still runs an earlier version when the schema changes may write under that version's keys after
  they were deleted, and a program with dsqlite 0.2.0 does not look at the schema at all. Nothing reads what they
  write, and the first sync of each run of a replica of the current version deletes it. Update every program to a
  dsqlite that has the schema in the bucket before the first schema change.

## Reference

Everything is imported from `dsqlite`. The docstrings have the details.

`Sync(db, bucket, name, tables, *, poll_s, ...)` makes no network request. Its arguments:

| Argument | Default | Meaning |
|---|---|---|
| `db` | | The application's `msqlite.Database` |
| `bucket` | | An existing S3 bucket |
| `name` | | The name of the database in the bucket, the same on every replica. Several databases can share a bucket |
| `tables` | | The tables to sync. Each needs a declared primary key |
| `poll_s` | required | Seconds between background looks for the other replicas' changes when no notification arrives. Can be assigned while syncing |
| `schema_version` | `1` | The application's version of the schema of the synced tables (see Schema changes) |
| `notifications` | `True` | Announce each push to the other replicas, and listen for theirs (SNS, SQS and DynamoDB) |
| `local_poll_s` | `1.0` | Seconds between background looks for local changes to push |
| `snapshot_every` | `1000` | Upload a snapshot after about this many change objects; `0` for never |
| `keep_changes_s` | 30 days | How long change objects stay in the bucket at least, and deleted rows are remembered; `None` for ever. The same on every replica |
| `on_sync` | `None` | A function called with a `SyncEvent` after each background sync that reached the bucket |
| `profile_name`, `aws_access_key_id`, `aws_secret_access_key`, `region_name` | `None` | AWS credentials and region, instead of the default configuration |

What a `Sync` does:

| | |
|---|---|
| `sync()` | Push and pull once. Returns a `SyncResult` (`pushed`, `applied`, `superseded`, `held`) |
| `start()`, `stop()`, `with sync:` | Sync in the background, and stop |
| `wake()` | Ask the background thread to sync now |
| `status` | A `SyncStatus`: how the background syncing is doing |
| `failure`, `raise_if_failed()` | The exception that ended the background thread, if one did |
| `poll_s` | The poll interval, which can be assigned |
| `replica` | This database's replica id |
| `history(table, pk, full=False)` | Every recorded write of a row, as `Change`s, oldest first |
| `restore(table, pk, stamp)` | Write an earlier state of a row back, as a new write |
| `snapshot()` | Upload a snapshot now. Returns its key |
| `check(bucket=True)` | Compare the local database and the bucket. Returns a `CheckResult` |
| `peers()`, `retire(replica)` | The replicas that the bucket knows (`Peer`), and retiring one that will not sync again |
| `usage`, `stored()` | What this `Sync` has used of S3 (`Usage`), and what the database holds in the bucket (`Stored`) |
| `global_schema()`, `change_schema()` | The schema that the bucket has (`GlobalSchema`), and making this one's the schema of the database |
| `new_replica_id()` | A new replica id, for a database file that was copied |

Besides `Sync` there are two functions: `start_over(db)` removes everything dsqlite keeps in a database, so that
it syncs as a new replica, and `uuid7()` makes a primary key that is unique wherever it is made.

A `Change` is one write of one row: `table`, `pk` (the primary key values), `op` (`"put"` or `"delete"`), `row`
(the column values, `None` for a delete), `stamp` and `origin` (`"local"` or `"remote"`). A `Stamp` is `wall_ms`,
`counter` and `replica`; stamps compare in that order, and the greatest stamp of a row wins.

Every exception of dsqlite's own is a `DSQLiteError`: `TableError`, `SchemaMismatchError` (always as
`NewerSchemaError`, `UnpublishedSchemaError`, `DifferentSchemaError` or `LocalSchemaVersionError`),
`TargetChangedError`, `RetiredError`, `ReplicaIdConflictError`, `BucketNotFoundError`, `HistoryError` and
`FormatError` (an object written by a newer dsqlite). An argument that can not be (a `poll_s` of 0, say) is a
`ValueError`. Errors of AWS itself are botocore's.

## Errors

- Offline: `sync()` raises the botocore error; the background thread logs a warning and tries again next cycle.
  It does the same when AWS refuses a request for a reason that passes: throttling, a server error, or credentials
  that have expired (renew them and syncing carries on). Any other refusal, such as access denied, ends the thread.
- `Sync.failure` returns whatever ended the background thread and `Sync.raise_if_failed()` raises it, also after
  `Sync.stop()`, which does not raise. Leaving a `with sync:` block does raise it.
- `BucketNotFoundError`: the bucket does not exist. dsqlite does not create it.
- `FormatError`: the bucket has objects of a newer dsqlite than this one. Update it: every computer runs a
  version that knows the newest format in the bucket.
- `ReplicaIdConflictError`: two databases share a replica id, because a database file was copied. Call
  `sync.new_replica_id()` once on the copy, which then pulls everything again as a new replica.
- `RetiredError`: this replica was retired with `sync.retire()`. It starts over to sync again.
- A remote change that violates a constraint of the local database (a foreign key, a unique index, a check) does not
  stop the syncing. Nothing of its object is applied; the object waits and is tried again at each sync, the replica
  it is from is in `SyncResult.held`, and a warning is logged. If it only needed a row from another replica it is
  applied in the same sync, after that one; otherwise it is applied once the application has changed the local data
  so that it fits. Changes of other replicas, and local pushes, carry on meanwhile.

## Limits

- Each synced table needs a declared primary key, and REAL values cannot be primary key values.
- Choose primary keys that two machines cannot produce independently for different things. dsqlite treats rows with
  the same primary key as the same row, on every replica. With an auto-increment integer key, two machines that
  each insert a row while out of sync both get, say, id 7 for unrelated rows; when they sync, the newer row
  replaces the older one and one of the two inserts is lost. Use a key that is unique wherever it is created:
  a version 7 UUID, from `dsqlite.uuid7()` (for example `str(uuid7())` in a TEXT column), which also starts with
  the time, so new rows sit together in the index. A UUID key also keeps a row's history in one piece: history
  follows the primary key, so if a value that can change (a file's path, say) is the key, a rename becomes a delete
  of one row and the creation of another, and the history is split between them. Keep such values in an ordinary
  indexed column instead.
- Do not make that index `UNIQUE`. Two machines can each create a row with the same value (the same path) while
  out of sync; with a unique index the second one fails to apply on arrival. The application decides what two such
  rows mean, for example by keeping the newer one.
- A natural key is right only where the same key always means the same row and never changes, such as the name
  of a setting.
- The whole row is replaced: two machines editing different columns of one row do not merge.
- The synced tables have one schema, on every replica, and changing it starts everything over (see Schema changes).
- A local database syncs with one bucket and `name`. Creating a `Sync` on it for another raises
  `TargetChangedError`; `start_over(db)` is how it is moved.
- Constraints other than the primary key are local. There are no transactions or constraints across machines.
- A row that `INSERT OR REPLACE`, `UPDATE OR REPLACE` or `REPLACE` deletes because the new row has its unique values
  is recorded as deleted. A unique index that is partial or on an expression can not be covered that way, so a table
  that has one is refused (`TableError`).
- A table that is left out of `tables` is no longer recorded from then on. Its earlier history stays in the database.
- Rows that a table already has when `Sync` is first attached (or after `start_over()`) are recorded as there
  before any synced write. If another replica has synced a row with the same primary key, or deleted it (and the
  delete is not forgotten, see Deleted rows), that wins; rows that only this database has are sent to the others.
  Their history starts with a stamp of time 0, and a second entry of the first sync if the others have begun to
  forget deletes.
- Meant for 2 to around 20 replicas, databases up to a few GB and bursty writes, not sustained high write rates.
- Requires Python 3.12 or later, SQLite 3.33 or later, and a UTF-8 database.

## Development

```
uv sync --group example            # with what the todo example needs, whose tests are part of the suite
uv run pytest                      # everything, with a stress test of a minute and a half
uv run pytest -m "not stress"      # without it
uv run pytest test_dsqlite/test_sync.py::test_a_write_reaches_the_other_replica
uv run ruff check src test_dsqlite example
uv run ruff format src test_dsqlite example
uv run mypy
uv build
```

Tests run against [moto](https://github.com/getmoto/moto), so they need no AWS account. Set
`AWSIMPLE_USE_MOTO_MOCK=0` to run them against real AWS. The stress test (random writes, syncs, restarts, crashes
and clearings on several replicas, with a database of megabytes whose snapshots are in several parts, checked
against what must come out) prints a seed; `DSQLITE_STRESS_SEED` repeats
a run, and `DSQLITE_STRESS_S` is how many seconds each of its two tests runs. One of the two has every replica in a
process of its own, 8 of them unless `DSQLITE_STRESS_PROCESSES` says otherwise (they share one moto, so that test
is skipped against real AWS). With `DSQLITE_STRESS_STATUS=1` a status line shows the time and
what has been done so far, written over itself rather than line after line.

The code is in `src/dsqlite/`, a module per concern:

| Module | What is in it |
|---|---|
| `_types.py` | The values and exceptions an application sees, and row keys |
| `_sql.py` | The SQL text: dsqlite's own tables, and the change-capture triggers of a synced table |
| `_local.py` | `Local`: everything in the local database, with no network |
| `_aws.py` | What a refusal by AWS means |
| `_bucket.py` | `Bucket`: the objects in the bucket, their layout and format. Every S3 request is made here |
| `_check.py` | The comparison of the bucket with the local database, for `Sync.check()` |
| `_worker.py` | The background thread of a `Sync`, and its notifications |
| `_sync.py` | `Sync`: pushing, pulling, snapshots, acks and the schema |
| `_uuid.py` | `uuid7()` |

[CLAUDE.md](CLAUDE.md) has the invariants that the code keeps, [dsqlite.md](dsqlite.md) is the design brief, and
[CHANGELOG.md](CHANGELOG.md) says what changed in each version.

MIT License.
