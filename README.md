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
- **History.** Every write of every row is kept, so an earlier state of a row can be restored.

## Quick start

```python
from msqlite import Database
from dsqlite import Sync

db = Database("app.sqlite")
with db.write() as tx:
    tx.execute("CREATE TABLE IF NOT EXISTS files (path TEXT PRIMARY KEY, size INTEGER, digest BLOB)")

sync = Sync(db, bucket="my-bucket", name="app", tables=["files"])  # no network request yet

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

A complete application, a todo list in the system tray shared between computers, is in [example/](example/README.md).

## How it works

`Sync` installs triggers on each synced table. A trigger stamps each row write and records it, with the full row,
in dsqlite's own tables inside your database (all named `dsqlite_...`). The triggers are plain SQL, so writes made
through any connection are captured, including ones that do not go through msqlite.

A push uploads the recorded local changes as one compressed JSON object. A pull lists each peer's objects after the
last one applied and applies them: a change is written to its table only if its stamp is greater than the row's
current stamp, and is added to the history either way.

```
<name>/replicas/<replica id>.json.gz             one per replica, so peers can find each other
<name>/changes/<replica id>/<first seq>.json.gz  one per push
<name>/snapshots/<time>-<replica id>.json.gz     full state, for starting a new replica
```

Change objects are never deleted, so the bucket holds the complete history. A snapshot is uploaded every
`snapshot_every` change objects (default 1000, counted across runs of the application) or by `sync.snapshot()`; a new replica starts from the newest snapshot
and reads only the change objects after it.

## History

```python
for change in sync.history("files", "a.txt"):  # oldest first; a tuple for a composite primary key
    print(change.stamp, change.op, change.row)

sync.restore("files", "a.txt", change.stamp)  # writes that state back as a new local write, which then syncs
```

A replica that started from a snapshot holds history from that point on. `sync.history(..., full=True)` also reads
every change object in the bucket.

## Notifications and AWS permissions

While the background thread runs, each push is announced through awsimple `Pub`/`Sub`, so peers pull within
seconds instead of waiting for the next poll (`poll_s`, default 60). This uses SNS, SQS and a DynamoDB table in
addition to S3, and the credentials need access to them. With `Sync(..., notifications=False)` only S3 is used
(`s3:GetObject`, `s3:PutObject`, `s3:ListBucket`, `s3:GetBucketLocation`) and peers are found by polling.

Credentials come from the usual AWS configuration, or pass `profile_name`, `aws_access_key_id`,
`aws_secret_access_key` and `region_name`.

`sync.wake()` asks the background thread to sync now instead of at its next poll, for a "sync now" button. It
returns at once.

`sync.status` says how the background syncing is doing, for a status line: whether it is running and syncing right
now, when it last synced and what made it sync then (its start, the poll interval, a notification, a local change
or `wake()`), whether local changes are waiting to be pushed, and what the problem is if there is one (offline or
refused for now, which is retried, or the fault that stopped it).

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

## Errors

- Offline: `sync()` raises the botocore error; the background thread logs a warning and tries again next cycle.
  It does the same when AWS refuses a request for a reason that passes: throttling, a server error, or credentials
  that have expired (renew them and syncing carries on). Any other refusal, such as access denied, ends the thread.
- `Sync.raise_if_failed()` and `Sync.stop()` raise whatever ended the background thread; `Sync.failure` returns it.
- `ReplicaIdConflictError`: two databases share a replica id, because a database file was copied. Call
  `sync.new_replica_id()` once on the copy.
- A remote change that violates a local constraint raises `sqlite3.IntegrityError` and nothing from that object is
  applied.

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
- The schema of a synced table must be the same on every replica. Changes from a replica with a different schema
  are held (reported in `SyncResult.held` and as a warning) until the local schema matches; create a new `Sync`
  after changing the schema.
- Constraints other than the primary key are local. There are no transactions or constraints across machines.
- A row that `INSERT OR REPLACE`, `UPDATE OR REPLACE` or `REPLACE` deletes because the new row has its unique values
  is recorded as deleted. The exception is a unique index that is partial or on an expression: a row deleted through
  one of those is not seen as a delete unless `PRAGMA recursive_triggers` is on.
- A table that is left out of `tables` is no longer recorded from then on. Its earlier history stays in the database.
- A table that already has rows when `Sync` is first attached has them recorded as written at that moment.
- Meant for 2 to around 20 replicas, databases up to a few GB and bursty writes, not sustained high write rates.
- Requires Python 3.12 or later, SQLite 3.33 or later, and a UTF-8 database.

## Development

```
uv sync
uv run pytest
uv run pytest test_dsqlite/test_sync.py::test_a_write_reaches_the_other_replica
uv run ruff check src test_dsqlite example
uv run ruff format src test_dsqlite example
uv run mypy
```

Tests run against [moto](https://github.com/getmoto/moto), so they need no AWS account. Set
`AWSIMPLE_USE_MOTO_MOCK=0` to run them against real AWS.

MIT License.
