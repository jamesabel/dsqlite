# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What dsqlite is

A Python library, to be distributed on PyPI under the MIT License, that syncs a local SQLite database between
machines through an S3 bucket with row-level last-write-wins. No service runs anywhere: the bucket is the only
shared component. `dsqlite.md` is the design brief; treat a change that contradicts it as a change to the brief
that needs the owner's agreement, not as an implementation detail.

It is built on two of the owner's libraries, which are used rather than reimplemented (local checkouts are usually
at `../msqlite` and `../awsimple`):

- [msqlite](https://github.com/jamesabel/msqlite): local SQLite access. Applications keep using
  `msqlite.Database` exactly as they do without dsqlite.
- [awsimple](https://github.com/jamesabel/awsimple): S3 (`S3Access`) and notifications (`Pub`/`Sub`).

## Commands

```
uv sync --no-build                 # wheels only; the venv must be a released Python (see below)
uv run pytest                      # all tests, AWS mocked with moto
uv run pytest test_dsqlite/test_sync.py::test_a_write_reaches_the_other_replica
uv run ruff check src test_dsqlite example
uv run ruff format src test_dsqlite example
uv run mypy                        # strict, src/dsqlite only
uv build
uv run --group example python -m example.todo   # the PySide6 todo list example, a package (settings are in-app preferences)
```

- Tests set `AWSIMPLE_USE_MOTO_MOCK=1` in `test_dsqlite/conftest.py` before awsimple is imported. An autouse fixture
  fails any test that produces an error-level log record.
- What the test modules share is in `test_dsqlite/helpers.py` (`make_database()`, whose databases an autouse fixture
  closes, `execute()`, `rows()`, `wait_for()`, `client_error()`, `offline_error()`) and `conftest.py` (fixtures).
- mypy's compiled extension crashes on import under a pre-release interpreter. If `uv run mypy` exits with an access
  violation, check `uv run python -VV` and recreate the venv on a released Python
  (`uv venv --clear --python <path to python 3.15.x>`).
- CI (`.github/workflows/tests.yml`) runs the todo example's tests in their own job, `example`, which installs the
  `example` group; the `test` job skips them.
- Supported and tested: Python 3.12 (minimum) and 3.15 (latest). 3.16 is not in the matrix because test
  dependencies (moto's pyyaml, and docker's pywin32 on Windows) have no 3.16 wheels; the comment in
  `.github/workflows/tests.yml` says when to add it.
- Releases go to PyPI only through `.github/workflows/publish.yml` (Trusted Publisher, Provenance).

## Architecture

Three layers, each in one module of `src/dsqlite/`:

- `_sql.py` and `_local.py` (`Local`): everything in the local database, with no network. `_sql.py` generates SQL
  text; `_local.py` runs it.
- `_bucket.py` (`Bucket`): object layout, wire format and write-once puts.
- `_sync.py` (`Sync`, the public class, and `_Worker`, its background thread): push, pull, snapshots, notifications.

### Local state

dsqlite's tables live in the application's database, created by `db.migrate(MIGRATIONS, name="dsqlite")`:

- `dsqlite_state`: one row. Replica id, hybrid logical clock, `applying` flag, push progress, and the count of
  change objects since the last snapshot (in the database so that it survives the process).
- `dsqlite_change`: every write of every synced row, local and remote. It is both the push queue (`origin = 'local'`
  and `seq > pushed_seq`) and the history.
- `dsqlite_image_<table>`: one shadow table per synced table holding the row image of each put, keyed by the
  change's seq. Its columns have no declared type, so values are stored exactly. Do not go back to building row
  images as JSON text in SQL: SQLite's REAL-to-text conversion is not exact in every version (found on Python 3.12).
- `dsqlite_row`: the winning stamp of each row, tombstones included. Last-write-wins compares against this.
- `dsqlite_peer`: per peer, the last seq of its changes applied here.
- `dsqlite_replaced`: scratch. The rows that the write in progress replaces (see the REPLACE invariant below).

### Invariants worth knowing before changing anything

- **Triggers are pure SQL** (no user-defined functions), so writes through any connection are captured. They are
  generated per table in `Table.triggers()` and compared by text with `sqlite_master` on every `Sync` creation;
  any difference recreates them and runs the baseline.
- **Triggers skip remote changes** with `WHEN (SELECT applying FROM dsqlite_state) = 0`. `Local.apply()` sets and
  clears the flag inside its one transaction, so no other connection sees it set.
- **Trigger bodies avoid `INSERT OR REPLACE`**: inside a trigger the conflict policy of the application's own
  statement overrides it.
- **A REPLACE fires no delete trigger for the rows it removes.** A table with unique indexes besides its primary key
  gets two more pairs of triggers: BEFORE INSERT/UPDATE note the rows that have the NEW row's unique values in
  `dsqlite_replaced`, and AFTER INSERT/UPDATE, which only fire if the write happened, record them as deleted. The
  BEFORE trigger empties the table first, because a write that did not happen (`INSERT OR IGNORE`) leaves its notes
  behind. A table with a partial or expression unique index is refused (`TableError`), since such an index cannot be covered. The note is one indexed SELECT per unique index in
  a UNION (`Table.replaced_select()`); joined with OR instead, SQLite reads the whole table on every write.
- **Only the synced tables have dsqlite triggers.** `install()` drops those it no longer wants on a table and
  `remove_unsynced()` those of tables left out of `tables`. A push range with no changes of synced tables is
  finished without uploading an object.
- **Row keys** (`key_of()` in `_types.py`, `Table.key_expression()` in SQL) must be identical text in SQL and
  Python and across SQLite versions; they use only integer-to-text and `hex()`. REAL key values are refused.
- **Stamps** are `(wall_ms, counter, replica)`, compared as tuples. Uniqueness matters per row, not globally (the
  baseline gives many rows one stamp).
- **Push is crash safe** because the seq range is recorded (`pending_first`/`pending_last`) before the upload and the
  object is named by its first seq: a retry writes the same key with the same content. Naming by first seq is also
  what detects two databases sharing a replica id (`ReplicaIdConflictError`).
- **A committed seq range holds only whole transactions**, because SQLite serializes writers. That is what makes G5
  hold without tracking transaction boundaries.
- **dsqlite takes no part in a schema migration** (the owner's decision, 2026-12-05). The schema of the synced
  tables is fixed for a database in a bucket; a change of another schema is a `SchemaMismatchError`, not something
  to hold or adapt. The application starts over: `start_over(db)` (`remove_all()` in `_sql.py`) removes dsqlite's
  triggers, tables and migration record, and the next `Sync` baselines the rows as a new replica. `dsqlite_state.target`
  ties the local state to one bucket and name (`TargetChangedError`).
- **A constraint violation while applying is held, not raised** (`Sync._apply()` catches `sqlite3.IntegrityError`):
  the object waits, the peer is in `SyncResult.held`, and `_pull()` tries held peers again after the others for as
  long as a pass applies something. It must never end the background thread, or one object strands the replica.
- **One snapshot serves all replicas.** A due snapshot is uploaded only if the newest in the bucket is the one this
  replica already knows (`dsqlite_state.snapshot_seen`), and `_snapshot_due()` staggers replicas by their id.
- **Bucket objects are never overwritten**, and only old snapshots are deleted (the owner's decision, 2026-12-05,
  for the bucket's cost): each new snapshot deletes all but the newest two (`Bucket.delete_old_snapshots()`).
  Registrations and change objects are never deleted, so a replica can be offline indefinitely and the bucket holds
  the full history. All writes go through `Bucket._put_once()`.
- **One `S3Access` per thread** (an awsimple requirement); `Bucket.s3` is thread-local. `Bucket.usage()` (the public
  `Sync.usage`) adds up the request counts awsimple keeps in each of them (`S3Access.usage`). `Bucket.stored()` (the
  public `Sync.stored()`) lists the database's objects for their number and size.
- Offline (`BotoCoreError`) is a normal state, and so is a refusal by AWS that passes (`_is_transient()`: throttling,
  5xx, expired credentials): the background thread warns and retries, also while starting the notifications.
  Anything else ends the thread and is kept for `Sync.failure` and `Sync.raise_if_failed()`, also after `Sync.stop()`,
  which does not raise. A bucket that does not exist is a `BucketNotFoundError` (`Bucket._found()`), which does not pass.
- A push made before the notifications have started (the first of a run) is published once they have
  (`_Worker._unpublished`).
- `_Worker._cycle()` calls the application's `on_sync` after its handlers for AWS being away, not inside them: an
  exception of the application's function must end the thread, not be taken for AWS's.

## Non-goals (from the brief)

- A distributed SQL database: no cross-machine transactions, no global constraints.
- Merging concurrent edits inside one row. Version 1 replaces whole rows.
- Sustained high write rates.

Assumed scale: 2 to about 20 replicas, databases up to a few GB, bursty writes, sync latency from about zero to
10 seconds with notifications. The brief numbers its guarantees G1, G2, G3, G5, G6; there is no G4. Tests that
verify a guarantee have it in their name.
