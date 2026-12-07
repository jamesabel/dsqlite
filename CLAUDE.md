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
uv run pytest -m "not stress"      # without the stress test, which takes a minute and a half (see below)
uv run ruff check src test_dsqlite example
uv run ruff format src test_dsqlite example
uv run mypy                        # strict, src/dsqlite only
uv build
uv run --group example python -m example.todo   # the PySide6 todo list example, a package (settings are in-app preferences)
```

- An environment variable that is true or false is read with `tobool.to_bool_strict()` (the owner, 2026-12-06),
  never by comparing its text.
- Tests set `AWSIMPLE_USE_MOTO_MOCK=1` in `test_dsqlite/conftest.py` before awsimple is imported. An autouse fixture
  fails any test that produces an error-level log record.
- What the test modules share is in `test_dsqlite/helpers.py` (`make_database()`, whose databases an autouse fixture
  closes, `execute()`, `rows()`, `wait_for()`, `client_error()`, `offline_error()`, `FILES_SCHEMA`, `FAST`, `WOKEN`) and
  `conftest.py` (fixtures). `test_sync.py` has its own (`Replica`, `sync_all()`, `assert_consistent()`, `keys()`,
  `read_object()`, `fail_requests()`, `calls()`, `copy_of()`): look there before repeating a sequence in a test.
- The stress test (`test_dsqlite/test_stress.py`, marker `stress`) is part of a local `uv run pytest` and is
  skipped in CI (the owner, 2026-12-06), by the environment variable `CI` that GitHub Actions sets: nodes that write, sync, restart, crash in a push, join late and clear the database at random, in turn
  and at once, checked against an oracle and `Sync.check()`. At once is a process per node (`run_node()`, the
  owner, 2026-12-06), each with its Sync's thread and a reading thread; they reach the test's moto through its
  server (the `endpoint` fixture, which is why `flask` and `flask-cors` are test dependencies), and the test's
  process has the oracle. `DSQLITE_STRESS_S` is the
  seconds each of its two tests runs (default 30), `DSQLITE_STRESS_SEED` repeats a run's operations (a run prints
  its seed), `DSQLITE_STRESS_NODES` the number of nodes taken in turn (default 5), `DSQLITE_STRESS_PROCESSES` the
  number of processes (default 8), and `DSQLITE_STRESS_STATUS=1` shows a status line (`Status`: one line, written
  over with a carriage return). Run it after a change to the syncing. The nodes taken in
  turn have `keep_changes_s=0`, so every snapshot deletes change objects; those in processes must not (see below).
  With 0, what a node wrote before its first sync counts as written at that sync (`Node._written_again()`). A
  failure prints every node's history of the rows that differ. The database is large for much of a run: `BIG_KEYS`
  rows of `BIG_CHARS` characters (1 to 2 MiB) that a node writes at once (`Node.fill()`) and singly, so snapshots
  are in several parts (a run prints the most it saw) and each test ends with one that must be, from which a new
  node starts (`large_snapshot()`). The oracle and the output have a long text as its length and checksum (`brief()`).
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

Three layers, in the modules of `src/dsqlite/`:

- `_sql.py` and `_local.py` (`Local`): everything in the local database, with no network. `_sql.py` generates SQL
  text; `_local.py` runs it. `dsqlite_state` is read and written through `_state()`/`_set_state()` (in a
  transaction that does more) and `Local._get()`/`Local._set()`.
- `_bucket.py` (`Bucket`): object layout, wire format and write-once puts. Every S3 request is made by one of
  `_get()`, `_keys()`, `_objects()`, `_write_new()` and `_delete()`, and every key is built by one of the key
  methods; `_aws.py` is the one place that reads the code of a `ClientError`.
- `_sync.py` (`Sync`, the public class): push, pull, snapshots, acks, the schema. `_worker.py` (`Worker`) is its
  background thread and the notifications, and `_check.py` (`BucketCheck`) the bucket half of `Sync.check()`.

`_types.py` has every value and exception that an application sees. Look for an existing helper before writing a
query of `dsqlite_state`, a key, or a request: the code is kept free of repetition (the owner, 2026-12-06).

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
- **One schema globally, held in the bucket** (the owner's decision, 2026-12-05). `<name>/schemas/<version>` is
  written once by the first replica of a version (`Bucket.put_schema()`); `Sync._check_schema()` runs before every
  push and pull, compares this replica's columns with it once per run, and lists the versions every sync so that a
  running replica learns of a newer one. Either mismatch is a `SchemaMismatchError`, which stops the offender
  before it writes anything the others could not apply. Version 1 syncs under `<name>/`, a later version under
  `<name>/v<version>/` (`Bucket._root`), so existing buckets are version 1 as they are.
- **A schema change is the nuclear option** (the owner, 2026-12-05): everything synced under earlier versions is
  useless and is deleted. Only `Sync.change_schema()` (`_check_schema(change=True)`) writes a version over earlier
  ones; a sync with a version the bucket lacks raises `SchemaMismatchError` unless the bucket is empty, so a wrong
  `schema_version` deletes nothing. Any greater version will do, not only the next (the owner: a peer may be away
  for several changes). `Bucket.delete_version()` deletes each earlier version (a bucket from before schemas were
  written counts as version 1, `Bucket.has_objects()`); the version's schema object goes last, so a deletion that
  did not finish is seen and finished by the next replica of the new version, in a sync too.
- **What is left under earlier versions is swept once per run.** A program still on an earlier version (in a sync
  at the change, or a dsqlite 0.2.0, which reads no schema) can write under keys that were deleted. A version's
  schema object records the versions it replaced (`replaces`), and the full `_check_schema()` (first sync of a run,
  and `change_schema()`) deletes what it finds under those and under version 1 (`Bucket.swept_versions()`). Not at every
  sync: it is three listings per version. awsimple has no delimiter listing, so the roots cannot be enumerated.
- **A `SchemaMismatchError` is always raised as one of its subclasses** (`NewerSchemaError`,
  `UnpublishedSchemaError`, `DifferentSchemaError`, `LocalSchemaVersionError`), and schemas are compared by column
  name, not by declaration order (`same_columns()` in `_sql.py`).
- **`Sync.snapshot()` pushes first**: a replica that starts from a snapshot takes its rows as synced, so each must
  be in the bucket as a change too.
- **Rows found by the baseline get the least stamp** (`FOUND`, time 0 and counter 0), not the current time, so a
  replica that starts with rows of its own never beats a synced write. Deletes found by the baseline get the
  current time.
- **dsqlite takes no part in a schema migration.** The application changes its tables, calls `start_over(db)`
  (`remove_all()` in `_sql.py`: dsqlite's triggers, tables and migration record go) and creates its `Sync` with the
  greater `schema_version`, and calls `change_schema()`; the rows are baselined as a new replica. `dsqlite_state.schema_version` and `.target` tie
  the local state to one version, bucket and name (`SchemaMismatchError`, `TargetChangedError`).
- **A constraint violation while applying is held, not raised** (`Sync._apply()` catches `sqlite3.IntegrityError`):
  the object waits, the peer is in `SyncResult.held`, and `_pull()` tries held peers again after the others for as
  long as a pass applies something. It must never end the background thread, or one object strands the replica.
- **One snapshot serves all replicas.** A due snapshot is uploaded only if the newest in the bucket is the one this
  replica already knows (`dsqlite_state.snapshot_seen`), and `_snapshot_due()` staggers replicas by their id.
- **Bucket objects are never overwritten**, and what is deleted is what a snapshot has replaced (the owner,
  2026-12-05 for snapshots, 2026-12-06 for change objects, for the bucket's cost): each new snapshot deletes the
  snapshots but the newest two (`Bucket.delete_old_snapshots()`) and the change objects that every snapshot left
  includes and that S3 has had for longer than `keep_changes_s` (`Bucket.collect()`, default 30 days, `None` for
  never). Registrations are never deleted. All writes go through `Bucket._put_once()`.
- **A replica that has not pulled for half of `keep_changes_s` starts from the newest snapshot again**
  (`Sync._from_snapshot()`, `dsqlite_state.pulled_at`, set when a pull leaves nothing held), so a replica can be
  offline indefinitely although change objects are deleted. `snapshot_applied` keeps it from reading the same
  snapshot twice. `Sync.snapshot()` does the same before it uploads: every snapshot must include what the deleted
  objects had. A snapshot that names this replica's id with a position beyond what it has pushed is a
  `ReplicaIdConflictError`, since the change object that would have shown the conflict may be gone. Half of the
  time is the margin for clocks and for a pull in progress: do not make `collect()` delete younger objects.
- **A snapshot is in parts** (`<root>/snapshot-parts/<time>-<replica>/<number>`, about `SNAPSHOT_PART_BYTES` each),
  and its object under `snapshots/`, written last, has the positions and the number of parts. `Local.snapshot()`
  is a context that reads the rows as they are asked for (`Local._stream()`), and `_from_snapshot()` applies a
  part per transaction, the positions last, so neither side holds the database in memory.
- **`FORMAT` is 2** since snapshots are in parts and change objects are deleted: a dsqlite that knows format 1
  stops with `FormatError` instead of missing deleted changes. Objects of format 1 are still read.
- **`Sync.check()` does not take a deleted change object for a lost one**: a change that is missing in the bucket
  is fine if the newest snapshot has it or a later write of its row, if the snapshot lacks the row and it is not
  there locally either (a forgotten delete), or if the change objects have a later write of the row.
- **A tombstone is dropped only when every replica has applied it** (the owner, 2026-12-06: not by age alone, so
  G3 stays exact). Each replica writes an ack (`<root>/acks/<replica>/<time>`, `Bucket.put_ack()`: its positions,
  its clock and its last local seq) after a sync that left nothing held and nothing unpushed, at most
  `ACKS_PER_KEEP` times per `keep_changes_s`. Its own position in an ack is the last change it has pushed that
  is in an object (`Local.applied()`): an `unsent` change is in none, so no replica gets as far, and counting it
  kept every replica from forgetting. `Sync._ack()` drops the tombstones of its history up to its own last
  ack (`Local.drop_tombstones()`) once the newest ack of every registered, not retired replica has all the
  positions of that ack, this replica has everything such a replica had pushed, and the tombstone is older than
  `keep_changes_s`. The history (`dsqlite_change`) keeps the delete.
- **Why that is enough**: a write with a lesser stamp than a dropped tombstone must never arrive. A replica that
  has acked has pushed everything older (an ack needs nothing unpushed) and stamps later writes above what it has
  applied. `Sync.retire()` (`<root>/replicas/<id>.retired`) takes a replica out of the set, and `_join()` raises
  `RetiredError` for it before it can push. Do not let anything else push old stamps.
- **Every replica registers at its first sync**, also one that only reads (`Sync._join()`), so the others wait for
  its ack. `Bucket.members()` is the one listing for registrations and retirements.
- **A replica that is new to the bucket pulls before its first push** (`Sync._cycle()`; new means
  `dsqlite_state.pulled_at IS NULL`: first sync, after `start_over()` or `new_replica_id()`, which also clears the
  peer positions). The pull notes every row it is given (`dsqlite_seen`). `Local.reconcile()` then gives a new
  stamp to each row state that the pull did not give, that is no later than the greatest ack clock and that is
  older than `keep_changes_s` (what the others may have forgotten a delete of: without the age, a write made just
  before the first sync beat a later one of another replica, which the stress test found), and marks the local changes up to that clock that are not their row's state as
  `unsent`: they stay in the history and are never pushed. While the first pull is held, a new replica pushes
  only if the bucket has no ack yet.
- **One `S3Access` per thread** (an awsimple requirement); `Bucket.s3` is thread-local. `Bucket.usage()` (the public
  `Sync.usage`) adds up the request counts awsimple keeps in each of them (`S3Access.usage`). `Bucket.stored()` (the
  public `Sync.stored()`) lists the database's objects for their number and size.
- Offline (`BotoCoreError`) is a normal state, and so is a refusal by AWS that passes (`is_transient()` in `_aws.py`: throttling,
  5xx, expired credentials): the background thread warns and retries, also while starting the notifications.
  Anything else ends the thread and is kept for `Sync.failure` and `Sync.raise_if_failed()`, also after `Sync.stop()`,
  which does not raise. A bucket that does not exist is a `BucketNotFoundError` (`Bucket._found()`), which does not pass.
- **`Sync.check()` is only ever called by the application** (the owner, 2026-12-05), reads only, and reports what
  it finds as `CheckIssue`s instead of raising. `Local.check()` reads everything it needs in one read transaction
  (`LocalCheck`) and `BucketCheck` (`_check.py`) compares the bucket with that under the sync lock, so writes and
  syncs during a check are not mistaken for inconsistencies. The local conditions are `Table.check_sql()`.
- The todo example's **Clear** is a schema change with the same schema: `Session.clear()` deletes the rows, starts
  over and calls `change_schema()` with the next version (kept in the local table `todo_list_version`);
  `Session.follow()` is what a computer does when its sync stops with `SchemaMismatchError`.
- A push made before the notifications have started (the first of a run) is published once they have
  (`Worker._unpublished`).
- **A replica proves that it is listening with a notification of its own** (`Worker._hello()`, `_listening`).
  awsimple's `Sub` subscribes on its own thread and nothing says when it has, and SNS keeps nothing for a queue
  that is not subscribed yet. So the worker publishes `{"replica": own id}` (no `key`) from `_wait()`, with a
  doubling delay, until one comes back; that wakes it for one more sync with the trigger `"start"`. Peers ignore
  a notification without a `key`. Tests of notifications must not assume that a replica that has just started
  hears a push: wait for the row, which this makes arrive.
- `Worker._cycle()` calls the application's `on_sync` after its handlers for AWS being away, not inside them: an
  exception of the application's function must end the thread, not be taken for AWS's.

## Non-goals (from the brief)

- A distributed SQL database: no cross-machine transactions, no global constraints.
- Merging concurrent edits inside one row. Version 1 replaces whole rows.
- Sustained high write rates.

Assumed scale: 2 to about 20 replicas, databases up to a few GB, bursty writes, sync latency from about zero to
10 seconds with notifications. The brief numbers its guarantees G1, G2, G3, G5, G6; there is no G4. Tests that
verify a guarantee have it in their name.
