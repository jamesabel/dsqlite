"""Sync between replicas through a (mocked) bucket. All tests here are AI-authored (Claude Code)."""

import random
import shutil
import threading
import time
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from awsimple import Pub, S3Access, Sub
from botocore.exceptions import ClientError, EndpointConnectionError
from msqlite import Database

from dsqlite import (
    BucketNotFoundError,
    Change,
    CheckResult,
    DifferentSchemaError,
    GlobalSchema,
    LocalSchemaVersionError,
    NewerSchemaError,
    Peer,
    ReplicaIdConflictError,
    RetiredError,
    SchemaMismatchError,
    Stamp,
    Stored,
    Sync,
    SyncEvent,
    SyncResult,
    SyncStatus,
    UnpublishedSchemaError,
    Usage,
    start_over,
)
from dsqlite._bucket import Bucket, dump, load

from .helpers import FAST, FILES_SCHEMA, WOKEN, client_error, execute, make_database, offline_error, rows, trigger_tables, wait_for

# The files table of a later schema version.
WIDER = "CREATE TABLE files (path TEXT PRIMARY KEY, size INTEGER, note TEXT, owner TEXT)"
# A constraint that one replica has and the others do not: it refuses the row p.
NO_P = "CREATE TRIGGER no_p BEFORE INSERT ON files WHEN NEW.path = 'p' BEGIN SELECT RAISE(ABORT, 'no p here'); END"


class Replica:
    """One database file and its Sync."""

    def __init__(self, directory: Path, bucket: str, name: str, *schema: str, **kwargs: object) -> None:
        self.bucket = bucket
        self.db = make_database(directory, *(schema or (FILES_SCHEMA,)), name=name)
        self.sync = self.new_sync(**kwargs)

    def new_sync(self, tables: Sequence[str] = ("files",), **kwargs: object) -> Sync:
        """Another Sync of this database, as the next run of the application makes one. It polls once a minute unless told otherwise."""
        kwargs.setdefault("poll_s", 60.0)
        return Sync(self.db, self.bucket, "db", tables, **kwargs)  # type: ignore[arg-type]

    def start_over(self, **kwargs: object) -> Sync:
        """Remove what dsqlite keeps in the database and make its next Sync, as an application does for a schema change."""
        start_over(self.db)
        return self.new_sync(**kwargs)

    def execute(self, *statements: str) -> None:
        """Run the statements in one transaction."""
        execute(self.db, *statements)

    def rows(self) -> list[tuple[object, ...]]:
        """Every row of the files table."""
        return rows(self.db)


def keys(bucket: str, kind: str, version: int = 1) -> list[str]:
    """The keys of the database's objects of a kind ("replicas", "changes", "snapshots", ...) that were synced under a schema version."""
    return S3Access(bucket).keys(f"db/{kind}/" if version == 1 else f"db/v{version}/{kind}/")


def read_object(bucket: str, key: str) -> dict[str, Any]:
    """What an object of the database holds."""
    payload: dict[str, Any] = load(S3Access(bucket).read_bytes(key))
    return payload


def size(bucket: str, names: Sequence[str]) -> int:
    """How many bytes the objects with these keys are, together."""
    return sum(len(S3Access(bucket).read_bytes(key)) for key in names)


def fail_requests(monkeypatch: pytest.MonkeyPatch, request: str, failures: list[Exception]) -> None:
    """
    Make every request of a kind (a method of S3Access: "keys" is a listing) raise the first of the failures, for as
    long as the list has one. The test changes the list to change what AWS answers.
    """
    real = getattr(S3Access, request)

    def request_or_fail(self: S3Access, *args: object, **kwargs: object) -> object:
        if failures:
            raise failures[0]
        return real(self, *args, **kwargs)

    monkeypatch.setattr(S3Access, request, request_or_fail)


def calls(sync: Sync, method: str) -> list[str]:
    """Note the key of every call of a method of a Sync's bucket from now on, in the list that is returned."""
    called: list[str] = []
    real = getattr(sync._bucket, method)

    def note(key: str) -> object:
        called.append(key)
        return real(key)

    setattr(sync._bucket, method, note)
    return called


def sync_all(*replicas: Replica, rounds: int = 1) -> None:
    """Sync the replicas in this order, ``rounds`` times."""
    for _round in range(rounds):
        for replica in replicas:
            replica.sync.sync()


def assert_consistent(*replicas: Replica) -> None:
    """Sync.check() of each replica finds its database and the bucket consistent; a failure says what it found."""
    for replica in replicas:
        result = replica.sync.check()
        assert result.ok, [str(issue) for issue in result.issues]


def copy_of(directory: Path, replica: Replica, **kwargs: object) -> tuple[Database, Sync]:
    """A copy of a replica's database file, as of a user who copies it to another computer, and the Sync of the copy."""
    replica.db.close()  # so that the file is whole; it opens again when it is next used
    shutil.copy(directory / "a.sqlite", directory / "copy.sqlite")
    db = make_database(directory, name="copy")  # opens the copy
    kwargs.setdefault("poll_s", 60.0)
    return db, Sync(db, replica.bucket, "db", ["files"], **kwargs)  # type: ignore[arg-type]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_write_reaches_the_other_replica(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('x', 1, 'from a')")
    result = a.sync.sync()
    assert (result.pushed, result.applied) == (1, 0)
    result = b.sync.sync()
    assert (result.pushed, result.applied, result.superseded, result.held) == (0, 1, 0, [])
    assert b.rows() == [("x", 1, "from a")]
    assert b.sync.sync().applied == 0  # nothing is pulled twice
    assert a.sync.sync().applied == 0  # and an applied change is not pushed back
    assert len(keys(bucket, "changes")) == 1


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_newer_write_of_a_row_wins_on_every_replica_g3(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('x', 1, 'a first')", "INSERT INTO files VALUES ('y', 1, 'a deletes this')")
    sync_all(a, b)
    b.execute("UPDATE files SET note = 'b older' WHERE path = 'x'", "UPDATE files SET note = 'b updates this' WHERE path = 'y'")
    time.sleep(0.01)
    a.execute("UPDATE files SET note = 'a newer' WHERE path = 'x'", "DELETE FROM files WHERE path = 'y'")
    sync_all(a, b, a, b)
    assert a.rows() == b.rows() == [("x", 1, "a newer")]
    assert [change.row and change.row["note"] for change in b.sync.history("files", "x")] == ["a first", "b older", "a newer"]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_replicas_converge_after_random_concurrent_writes_g2(tmp_path: Path, bucket: str) -> None:
    replicas = [Replica(tmp_path, bucket, name) for name in "abc"]
    generator = random.Random(1)
    for _round in range(30):
        for replica in replicas:
            key = generator.randrange(8)
            action = generator.randrange(4)
            if action == 0:
                replica.execute(f"DELETE FROM files WHERE path = 'k{key}'")
            else:
                replica.execute(f"INSERT INTO files VALUES ('k{key}', {generator.randrange(1000)}, 'n') ON CONFLICT (path) DO UPDATE SET size = excluded.size")
            if generator.randrange(3) == 0:
                replica.sync.sync()
    sync_all(*replicas, rounds=2)
    assert replicas[0].rows() == replicas[1].rows() == replicas[2].rows()
    assert replicas[0].rows()  # the run left something to compare
    assert all(replica.sync.sync().applied == 0 for replica in replicas)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_transaction_is_pushed_and_applied_whole_g5(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    b = Replica(tmp_path, bucket, "b", "CREATE TABLE files (path TEXT PRIMARY KEY, size INTEGER CHECK (size < 100), note TEXT)")
    a.execute("INSERT INTO files VALUES ('ok', 1, NULL)", "INSERT INTO files VALUES ('too big', 100, NULL)")
    a.sync.sync()
    (key,) = keys(bucket, "changes")
    assert len(read_object(bucket, key)["changes"]) == 2  # one object holds the whole transaction
    assert b.sync.sync().held == [a.sync.replica]  # the second row violates b's local constraint: the object waits
    assert b.rows() == []  # so the first row was not applied either
    assert b.sync._local.peer_positions() == {}


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize("crash_at", ["put_changes", "finish_push"])
def test_a_crash_during_push_loses_nothing_and_rewrites_nothing_g6(tmp_path: Path, bucket: str, crash_at: str, monkeypatch: pytest.MonkeyPatch) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")

    def crash(*args: object, **kwargs: object) -> None:
        raise KeyboardInterrupt

    target = a.sync._bucket if crash_at == "put_changes" else a.sync._local
    with monkeypatch.context() as patch:
        patch.setattr(target, crash_at, crash)
        with pytest.raises(KeyboardInterrupt):
            a.sync.sync()
    before = {key: S3Access(bucket).get_s3_object_metadata(key).etag for key in keys(bucket, "changes")}
    assert len(before) == (0 if crash_at == "put_changes" else 1)

    a.execute("INSERT INTO files VALUES ('y', 2, NULL)")  # written between the crash and the restart
    restarted = a.new_sync()
    assert restarted.sync().pushed == 2  # the interrupted range again, alone in its object, then the later write in another
    after = {key: S3Access(bucket).get_s3_object_metadata(key).etag for key in keys(bucket, "changes")}
    assert len(after) == 2
    assert all(after[key] == etag for key, etag in before.items())  # the object that was already there is untouched
    b.sync.sync()
    assert b.rows() == a.rows() == [("x", 1, None), ("y", 2, None)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_local_reads_and_writes_work_offline_g1(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch) -> None:
    a = Replica(tmp_path, bucket, "a")

    offline: list[Exception] = [offline_error()]
    for request in ("write_bytes", "keys"):
        fail_requests(monkeypatch, request, offline)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    with pytest.raises(EndpointConnectionError):
        a.sync.sync()
    a.execute("UPDATE files SET size = 2")
    assert a.rows() == [("x", 2, None)]
    offline.clear()
    assert a.sync.sync().pushed == 2  # everything written offline is pushed once the bucket is back


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_bucket_has_the_one_schema_and_a_schema_change_is_a_new_version_that_every_replica_starts_over_with(tmp_path: Path, bucket: str) -> None:
    a, b, c = (Replica(tmp_path, bucket, name) for name in "abc")
    assert a.sync.global_schema() is None  # nothing has synced yet
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()  # the first replica writes the schema
    sync_all(b, c)
    assert a.sync.global_schema() == GlobalSchema(1, {"files": FILES_SCHEMA})
    # a changes its tables and carries on as if nothing had happened: it is a itself that is told, before it pushes.
    a.execute("ALTER TABLE files ADD COLUMN owner TEXT", "INSERT INTO files VALUES ('y', 2, NULL, 'me')")
    with pytest.raises(SchemaMismatchError, match="other tables or columns for schema version 1"):
        a.new_sync().sync()
    assert len(keys(bucket, "changes")) == 1
    assert b.sync.sync() == SyncResult()  # the others are not affected
    # Nor may it call it version 2 without starting over.
    with pytest.raises(SchemaMismatchError, match="has synced under schema version 1, not 2"):
        a.new_sync(schema_version=2)
    # What a schema change takes: change the tables, start over, and sync as the next version.
    a2 = a.start_over(schema_version=2)
    with pytest.raises(SchemaMismatchError, match="change_schema"):
        a2.sync()  # a sync never makes a schema change, whatever the version says
    assert keys(bucket, "schemas") == ["db/schemas/0000000001.json.gz"] and len(keys(bucket, "changes")) == 1
    a2.change_schema()
    a2.change_schema()  # again does nothing more
    assert a2.sync().pushed == 2  # the rows as they are now
    # A schema change is the nuclear option: everything that was synced under version 1 is deleted, its schema too.
    assert keys(bucket, "schemas") == ["db/schemas/0000000002.json.gz"]
    assert keys(bucket, "replicas") == keys(bucket, "changes") == keys(bucket, "snapshots") == []
    assert len(keys(bucket, "changes", 2)) == 1  # version 2 syncs under its own keys
    assert b.sync.global_schema() == GlobalSchema(2, {"files": WIDER})
    # The others learn of it at their next sync, and stop.
    with pytest.raises(SchemaMismatchError, match="is now version 2, and this replica has version 1"):
        b.sync.sync()
    b.execute("ALTER TABLE files ADD COLUMN owner TEXT")
    b2 = b.start_over(schema_version=2)
    b2.change_schema()  # as every computer's migration calls it: the change has been made, so nothing happens
    assert keys(bucket, "schemas") == ["db/schemas/0000000002.json.gz"] and len(keys(bucket, "changes", 2)) == 1
    for sync in (b2, a2, b2):
        sync.sync()
    assert a.rows() == b.rows() == [("x", 1, None, None), ("y", 2, None, "me")]
    # A replica whose tables are not those of version 2 can not be version 2.
    c2 = c.start_over(schema_version=2)
    with pytest.raises(SchemaMismatchError, match="other tables or columns for schema version 2"):
        c2.sync()
    with pytest.raises(SchemaMismatchError, match="other tables or columns for schema version 2"):
        c2.change_schema()  # nor does this make its tables version 2
    assert c.rows() == [("x", 1, None)]
    assert len(keys(bucket, "changes", 2)) == 2  # nothing was deleted
    # A version that skips some is as good as the next: a peer that was away for several changes arrives at the newest.
    start_over(c.db)
    c.execute("ALTER TABLE files ADD COLUMN owner TEXT", "ALTER TABLE files ADD COLUMN colour TEXT")
    c5 = c.new_sync(schema_version=5)
    c5.change_schema()
    assert keys(bucket, "schemas") == ["db/schemas/0000000005.json.gz"] and S3Access(bucket).keys("db/v2/") == []
    with pytest.raises(SchemaMismatchError, match="is now version 5, and this replica has version 2"):
        a2.change_schema()  # an earlier version can not be brought back


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_replicas_that_change_the_schema_at_the_same_time_agree_or_one_is_refused(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a", WIDER, schema_version=2), Replica(tmp_path, bucket, "b", WIDER, schema_version=2)
    other = Replica(tmp_path, bucket, "c", "CREATE TABLE files (path TEXT PRIMARY KEY, size INTEGER, note TEXT, colour TEXT)", schema_version=2)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL, 'me')")
    # Both find no version 2 in the bucket and both write it: the bucket keeps the first, and the second compares with it.
    b.sync._bucket.put_schema(b.sync.replica, 2, b.sync._local.schema, [])
    sync_all(a, b)
    assert b.rows() == [("x", 1, None, "me")]
    assert len(keys(bucket, "schemas")) == 1
    with pytest.raises(SchemaMismatchError, match="other tables or columns"):
        other.sync.sync()  # the one whose version 2 is another schema
    with pytest.raises(ValueError, match="schema_version"):
        Sync(a.db, bucket, "db", ["files"], poll_s=60.0, schema_version=0)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_schema_mismatch_ends_the_background_thread(tmp_path: Path, bucket: str, thread_failure_expected: None) -> None:
    a = Replica(tmp_path, bucket, "a", WIDER)
    b = Replica(tmp_path, bucket, "b", notifications=False, **FAST)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL, 'me')")
    a.sync.sync()
    b.sync.start()
    wait_for(lambda: b.sync.failure is not None)
    b.sync.stop()
    assert isinstance(b.sync.failure, SchemaMismatchError)
    assert b.rows() == []


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_start_over_removes_what_dsqlite_keeps_and_leaves_the_applications_tables(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    a.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, text TEXT)", "INSERT INTO notes VALUES (1, 'kept')", "INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    start_over(a.db)
    start_over(a.db)  # again is harmless
    assert trigger_tables(a.db) == {}
    assert [name for (name,) in rows(a.db, "sqlite_master WHERE name LIKE 'dsqlite%'", "name")] == []
    assert a.rows() == [("x", 1, None)] and rows(a.db, "notes", "id") == [(1, "kept")]
    a.execute("INSERT INTO files VALUES ('y', 2, NULL)")  # not recorded: there are no triggers
    again = a.new_sync()  # the same bucket and name would do too, as a new replica
    assert again.replica != a.sync.replica
    assert again.sync().pushed == 2  # the rows as they are, recorded as written now


CHILD = """
CREATE TABLE child (id TEXT PRIMARY KEY, parent TEXT);
"""
# Refuses a child whose parent is not there, as a foreign key would.
NEEDS_PARENT = "CREATE TRIGGER needs_parent BEFORE INSERT ON child WHEN NOT EXISTS (SELECT 1 FROM files WHERE path = NEW.parent) BEGIN SELECT RAISE(ABORT, 'no parent'); END"


def family(directory: Path, bucket: str, name: str, **kwargs: object) -> Replica:
    """A replica with the files table and a child table whose rows need a row of files."""
    return Replica(directory, bucket, name, FILES_SCHEMA, CHILD, NEEDS_PARENT, tables=("files", "child"), **kwargs)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_change_that_needs_another_replicas_change_is_applied_after_it_in_the_same_sync(
    tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    a, b, c = (family(tmp_path, bucket, name) for name in "abc")
    a.execute("INSERT INTO files VALUES ('p', 1, NULL)")
    sync_all(a, b)
    b.execute("INSERT INTO child VALUES ('k', 'p')")  # needs what a wrote
    b.sync.sync()
    # Whichever of the two c pulls first, it ends with both: if the child comes first, it is tried again after the parent.
    monkeypatch.setattr(Bucket, "members", lambda self: ([b.sync.replica, a.sync.replica], set()))  # the child's first
    result = c.sync.sync()
    assert (result.applied, result.held) == (2, [])
    assert rows(c.db, "child", "id") == [("k", "p")]
    assert "no parent" in caplog.text  # it was refused the first time round


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_change_that_violates_a_local_constraint_waits_without_stopping_the_sync_and_is_applied_when_it_can_be(tmp_path: Path, bucket: str, caplog: pytest.LogCaptureFixture) -> None:
    a, b, c = (family(tmp_path, bucket, name) for name in "abc")
    a.execute("INSERT INTO files VALUES ('p', 1, NULL)", "INSERT INTO child VALUES ('k', 'p')")
    a.sync.sync()
    c.execute("INSERT INTO files VALUES ('other', 3, NULL)")
    c.sync.sync()
    # b's own data does not allow a's object: here, a check of b's that the others do not have.
    b.execute(NO_P)
    b.execute("INSERT INTO files VALUES ('mine', 2, NULL)")
    result = b.sync.sync()
    assert result.held == [a.sync.replica]
    assert (result.pushed, result.applied) == (1, 1)  # its own change is pushed, and c's is applied
    assert "no p here" in caplog.text
    assert rows(b.db, "child", "id") == []  # nothing of the object was applied
    assert b.sync.sync().held == [a.sync.replica]  # it waits, and is tried again
    with b.sync:  # nor does it end the background thread
        wait_for(lambda: b.sync.status.last_synced is not None)
        assert b.sync.failure is None
    b.execute("DROP TRIGGER no_p")  # the application makes room for it
    result = b.sync.sync()
    assert (result.applied, result.held) == (2, [])
    assert rows(b.db, "child", "id") == [("k", "p")]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_snapshot_that_violates_a_local_constraint_waits_too(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    a.execute("INSERT INTO files VALUES ('p', 1, NULL)")
    a.sync.sync()
    a.sync.snapshot()
    b = Replica(tmp_path, bucket, "b")
    b.execute(NO_P)
    assert b.sync.sync().held == ["snapshot"]
    b.execute("DROP TRIGGER no_p")
    assert b.sync.sync().held == []
    assert b.rows() == [("p", 1, None)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_one_replicas_snapshot_serves_them_all(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a", snapshot_every=2), Replica(tmp_path, bucket, "b", snapshot_every=2)
    b.sync.sync()  # b is there from the start, so it pulls a's objects and does not start from a snapshot
    for number in range(2):
        a.execute(f"INSERT INTO files VALUES ('{number}', {number}, NULL)")
        a.sync.sync()
    (first,) = keys(bucket, "snapshots")  # a's, after its second push
    b.sync.sync()  # b has pulled two objects, so one is due for it as well: it finds a's and uploads none
    assert keys(bucket, "snapshots") == [first]
    b.execute("INSERT INTO files VALUES ('b', 9, NULL)")
    b.sync.sync()  # one object since: not due
    assert keys(bucket, "snapshots") == [first]
    b.execute("INSERT INTO files VALUES ('c', 9, NULL)")
    b.sync.sync()  # two since, and no newer snapshot than the one it knows: this one is b's to upload
    assert len(keys(bucket, "snapshots")) == 2


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_replicas_differ_in_when_their_snapshot_is_due(tmp_path: Path, bucket: str) -> None:
    replicas = [Replica(tmp_path, bucket, f"r{number}", snapshot_every=1000) for number in range(12)]
    due = {replica.sync._snapshot_due() for replica in replicas}
    assert all(1000 <= number < 1250 for number in due)
    assert len(due) > 6  # spread out, so one finds a snapshot due before the others and theirs is not needed
    assert Replica(tmp_path, bucket, "exact", snapshot_every=2).sync._snapshot_due() == 2  # too few to spread


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_new_replica_starts_from_a_snapshot(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)", "INSERT INTO files VALUES ('gone', 1, NULL)")
    sync_all(a, b)
    b.execute("UPDATE files SET size = 2 WHERE path = 'x'", "DELETE FROM files WHERE path = 'gone'")
    sync_all(b, a)
    a.sync.snapshot()
    b.execute("INSERT INTO files VALUES ('after', 3, NULL)")  # after the snapshot
    b.sync.sync()

    c = Replica(tmp_path, bucket, "c")
    read = calls(c.sync, "get_changes")
    c.sync.sync()
    assert c.rows() == b.rows() == [("after", 3, None), ("x", 2, None)]
    assert len(read) == 1  # only the change object written after the snapshot was read

    replay = Replica(tmp_path, bucket, "replay")  # the same state as replaying every change
    replay.sync._bucket.newest_snapshot = lambda: None  # type: ignore[method-assign]
    replay.sync.sync()
    assert replay.rows() == c.rows()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_snapshot_is_taken_automatically(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a", snapshot_every=2)
    for index in range(3):
        a.execute(f"INSERT INTO files VALUES ('k{index}', 1, NULL)")
        a.sync.sync()
    assert len(keys(bucket, "snapshots")) == 1


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_full_history_comes_from_the_bucket_and_restore_syncs(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    a.execute("UPDATE files SET size = 2")
    a.sync.sync()
    a.sync.snapshot()
    b.sync.sync()  # b starts from the snapshot, so locally it only knows the current state
    assert [change.row and change.row["size"] for change in b.sync.history("files", "x")] == [2]
    full = b.sync.history("files", "x", full=True)
    assert [change.row and change.row["size"] for change in full] == [1, 2]
    b.sync.restore("files", "x", full[1].stamp)  # a state b holds
    b.execute("UPDATE files SET size = 3")
    sync_all(b, a)
    a.sync.restore("files", "x", a.sync.history("files", "x")[0].stamp)
    sync_all(a, b)
    assert a.rows() == b.rows() == [("x", 1, None)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_copied_database_is_detected_and_fixed_with_a_new_replica_id(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    copy_db, copy = copy_of(tmp_path, a)
    assert copy.replica == a.sync.replica
    execute(copy_db, "UPDATE files SET size = 2")
    a.sync.sync()
    with pytest.raises(ReplicaIdConflictError):
        copy.sync()
    assert copy.new_replica_id() != a.sync.replica
    copy.sync()
    a.sync.sync()
    assert a.rows() == [("x", 2, None)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_background_sync_without_notifications(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a", notifications=False, **FAST)
    b = Replica(tmp_path, bucket, "b", notifications=False, **FAST)
    with a.sync, b.sync:
        a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
        wait_for(lambda: b.rows() == [("x", 1, None)])
        b.execute("UPDATE files SET size = 2")
        wait_for(lambda: a.rows() == [("x", 2, None)])


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_wake_makes_the_background_thread_sync_before_its_next_poll(tmp_path: Path, bucket: str) -> None:
    # No notifications and a poll interval far longer than the test, so only wake() can deliver the change in time.
    a = Replica(tmp_path, bucket, "a", notifications=False, **WOKEN)
    b = Replica(tmp_path, bucket, "b")
    a.sync.wake()  # not started: nothing happens
    with a.sync:
        wait_for(lambda: a.sync.usage.tier1_requests > 0)  # the first cycle has listed the bucket
        time.sleep(0.5)  # and has ended
        b.execute("INSERT INTO files VALUES ('x', 1, NULL)")
        b.sync.sync()
        time.sleep(0.5)
        assert a.rows() == []  # not pulled: a is waiting for its poll interval to pass
        a.sync.wake()
        wait_for(lambda: a.rows() == [("x", 1, None)])


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_background_sync_is_woken_by_a_notification(tmp_path: Path, bucket: str) -> None:
    # The poll interval is far longer than the test, so only a notification can deliver the change in time.
    a = Replica(tmp_path, bucket, "a", **WOKEN)
    b = Replica(tmp_path, bucket, "b", **WOKEN)
    a.sync.start()
    b.sync.start()
    try:
        wait_for(lambda: all(replica.sync._worker is not None and replica.sync._worker._sub is not None for replica in (a, b)))
        time.sleep(2.0)  # let both subscriptions finish being set up
        a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
        wait_for(lambda: b.rows() == [("x", 1, None)], timeout_s=60.0)
        wait_for(lambda: b.sync.status.last_trigger == "notification")
    finally:
        a.sync.stop()
        b.sync.stop()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_background_thread_survives_being_offline_and_reports_faults(
    tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, thread_failure_expected: None
) -> None:
    a = Replica(tmp_path, bucket, "a", notifications=False, **FAST)
    failure: list[Exception] = [offline_error()]
    fail_requests(monkeypatch, "keys", failure)
    a.sync.start()
    wait_for(lambda: "sync postponed" in caplog.text)  # offline: a warning, and the thread carries on
    assert a.sync.failure is None
    failure[0] = ZeroDivisionError("a fault")
    worker = a.sync._worker
    assert worker is not None
    wait_for(lambda: not worker.is_alive())
    assert isinstance(a.sync.failure, ZeroDivisionError)
    with pytest.raises(ZeroDivisionError):
        a.sync.raise_if_failed()
    a.sync.stop()  # does not raise: the application has the fault already, or asks for it
    assert isinstance(a.sync.failure, ZeroDivisionError)  # it is kept
    assert isinstance(a.sync.status.problem, ZeroDivisionError) and not a.sync.status.running
    with pytest.raises(ZeroDivisionError):
        a.sync.raise_if_failed()
    failure.clear()
    with a.sync:  # started again: the fault of the run before is gone
        assert a.sync.failure is None
        wait_for(lambda: a.sync.status.last_synced is not None)
    assert a.sync.failure is None


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_usage_counts_the_requests_and_bytes_of_a_sync(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    assert a.sync.usage == Usage()  # creating a Sync makes no request
    a.execute("INSERT INTO files VALUES ('x', 1, 'from a')")
    a.sync.sync()
    pushed = a.sync.usage
    assert pushed.uploads == 3  # the schema, the replica's registration and its one change object
    assert pushed.downloads == 1  # the schema, to compare with
    assert pushed.uploaded_bytes == size(bucket, keys(bucket, "schemas") + keys(bucket, "replicas") + keys(bucket, "changes"))
    assert pushed.tier1_requests > pushed.uploads  # the bucket listings of the pull as well
    assert pushed.tier2_requests >= pushed.uploads  # each write is checked
    b.sync.sync()
    pulled = b.sync.usage
    registration = size(bucket, [f"db/replicas/{b.sync.replica}.json.gz"])
    assert (pulled.uploads, pulled.uploaded_bytes, pulled.downloads) == (1, registration, 2)  # its registration; the schema and the change object
    assert pulled.downloaded_bytes == size(bucket, keys(bucket, "schemas") + keys(bucket, "changes"))
    assert a.sync.usage == pushed  # each Sync counts its own
    both = pushed + pulled
    assert (both.uploads, both.downloads, both.tier1_requests) == (4, 3, pushed.tier1_requests + pulled.tier1_requests)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_stored_is_the_number_and_size_of_the_objects_of_the_database_from_every_replica(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    assert a.sync.stored() == Stored()
    a.execute("INSERT INTO files VALUES ('x', 1, 'from a')")
    a.sync.sync()
    b.execute("INSERT INTO files VALUES ('y', 2, 'from b')")
    b.sync.sync()
    a.sync.snapshot()
    S3Access(bucket).write_bytes(b"not of this database", "another/changes/x")
    names = [key for kind in ("schemas", "replicas", "changes", "snapshots", "snapshot-parts") for key in keys(bucket, kind)]
    assert len(names) == 7  # the schema, two registrations, two change objects, and a snapshot with its one part
    listings = a.sync.usage.tier1_requests
    stored = a.sync.stored()
    assert stored == b.sync.stored() == Stored(objects=7, size=size(bucket, names))
    assert a.sync.usage.tier1_requests == listings + 1  # asking is a request, and is counted


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_usage_includes_the_background_thread(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a", notifications=False, **FAST)
    with a.sync:
        a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
        wait_for(lambda: a.sync.usage.uploads == 3)  # the schema, the registration and the change object


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_row_deleted_by_a_replace_is_deleted_on_the_other_replica(tmp_path: Path, bucket: str) -> None:
    schema = "CREATE TABLE files (path TEXT PRIMARY KEY, size INTEGER, note TEXT UNIQUE)"
    a, b = Replica(tmp_path, bucket, "a", schema), Replica(tmp_path, bucket, "b", schema)
    a.execute("INSERT INTO files VALUES ('x', 1, 'only one')")
    sync_all(a, b)
    assert b.rows() == [("x", 1, "only one")]
    a.execute("INSERT OR REPLACE INTO files VALUES ('y', 2, 'only one')")  # deletes x on a
    sync_all(a, b)
    assert a.rows() == b.rows() == [("y", 2, "only one")]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_changes_of_a_table_that_is_not_synced_any_more_are_not_uploaded(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    a.execute("CREATE TABLE other (id TEXT PRIMARY KEY)")
    both = a.new_sync(["files", "other"])
    a.execute("INSERT INTO other VALUES ('o')")
    only_files = a.new_sync()
    assert only_files.sync().pushed == 0
    assert keys(bucket, "changes") == []  # no empty change object
    a.execute("INSERT INTO other VALUES ('p')", "INSERT INTO files VALUES ('x', 1, NULL)")
    assert only_files.sync().pushed == 1
    assert len(keys(bucket, "changes")) == 1
    assert both.replica == only_files.replica


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_snapshot_is_due_after_snapshot_every_objects_of_every_run(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a", snapshot_every=2)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    assert keys(bucket, "snapshots") == []
    again = a.new_sync(snapshot_every=2)  # as the next run of the application
    a.execute("INSERT INTO files VALUES ('y', 1, NULL)")
    again.sync()
    assert len(keys(bucket, "snapshots")) == 1
    a.execute("INSERT INTO files VALUES ('z', 1, NULL)")
    again.sync()
    assert len(keys(bucket, "snapshots")) == 1  # counting started again


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize("refusal", [client_error("SlowDown", 503), client_error("InternalError", 500), client_error("ExpiredToken", 400), client_error("TooManyRequests", 429)])
def test_the_background_thread_survives_a_refusal_that_passes(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, refusal: ClientError) -> None:
    a = Replica(tmp_path, bucket, "a", notifications=False, **FAST)
    refusals: list[Exception] = [refusal]
    fail_requests(monkeypatch, "keys", refusals)
    with a.sync:
        wait_for(lambda: "AWS refused the request for now" in caplog.text)
        assert a.sync.failure is None
        refusals.clear()  # AWS accepts requests again
        a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
        wait_for(lambda: len(keys(bucket, "changes")) == 1)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_background_thread_ends_on_a_refusal_that_does_not_pass(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch, thread_failure_expected: None) -> None:
    a = Replica(tmp_path, bucket, "a", notifications=False, **FAST)
    fail_requests(monkeypatch, "keys", [client_error("AccessDenied", 403)])
    a.sync.start()
    wait_for(lambda: a.sync.failure is not None)
    a.sync.stop()
    with pytest.raises(ClientError, match="AccessDenied"):
        a.sync.raise_if_failed()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_background_thread_survives_being_offline_when_the_notifications_start(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    offline = [True]

    class PubOrOffline(Pub):  # type: ignore[misc]
        def __init__(self, *args: object, **kwargs: object) -> None:
            if offline:
                raise offline_error()
            super().__init__(*args, **kwargs)

    monkeypatch.setattr("dsqlite._worker.Pub", PubOrOffline)
    a = Replica(tmp_path, bucket, "a", **FAST)
    a.sync.start()
    try:
        wait_for(lambda: "AWS could not be reached" in caplog.text)
        worker = a.sync._worker
        assert worker is not None and worker.is_alive() and worker._pub is None and worker._sub is None
        offline.clear()
        wait_for(lambda: worker._pub is not None and worker._sub is not None)
        assert a.sync.failure is None
    finally:
        a.sync.stop()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_status_follows_the_background_syncing(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch, thread_failure_expected: None) -> None:
    a = Replica(tmp_path, bucket, "a", notifications=False, **FAST)
    assert a.sync.status == SyncStatus()  # not started, and nothing to push
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    assert a.sync.status == SyncStatus(unpushed=True)
    before = time.time()
    a.sync.start()
    wait_for(lambda: a.sync.status.last_synced is not None and not a.sync.status.unpushed)
    status = a.sync.status
    assert status.running and status.problem is None
    assert status.last_synced is not None and before <= status.last_synced <= time.time()

    failures: list[Exception] = [offline_error()]
    fail_requests(monkeypatch, "keys", failures)
    wait_for(lambda: isinstance(a.sync.status.problem, EndpointConnectionError))  # offline: postponed, and still running
    offline = a.sync.status
    assert offline.running and offline.last_synced is not None  # when it last did sync is kept
    synced_before = offline.last_synced
    failures.clear()
    wait_for(lambda: a.sync.status.problem is None)  # back: the problem is gone
    assert (a.sync.status.last_synced or 0) > synced_before
    wait_for(lambda: not a.sync.status.syncing)
    with monkeypatch.context() as patch:
        patch.setattr(a.sync, "sync", lambda: time.sleep(0.5) or SyncResult())  # a cycle that takes a while
        a.sync.wake()
        wait_for(lambda: a.sync.status.syncing)

    failures.append(ZeroDivisionError("a fault"))
    wait_for(lambda: not a.sync.status.running)
    stopped = a.sync.status
    assert isinstance(stopped.problem, ZeroDivisionError) and stopped.problem is a.sync.failure
    assert not stopped.syncing


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_status_says_what_made_the_background_thread_sync(tmp_path: Path, bucket: str) -> None:
    # No notifications and a poll interval far longer than the test, so each sync here has one known cause.
    a = Replica(tmp_path, bucket, "a", notifications=False, **WOKEN)
    assert a.sync.status.last_trigger is None
    with a.sync:
        wait_for(lambda: a.sync.status.last_trigger == "start")
        started = a.sync.status.last_synced
        assert started is not None
        a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
        wait_for(lambda: a.sync.status.last_trigger == "local")
        pushed = a.sync.status.last_synced
        assert pushed is not None and pushed > started and not a.sync.status.unpushed
        time.sleep(0.3)
        assert a.sync.status.last_synced == pushed  # nothing makes it sync again
        a.sync.wake()
        wait_for(lambda: a.sync.status.last_trigger == "manual")
        assert (a.sync.status.last_synced or 0) > pushed  # a manual sync is a sync: the time is the time of the latest
    polling = Replica(tmp_path, bucket, "b", notifications=False, **FAST)
    with polling.sync:
        wait_for(lambda: polling.sync.status.last_trigger == "poll")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_on_sync_is_told_of_each_background_sync_with_what_made_it_and_what_it_did(tmp_path: Path, bucket: str) -> None:
    events: list[SyncEvent] = []
    # No notifications and a poll interval far longer than the test, so each sync here has one known cause.
    a = Replica(tmp_path, bucket, "a", notifications=False, **WOKEN, on_sync=events.append)
    b = Replica(tmp_path, bucket, "b")
    before = time.time()
    with a.sync:
        wait_for(lambda: len(events) == 1)
        assert (events[0].trigger, events[0].result) == ("start", SyncResult())  # a sync that found no change is told too
        a.execute("INSERT INTO files VALUES ('x', 1, NULL)", "INSERT INTO files VALUES ('y', 2, NULL)")
        wait_for(lambda: len(events) == 2)
        assert (events[1].trigger, events[1].result) == ("local", SyncResult(pushed=2))
        b.execute("INSERT INTO files VALUES ('z', 3, NULL)")
        b.sync.sync()
        a.sync.wake()
        wait_for(lambda: len(events) == 3)
        assert (events[2].trigger, events[2].result) == ("manual", SyncResult(applied=1))
        assert before <= events[0].when <= events[1].when <= events[2].when <= time.time()
    assert a.sync.sync() == SyncResult()  # a call of sync() returns its result, and is not told
    assert len(events) == 3


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_an_exception_of_on_sync_ends_the_background_thread(tmp_path: Path, bucket: str, thread_failure_expected: None) -> None:
    def fails(event: SyncEvent) -> None:
        raise ValueError("the application's fault")

    a = Replica(tmp_path, bucket, "a", notifications=False, on_sync=fails, **FAST)
    a.sync.start()
    wait_for(lambda: a.sync.failure is not None)
    assert not a.sync.status.syncing
    a.sync.stop()
    with pytest.raises(ValueError, match="the application's fault"):
        a.sync.raise_if_failed()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_leaving_the_with_block_raises_the_fault_that_ended_the_background_thread(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch, thread_failure_expected: None) -> None:
    a = Replica(tmp_path, bucket, "a", notifications=False, **FAST)
    fail_requests(monkeypatch, "keys", [ZeroDivisionError("a fault")])
    with pytest.raises(ZeroDivisionError), a.sync:
        wait_for(lambda: a.sync.failure is not None)
    with pytest.raises(KeyError), a.sync:  # an exception of the block itself is the one that is raised
        wait_for(lambda: a.sync.failure is not None)
        raise KeyError("the block's own")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize("unpushed_change", [False, True])
def test_a_bucket_that_does_not_exist_is_a_bucket_not_found_error(tmp_path: Path, unpushed_change: bool, thread_failure_expected: None) -> None:
    # With nothing to push the sync first lists the bucket, otherwise it first writes to it: S3 says the two differently.
    missing = f"dsqlite-test-{uuid.uuid4().hex}"
    a = Replica(tmp_path, missing, "a", notifications=False, **FAST)
    if unpushed_change:
        a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    with pytest.raises(BucketNotFoundError, match=missing):
        a.sync.sync()
    with pytest.raises(BucketNotFoundError):
        a.sync.stored()
    a.sync.start()
    wait_for(lambda: a.sync.failure is not None)  # it does not pass by itself, so it ends the background thread
    a.sync.stop()
    assert isinstance(a.sync.failure, BucketNotFoundError)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_poll_interval_has_no_default_and_can_be_changed_while_syncing(tmp_path: Path, bucket: str) -> None:
    db = make_database(tmp_path, FILES_SCHEMA, name="none")
    with pytest.raises(TypeError, match="poll_s"):
        Sync(db, bucket, "db", ["files"])  # type: ignore[call-arg]
    with pytest.raises(ValueError, match="poll_s"):
        Sync(db, bucket, "db", ["files"], poll_s=0)
    # No notifications and a poll interval far longer than the test, so nothing delivers the change in time.
    a = Replica(tmp_path, bucket, "a", notifications=False, **WOKEN)
    b = Replica(tmp_path, bucket, "b")
    assert a.sync.poll_s == 3600.0
    with pytest.raises(ValueError, match="poll_s"):
        a.sync.poll_s = -1
    with a.sync:
        wait_for(lambda: a.sync.status.last_trigger == "start")
        b.execute("INSERT INTO files VALUES ('x', 1, NULL)")
        b.sync.sync()
        time.sleep(0.5)
        assert a.rows() == []  # a is waiting for its hour to pass
        a.sync.poll_s = 0.1  # which now ends the wait it is in
        wait_for(lambda: a.rows() == [("x", 1, None)])
        assert a.sync.status.last_trigger == "poll"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_first_push_of_a_run_is_notified_once_the_notifications_have_started(tmp_path: Path, bucket: str) -> None:
    # The poll interval is far longer than the test, so only a notification can deliver the change in time.
    a = Replica(tmp_path, bucket, "a", **WOKEN)
    b = Replica(tmp_path, bucket, "b", **WOKEN)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")  # written before a starts: its first cycle pushes it
    b.sync.start()
    try:
        wait_for(lambda: b.sync._worker is not None and b.sync._worker._sub is not None)
        time.sleep(2.0)  # let the subscription finish being set up
        a.sync.start()  # its notifications start after that push
        try:
            wait_for(lambda: b.rows() == [("x", 1, None)], timeout_s=60.0)
            # The row is there before the sync that brought it is over, which is when its trigger is recorded.
            wait_for(lambda: b.sync.status.last_trigger == "notification", timeout_s=60.0)
        finally:
            a.sync.stop()
    finally:
        b.sync.stop()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_new_snapshot_deletes_the_old_ones_but_the_newest_two_and_no_change_object(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    made = []
    for number in range(4):
        a.execute(f"INSERT INTO files VALUES ('{number}', {number}, NULL)")
        a.sync.sync()
        made.append(a.sync.snapshot())
        assert keys(bucket, "snapshots") == made[-2:]  # the one just made, and the one before it
    assert len(keys(bucket, "changes")) == 4  # the full history stays
    b = Replica(tmp_path, bucket, "b")
    b.sync.sync()  # a new replica starts from the newest
    assert b.rows() == a.rows()
    assert len(b.rows()) == 4


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_credentials_that_may_not_delete_leave_the_old_snapshots_with_a_warning(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    refusals: list[Exception] = [client_error("AccessDenied", 403, "DeleteObject")]
    fail_requests(monkeypatch, "delete_object", refusals)
    a = Replica(tmp_path, bucket, "a")
    made = [a.sync.snapshot() for _number in range(3)]  # each is made, and syncing carries on
    assert keys(bucket, "snapshots") == made
    assert "s3:DeleteObject" in caplog.text
    assert a.sync.sync() == SyncResult()
    refusals[0] = client_error("InternalError", 500, "DeleteObject")  # any other refusal is not swallowed
    with pytest.raises(ClientError, match="InternalError"):
        a.sync.snapshot()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_rows_that_were_there_before_syncing_do_not_win_over_synced_writes(tmp_path: Path, bucket: str) -> None:
    a, late = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "late")
    for replica in (a, late):  # both have the same rows, e.g. after a schema change, and start over
        start_over(replica.db)
        replica.execute("INSERT INTO files VALUES ('edited', 1, 'old')", "INSERT INTO files VALUES ('deleted', 1, 'old')", "INSERT INTO files VALUES ('same', 1, 'old')")
    late.execute("INSERT INTO files VALUES ('only late has', 5, NULL)")
    first = a.new_sync()
    first.sync()
    a.execute("UPDATE files SET note = 'new' WHERE path = 'edited'", "DELETE FROM files WHERE path = 'deleted'")
    first.sync()
    time.sleep(0.01)
    second = late.new_sync()  # starts later: its rows are not thereby newer than what a has synced
    for sync in (second, first, second):
        sync.sync()
    assert a.rows() == late.rows() == [("edited", 1, "new"), ("only late has", 5, None), ("same", 1, "old")]
    found = second.history("files", "same")[0]
    assert (found.stamp.wall_ms, found.stamp.counter, found.row) == (0, 0, {"path": "same", "size": 1, "note": "old"})
    late.execute("UPDATE files SET note = 'newer' WHERE path = 'same'")  # a write after that is a write like any other
    for sync in (second, first):
        sync.sync()
    assert ("same", 1, "newer") in a.rows()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_new_schema_version_deletes_what_was_synced_before_schemas_were_written_and_finishes_a_deletion(
    tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    a.sync.snapshot()
    S3Access(bucket).delete_object("db/schemas/0000000001.json.gz")  # as a bucket that an earlier dsqlite synced with
    S3Access(bucket).write_bytes(b"not of this database", "another/changes/x")
    refusals: list[Exception] = [client_error("AccessDenied", 403, "DeleteObject")]
    fail_requests(monkeypatch, "delete_object", refusals)
    a2 = a.start_over(schema_version=2)
    with pytest.raises(SchemaMismatchError, match="change_schema"):
        a2.sync()  # what was synced before schemas were written is version 1: replacing it is a schema change
    a2.change_schema()  # these credentials may not delete: a warning, and the change is made
    assert "s3:DeleteObject" in caplog.text and "schema version 1" in caplog.text
    assert len(keys(bucket, "changes")) == 1 and len(keys(bucket, "snapshots")) == 1
    assert a2.sync().pushed == 1
    refusals.clear()  # now they may
    a2.change_schema()  # called again, it deletes what it could not
    assert keys(bucket, "replicas") == keys(bucket, "changes") == keys(bucket, "snapshots") == []
    # A deletion that did not finish leaves the version's schema, and what was not deleted yet.
    S3Access(bucket).write_bytes(S3Access(bucket).read_bytes("db/schemas/0000000002.json.gz"), "db/schemas/0000000001.json.gz")
    S3Access(bucket).write_bytes(b"left over", "db/changes/gone/00000000000000000001.json.gz")
    b.start_over(schema_version=2).sync()  # the next replica of the new version finishes it
    assert keys(bucket, "replicas") == keys(bucket, "changes") == keys(bucket, "snapshots") == []
    assert keys(bucket, "schemas") == ["db/schemas/0000000002.json.gz"]
    assert S3Access(bucket).keys("another/") == ["another/changes/x"]  # nothing of another database
    assert b.rows() == [("x", 1, None)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_snapshot_is_not_uploaded_by_a_replica_of_another_schema(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    a.sync.sync()
    other = Replica(tmp_path, bucket, "other", WIDER)
    with pytest.raises(SchemaMismatchError):
        other.sync.snapshot()
    assert keys(bucket, "snapshots") == []


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_running_background_thread_learns_of_a_schema_change_and_ends(tmp_path: Path, bucket: str, thread_failure_expected: None) -> None:
    a = Replica(tmp_path, bucket, "a")
    b = Replica(tmp_path, bucket, "b", notifications=False, **FAST)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    b.sync.start()
    wait_for(lambda: b.rows() == [("x", 1, None)])
    assert b.sync.failure is None
    a.execute("ALTER TABLE files ADD COLUMN owner TEXT")
    a.start_over(schema_version=2).change_schema()
    wait_for(lambda: b.sync.failure is not None)
    assert isinstance(b.sync.failure, SchemaMismatchError) and "is now version 2" in str(b.sync.failure)
    b.sync.stop()
    assert b.rows() == [("x", 1, None)]  # its tables are as they were


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_an_object_deleted_by_a_schema_change_during_a_sync_is_a_schema_mismatch(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    real_read = S3Access.read_bytes
    changed: list[str] = []

    def read_after_the_change(self: S3Access, s3_key: str) -> bytes:
        if "/changes/" in s3_key and not changed:  # b has listed a's change object: now a changes the schema
            changed.append(s3_key)
            a.execute("ALTER TABLE files ADD COLUMN owner TEXT")
            a.start_over(schema_version=2).change_schema()
        return real_read(self, s3_key)

    monkeypatch.setattr(S3Access, "read_bytes", read_after_the_change)
    with pytest.raises(SchemaMismatchError, match="is now version 2, and this replica has version 1"):
        b.sync.sync()
    assert changed and b.rows() == []
    # An object that is missing for another reason is still S3's error.
    a2 = a.new_sync(schema_version=2)
    a.execute("INSERT INTO files VALUES ('y', 2, NULL, 'me')")
    a2.sync()
    c = Replica(tmp_path, bucket, "c", WIDER, schema_version=2)

    def read_what_is_gone(self: S3Access, s3_key: str) -> bytes:
        if "/changes/" in s3_key:
            S3Access(bucket).delete_object(s3_key)
        return real_read(self, s3_key)

    monkeypatch.setattr(S3Access, "read_bytes", read_what_is_gone)
    with pytest.raises(ClientError, match="NoSuchKey"):
        c.sync.sync()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_deleted_row_written_again_while_the_triggers_were_away_is_recorded_and_syncs(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('x', 1, 'first')", "INSERT INTO files VALUES ('kept', 1, NULL)")
    sync_all(a, b)
    a.execute("DELETE FROM files WHERE path = 'x'")
    sync_all(a, b)
    assert b.rows() == [("kept", 1, None)]
    b.execute(*(f'DROP TRIGGER "{name}"' for name in trigger_tables(b.db)))  # as while the table is not synced
    b.execute("INSERT INTO files VALUES ('x', 2, 'again')")
    again = b.new_sync()  # puts the triggers back, and records what they did not see
    written = again.history("files", "x")[-1]
    assert (written.op, written.row, written.origin) == ("put", {"path": "x", "size": 2, "note": "again"}, "local")
    assert written.stamp > again.history("files", "x")[-2].stamp  # after the delete
    assert again.sync().pushed == 1  # that row alone: nothing else is recorded again
    a.sync.sync()
    assert a.rows() == b.rows() == [("kept", 1, None), ("x", 2, "again")]
    assert b.new_sync().sync() == SyncResult()  # and it is recorded once


def found(result: CheckResult) -> list[tuple[str, str, int]]:
    """Where, the start of what, and how many, of each issue of a check."""
    return [(issue.where, issue.message.split(":")[0].split(" (")[0], issue.count) for issue in result.issues]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_check_finds_a_synced_database_and_its_bucket_consistent(tmp_path: Path, bucket: str) -> None:
    a, b, c = (Replica(tmp_path, bucket, name) for name in "abc")
    assert a.sync.check() == CheckResult()  # nothing anywhere yet
    a.execute("INSERT INTO files VALUES ('x', 1.5, x'00ff')", "INSERT INTO files VALUES ('y', 2, NULL)")
    assert a.sync.check() == CheckResult(rows=2, unpushed=2)  # waiting to be pushed is not an inconsistency
    a.sync.sync()
    assert b.sync.check() == CheckResult(objects=1, changes=2, unpulled=1)  # nor is waiting to be pulled
    b.sync.sync()
    b.execute("UPDATE files SET size = 3 WHERE path = 'y'", "DELETE FROM files WHERE path = 'x'")
    sync_all(b, a)
    a.sync.snapshot()
    c.execute("INSERT INTO files VALUES ('z', 9, 'was here')")
    sync_all(c, a, b)  # c starts from the snapshot, with a row of its own
    assert a.rows() == b.rows() == c.rows() == [("y", 3, None), ("z", 9, "was here")]
    for replica in (a, b, c):
        assert replica.sync.check() == CheckResult(rows=2, objects=3, changes=5)
    before = a.sync.usage
    assert a.sync.check(bucket=False) == CheckResult(rows=2, bucket=False)
    assert a.sync.usage == before  # the local check makes no request
    assert a.sync.check().ok and a.sync.usage.downloads == before.downloads + 4  # the schema and the three objects


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_check_finds_what_is_wrong_in_the_local_database(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    a.execute(*(f"INSERT INTO files VALUES ('{path}', 1, NULL)" for path in ("changed", "gone", "kept", "forgotten", "no image")))
    a.sync.sync()
    assert a.sync.check().ok
    a.execute(*(f'DROP TRIGGER "{name}"' for name in trigger_tables(a.db)))  # what follows is not recorded
    a.execute(
        "INSERT INTO files VALUES ('new', 1, NULL)",
        "UPDATE files SET size = 2 WHERE path = 'changed'",
        "DELETE FROM files WHERE path = 'gone'",
        "DELETE FROM dsqlite_change WHERE key = (SELECT key FROM dsqlite_row LIMIT 1 OFFSET 1)",
        'DELETE FROM "dsqlite_image_files" WHERE dsqlite_seq = (SELECT MAX(seq) FROM dsqlite_change)',
    )
    result = a.sync.check(bucket=False)
    assert not result.ok and result.rows == 5
    assert found(result) == [
        ("local", 'the change-capture triggers of table "files" are not there or not as they should be', 1),
        ("local", "rows are in the table but not recorded, so they do not sync", 1),
        ("local", "rows are recorded but not in the table", 1),
        ("local", "rows differ from their recorded state", 1),
        ("local", "the recorded state of rows is not in the history", 1),
        ("local", "writes in the history have no row image", 1),
    ]
    assert [issue.rows for issue in result.issues[1:4]] == [(("new",),), (("gone",),), (("changed",),)]
    assert str(result.issues[1]) == """local: rows are in the table but not recorded, so they do not sync (table "files", 1, e.g. 'new')"""
    a.execute("UPDATE dsqlite_row SET deleted = 1 WHERE key = (SELECT key FROM dsqlite_row ORDER BY key LIMIT 1 OFFSET 3)")
    assert ("local", "rows are recorded as deleted and their last write is not a delete, or the reverse", 1) in found(a.sync.check(bucket=False))


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_check_finds_what_the_bucket_and_the_local_database_do_not_have_of_each_other(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    a.execute("INSERT INTO files VALUES ('y', 2, NULL)")
    a.sync.sync()
    b.execute("INSERT INTO files VALUES ('z', 3, NULL)")
    sync_all(b, a)
    assert_consistent(a, b)
    s3 = S3Access(bucket)
    first = S3Access(bucket).keys(f"db/changes/{a.sync.replica}/")[0]
    # The bucket has lost an object of a: a's pushed change is not there, and b has a change that is not there.
    kept = s3.read_bytes(first)
    s3.delete_object(first)
    assert found(a.sync.check()) == [("bucket", "changes that this replica has pushed are not in the bucket", 1)]
    assert found(b.sync.check()) == [("bucket", "changes of other replicas in the local history are not in the bucket", 1)]
    assert b.sync.check().issues[0].rows == (("x",),)
    s3.write_bytes(kept, first)
    assert_consistent(a, b)
    # The bucket has more of a than a's database, as after restoring a backup of the database file.
    stamp = a.sync.history("files", "y")[0].stamp
    a.sync._bucket.put_changes(a.sync.replica, 1000, 1000, [Change("files", "t5A", "put", Stamp(stamp.wall_ms + 1, 0, a.sync.replica), {"path": "Z", "size": 1, "note": None})])
    assert found(a.sync.check()) == [("local", "the bucket has changes of this replica that the local history does not have", 1)]
    s3.delete_object(s3.keys(f"db/changes/{a.sync.replica}/")[-1])
    # The bucket has a's change with other values than a's history.
    a.execute("UPDATE \"dsqlite_image_files\" SET size = 20 WHERE path = 'y'", "UPDATE files SET size = 20 WHERE path = 'y'")
    assert ("local", "changes of this replica are not in the local history as they are in the bucket", 1) in found(a.sync.check())
    # b's row is older than a change of a that b has applied.
    b.execute("UPDATE dsqlite_row SET wall_ms = 1 WHERE key = (SELECT key FROM dsqlite_change WHERE origin = 'remote' LIMIT 1)")
    assert ("local", "rows are older than a change of another replica that has been applied", 1) in found(b.sync.check())
    # Registrations.
    for key in keys(bucket, "replicas"):
        s3.delete_object(key)
    assert ("bucket", "the registration of this replica is not in the bucket, so the others do not find its changes", 1) in found(a.sync.check())
    assert ("bucket", "replicas whose changes have been applied here are not registered in the bucket", 1) in found(a.sync.check())


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_check_finds_a_schema_that_is_not_the_buckets(tmp_path: Path, bucket: str) -> None:
    a, other = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "other", WIDER)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    assert found(other.sync.check()) == [("local", "the bucket has other tables or columns for schema version 1 than this replica", 1)]
    S3Access(bucket).delete_object(keys(bucket, "schemas")[0])
    assert found(a.sync.check()) == [("bucket", "the schema of this database is not in the bucket, although this replica has synced with it", 1)]
    a.sync.sync()  # which the next run of a puts back
    other.start_over(schema_version=2).change_schema()
    assert found(a.sync.check()) == [("local", "the schema of this database in the bucket is version 2, and this replica has version 1", 1)]
    assert a.sync.check(bucket=False).ok
    with pytest.raises(BucketNotFoundError):
        Replica(tmp_path, "dsqlite-test-no-such-bucket", "nowhere").sync.check()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_each_schema_mismatch_is_an_error_of_its_own(tmp_path: Path, bucket: str) -> None:
    a, b, other = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b"), Replica(tmp_path, bucket, "other", WIDER)
    sync_all(a, b)
    with pytest.raises(DifferentSchemaError, match="other tables or columns"):
        other.sync.sync()  # version 1 with other columns
    with pytest.raises(LocalSchemaVersionError, match="has synced under schema version 1, not 2"):
        a.new_sync(schema_version=2)  # without starting over
    a2 = a.start_over(schema_version=2)
    with pytest.raises(UnpublishedSchemaError, match="change_schema"):
        a2.sync()  # a version that the bucket does not have
    a2.change_schema()
    with pytest.raises(NewerSchemaError, match="is now version 2") as newer:
        b.sync.sync()  # the bucket has moved on
    assert newer.value.version == 2
    for error in (DifferentSchemaError, LocalSchemaVersionError, UnpublishedSchemaError, NewerSchemaError):
        assert issubclass(error, SchemaMismatchError)  # so that one handler serves an application that treats them alike


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_replicas_whose_tables_declare_the_same_columns_in_another_order_have_the_same_schema(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    b = Replica(tmp_path, bucket, "b", "CREATE TABLE files (note TEXT, size INTEGER, path TEXT PRIMARY KEY)")
    a.execute("INSERT INTO files VALUES ('x', 1, 'from a')")
    b.execute("INSERT INTO files VALUES ('from b', 2, 'y')")
    sync_all(a, b, a)
    assert a.rows() == [("x", 1, "from a"), ("y", 2, "from b")]
    assert sorted(b.rows()) == [("from a", 1, "x"), ("from b", 2, "y")]
    assert_consistent(a, b)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_status_has_the_replicas_whose_changes_wait(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('p', 1, NULL)")
    a.sync.sync()
    b.execute(NO_P)
    assert b.sync.status.held == ()
    b.sync.sync()
    assert b.sync.status.held == (a.sync.replica,)
    b.execute("DROP TRIGGER no_p")
    b.sync.sync()
    assert b.sync.status.held == () and b.rows() == [("p", 1, None)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_snapshot_pushes_first_so_that_it_holds_nothing_that_the_bucket_does_not_have_as_a_change(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.snapshot()  # with a change that has not been pushed
    assert len(keys(bucket, "changes")) == 1 and not a.sync.status.unpushed
    b.sync.sync()  # b starts from the snapshot
    assert b.rows() == [("x", 1, None)]
    assert_consistent(b, a)
    assert a.sync.sync().pushed == 0  # and a has nothing left to push


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_first_sync_of_a_run_deletes_what_a_program_of_an_earlier_schema_version_has_written_since(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    a2 = a.start_over(schema_version=2)
    a2.change_schema()
    assert a2.sync().pushed == 1 and a2.check().ok
    s3 = S3Access(bucket)
    assert read_object(bucket, "db/schemas/0000000002.json.gz")["replaces"] == [1]
    # A program that still runs version 1 (one that was in a sync at the change, or a dsqlite from before the schema
    # was in the bucket) writes what nobody reads.
    for key in ("db/replicas/old.json.gz", "db/changes/old/00000000000000000001.json.gz", "db/snapshots/old.json.gz"):
        s3.write_bytes(b"left over", key)
    s3.write_bytes(b"not of this database", "another/changes/x")
    assert found(a2.check()) == [("bucket", "objects that were synced under earlier versions of the schema are left in the bucket, which the first sync of a run deletes", 3)]
    assert a2.sync() == SyncResult() and len(keys(bucket, "changes")) == 1  # not at every sync: it costs requests
    assert a.new_sync(schema_version=2).sync() == SyncResult()  # the next run
    assert keys(bucket, "replicas") == keys(bucket, "changes") == keys(bucket, "snapshots") == []
    assert a2.check().ok and len(keys(bucket, "changes", 2)) == 1
    # Version 3 replaces version 2, under whose keys a program of version 2 may write, and version 1's are still looked at.
    a3 = a.start_over(schema_version=3)
    a3.change_schema()
    a3.sync()
    assert read_object(bucket, "db/schemas/0000000003.json.gz")["replaces"] == [2]
    s3.write_bytes(b"left over", "db/v2/changes/old/00000000000000000001.json.gz")
    s3.write_bytes(b"left over", "db/changes/old/00000000000000000001.json.gz")
    assert [issue.count for issue in a3.check().issues] == [2]
    a.new_sync(schema_version=3).sync()
    assert s3.keys("db/v2/") == keys(bucket, "changes") == [] and a3.check().ok
    assert len(keys(bucket, "changes", 3)) == 1 and s3.keys("another/") == ["another/changes/x"]  # nothing else is deleted
    # A replica of the first version has no earlier one to look at, and makes no request for it.
    first = Replica(tmp_path, bucket, "first")
    first.sync._bucket = Bucket(bucket, "one", {}, 1)
    assert first.sync._bucket.swept_versions([]) == set()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_what_a_peer_pushed_before_a_replica_was_listening_is_found_when_it_is_and_not_at_the_next_poll(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch) -> None:
    a = Replica(tmp_path, bucket, "a", **WOKEN)
    b = Replica(tmp_path, bucket, "b", **WOKEN)
    with a.sync:
        wait_for(lambda: a.sync.status.last_synced is not None)
        # b's subscription takes its time, as the first of a replica does at AWS: until then nothing reaches it.
        subscribe = threading.Event()
        real_start = Sub.start

        def start_later(self: Sub) -> None:
            def start() -> None:
                subscribe.wait()
                real_start(self)

            threading.Thread(target=start, daemon=True).start()

        monkeypatch.setattr(Sub, "start", start_later)
        with b.sync:
            wait_for(lambda: b.sync.status.last_synced is not None)
            a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
            wait_for(lambda: not a.sync.status.unpushed)  # pushed, and b told of it, who is not listening yet
            time.sleep(0.5)
            assert b.rows() == []
            subscribe.set()
            wait_for(lambda: b.rows() == [("x", 1, None)])  # found once b's own notification says that it is listening
            assert b.sync.status.last_trigger == "start"  # as it was before: no poll, and no notification of a's
            # From then on it is told like any other, and a peer asking for its own notification is not a push.
            a.execute("INSERT INTO files VALUES ('y', 2, NULL)")
            wait_for(lambda: len(b.rows()) == 2 and b.sync.status.last_trigger == "notification" and not b.sync.status.syncing)
            synced = b.sync.status.last_synced
            worker = b.sync._worker
            assert worker is not None and worker._listening
            worker._on_message({"replica": a.sync.replica})
            worker._on_message({"replica": b.sync.replica})  # nor is another of its own
            time.sleep(0.3)
            assert b.sync.status.last_synced == synced


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_snapshot_of_a_replica_that_has_pushed_nothing_does_not_make_it_a_peer_of_those_that_start_from_it(tmp_path: Path, bucket: str) -> None:
    a, b, c = (Replica(tmp_path, bucket, name) for name in "abc")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    sync_all(a, b)
    b.sync.snapshot()  # b has written nothing, so it is not registered in the bucket
    assert c.sync.sync().applied == 1  # c starts from b's snapshot
    assert b.sync.replica not in c.sync._local.peer_positions()
    assert_consistent(c, b)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_snapshot_is_written_and_read_in_parts(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("dsqlite._bucket.SNAPSHOT_PART_BYTES", 400)
    schema = (FILES_SCHEMA, "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
    a = Replica(tmp_path, bucket, "a", *schema, tables=("files", "notes"))
    for number in range(20):  # the tables in turn, so that the parts have rows of both
        a.execute(f"INSERT INTO files VALUES ('k{number:02d}', {number}, 'a note that makes the row longer')", f"INSERT INTO notes VALUES ({number}, 'body {number}')")
    a.execute("DELETE FROM files WHERE path = 'k03'")
    key = a.sync.snapshot()
    parts = keys(bucket, "snapshot-parts")
    assert len(parts) > 4
    assert read_object(bucket, key)["parts"] == len(parts)  # the snapshot's own object has no rows
    changes = [change for part in parts for change in read_object(bucket, part)["changes"]]
    assert len(changes) == 40  # every row once, the deleted one as a delete
    b = Replica(tmp_path, bucket, "b", *schema, tables=("files", "notes"))
    read = calls(b.sync, "get_changes")
    assert b.sync.sync().applied == 40
    assert not read  # all of it came from the snapshot
    assert b.rows() == a.rows() and len(b.rows()) == 19
    assert rows(b.db, "notes", "id") == rows(a.db, "notes", "id")
    assert_consistent(a, b)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_parts_of_old_snapshots_and_of_an_upload_that_did_not_finish_are_deleted(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    S3Access(bucket).write_bytes(b"left by an upload that did not finish", "db/snapshot-parts/00000000000000000001-other/000000.json.gz")
    made = [a.sync.snapshot() for _number in range(3)]
    assert keys(bucket, "snapshots") == made[1:]
    stems = [key.removeprefix("db/snapshots/").removesuffix(".json.gz") for key in made[1:]]
    assert keys(bucket, "snapshot-parts") == [f"db/snapshot-parts/{stem}/000000.json.gz" for stem in stems]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_snapshot_written_as_one_object_by_an_earlier_dsqlite_is_read(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    (change_key,) = keys(bucket, "changes")
    payload = read_object(bucket, change_key)
    snapshot = {"format": 1, "kind": "snapshot", "replica": a.sync.replica, "changes": payload["changes"], "positions": {a.sync.replica: payload["last_seq"]}}
    S3Access(bucket).write_bytes(dump(snapshot), f"db/snapshots/{time.time_ns():020d}-{a.sync.replica}.json.gz")
    b = Replica(tmp_path, bucket, "b")
    read = calls(b.sync, "get_changes")
    b.sync.sync()
    assert b.rows() == [("x", 1, None)] and not read


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_snapshot_deletes_the_change_objects_it_includes_that_are_old_enough(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a", keep_changes_s=0), Replica(tmp_path, bucket, "b", keep_changes_s=0)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)", "INSERT INTO files VALUES ('gone', 1, NULL)")
    sync_all(a, b)
    b.execute("UPDATE files SET size = 2 WHERE path = 'x'", "DELETE FROM files WHERE path = 'gone'")
    sync_all(b, a)
    assert len(keys(bucket, "changes")) == 2
    a.sync.snapshot()
    assert keys(bucket, "changes") == []
    assert len(keys(bucket, "replicas")) == 2  # registrations stay

    c = Replica(tmp_path, bucket, "c", keep_changes_s=0)
    c.sync.sync()
    assert c.rows() == a.rows() == b.rows() == [("x", 2, None)]
    assert_consistent(a, b, c)  # what is deleted is not missing
    a.execute("INSERT INTO files VALUES ('after', 3, NULL)")  # and syncing carries on
    sync_all(a, b, c)
    assert c.rows() == b.rows() == [("after", 3, None), ("x", 2, None)]
    assert [change.row and change.row["size"] for change in b.sync.history("files", "x", full=True)] == [1, 2]  # b's own history is whole


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize("keep_changes_s", [None, 3600.0])
def test_change_objects_stay_if_none_are_deleted_or_they_are_not_old_enough(tmp_path: Path, bucket: str, keep_changes_s: float | None) -> None:
    a = Replica(tmp_path, bucket, "a", keep_changes_s=keep_changes_s)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    a.sync.snapshot()
    assert len(keys(bucket, "changes")) == 1


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_change_object_that_a_snapshot_in_the_bucket_does_not_include_stays(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a", keep_changes_s=0), Replica(tmp_path, bucket, "b", keep_changes_s=0)
    b.sync.sync()  # b is not new to the bucket
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    a.sync.snapshot()
    a.execute("INSERT INTO files VALUES ('y', 2, NULL)")
    a.sync.sync()
    (later,) = keys(bucket, "changes")
    b.sync.snapshot()  # b starts from a's snapshot, and has not pulled what a wrote after it
    assert b.rows() == [("x", 1, None)]
    assert keys(bucket, "changes") == [later]  # so b's snapshot does not include it
    a.sync.snapshot()  # a's does, but b's is still there for a replica to start from
    assert keys(bucket, "changes") == [later]
    b.sync.sync()
    assert b.rows() == a.rows()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_replica_that_was_away_for_long_starts_from_the_newest_snapshot_again(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a", keep_changes_s=0.5), Replica(tmp_path, bucket, "b", keep_changes_s=0.5)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)", "INSERT INTO files VALUES ('gone', 1, NULL)")
    sync_all(a, b)
    b.execute("INSERT INTO files VALUES ('mine', 5, NULL)")  # written while away, and not pushed
    a.execute("UPDATE files SET size = 2 WHERE path = 'x'", "DELETE FROM files WHERE path = 'gone'")
    a.sync.sync()
    a.execute("INSERT INTO files VALUES ('y', 3, NULL)")
    a.sync.sync()
    assert b.sync.sync().applied == 3  # not away for long: from the change objects
    assert len(b.sync.history("files", "x")) == 2
    a.execute("UPDATE files SET size = 4 WHERE path = 'x'")
    a.sync.sync()
    a.execute("DELETE FROM files WHERE path = 'y'")
    a.sync.sync()
    time.sleep(0.6)
    a.sync.sync()  # a pulls b's row, so that its snapshot includes everything
    a.sync.snapshot()
    assert keys(bucket, "changes") == []  # with what b has not applied

    read = calls(b.sync, "get_changes")
    b.sync.sync()
    assert not read
    assert b.rows() == a.rows() == [("mine", 5, None), ("x", 4, None)]
    assert b.sync._local.pulled()[1] == keys(bucket, "snapshots")[-1]
    started = calls(b.sync, "read_snapshot")
    time.sleep(0.6)
    b.sync.sync()  # away for long again, but the newest snapshot is the one it started from
    assert not started
    assert_consistent(b)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_copied_database_is_detected_by_a_snapshot_when_the_change_objects_are_deleted(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a", keep_changes_s=0)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.sync.sync()
    copy_db, copy = copy_of(tmp_path, a, keep_changes_s=0)
    for size in (2, 3):
        a.execute(f"UPDATE files SET size = {size}")
        a.sync.sync()
    a.sync.snapshot()
    assert keys(bucket, "changes") == []  # so the copy's push meets no object of a's
    execute(copy_db, "UPDATE files SET size = 9")
    with pytest.raises(ReplicaIdConflictError):
        copy.sync()
    copy.new_replica_id()
    copy.sync()
    a.sync.sync()
    assert a.rows() == rows(copy_db) == [("x", 9, None)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_keep_changes_s_must_not_be_negative(tmp_path: Path, bucket: str) -> None:
    with pytest.raises(ValueError, match="keep_changes_s"):
        Replica(tmp_path, bucket, "a", keep_changes_s=-1)


def tombstones(replica: Replica) -> int:
    """How many deleted rows a replica remembers."""
    with replica.db.read() as tx:
        return int(tx.execute("SELECT COUNT(*) FROM dsqlite_row WHERE deleted = 1").fetchone()[0])


def delete_that_all_apply(tmp_path: Path, bucket: str) -> tuple[Replica, Replica]:
    """Two replicas that forget deletes at once (keep_changes_s=0), with a row x and a row that a has deleted and b has not applied yet."""
    a, b = Replica(tmp_path, bucket, "a", keep_changes_s=0), Replica(tmp_path, bucket, "b", keep_changes_s=0)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)", "INSERT INTO files VALUES ('gone', 1, NULL)")
    sync_all(a, b)
    a.execute("DELETE FROM files WHERE path = 'gone'")
    return a, b


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_delete_is_forgotten_once_every_replica_has_applied_it(tmp_path: Path, bucket: str) -> None:
    a, b = delete_that_all_apply(tmp_path, bucket)
    a.sync.sync()
    assert tombstones(a) == 1  # b has not applied it
    b.sync.sync()
    assert tombstones(a) == tombstones(b) == 1  # and a does not know yet that b has
    sync_all(a, b)
    assert tombstones(a) == tombstones(b) == 0
    assert [change.op for change in a.sync.history("files", "gone")] == ["put", "delete"]  # the history has it still
    assert a.rows() == b.rows() == [("x", 1, None)]
    assert_consistent(a, b)
    a.sync.snapshot()
    (part,) = keys(bucket, "snapshot-parts")[-1:]
    assert [change["k"] for change in read_object(bucket, part)["changes"]] == [a.sync._local.key("files", "x")]  # no deleted row
    c = Replica(tmp_path, bucket, "c", keep_changes_s=0)
    c.sync.sync()
    assert c.rows() == [("x", 1, None)] and tombstones(c) == 0
    assert len(keys(bucket, "acks")) == 3  # the newest of each replica


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_delete_is_remembered_while_a_replica_has_not_applied_it_until_that_replica_is_retired(tmp_path: Path, bucket: str) -> None:
    away = Replica(tmp_path, bucket, "away", keep_changes_s=0)
    away.sync.sync()  # a replica from then on, although it has written nothing
    a, b = delete_that_all_apply(tmp_path, bucket)
    sync_all(a, b, rounds=3)
    assert tombstones(a) == tombstones(b) == 1
    peers = {peer.replica: peer for peer in a.sync.peers()}
    assert set(peers) == {a.sync.replica, b.sync.replica, away.sync.replica}
    assert not any(peer.retired for peer in peers.values()) and all(peer.acked is not None for peer in peers.values())
    assert peers[away.sync.replica].acked < peers[a.sync.replica].acked  # type: ignore[operator]

    b.sync.retire(away.sync.replica)
    a.sync.retire(away.sync.replica)  # again does no harm
    assert [peer.retired for peer in a.sync.peers()] == [peer.replica == away.sync.replica for peer in a.sync.peers()]
    sync_all(a, b)
    assert tombstones(a) == tombstones(b) == 0
    with pytest.raises(RetiredError):
        away.sync.sync()
    with pytest.raises(RetiredError):
        away.sync.snapshot()
    start_over(away.db)  # as a new replica it syncs again
    again = away.new_sync(keep_changes_s=0)
    again.sync()
    assert away.rows() == a.rows() == [("x", 1, None)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_row_of_a_new_database_that_the_others_have_forgotten_is_added_as_a_new_write(tmp_path: Path, bucket: str) -> None:
    a, b = delete_that_all_apply(tmp_path, bucket)
    sync_all(a, b, rounds=2)
    assert tombstones(a) == 0 and tombstones(b) == 0
    b.execute("INSERT INTO files VALUES ('held', 1, NULL)", "DELETE FROM files WHERE path = 'held'")
    b.sync.sync()  # a delete that is remembered: a has only now applied it
    a.sync.sync()
    assert tombstones(a) == 1
    a.sync.snapshot()  # the bucket has the rows as they are now, and no change object any more
    assert keys(bucket, "changes") == []

    # A database with rows from before it syncs: one that the bucket has, one that it remembers as deleted, one that it has forgotten, and one of its own.
    found = [
        "INSERT INTO files VALUES ('x', 9, 'old')",
        "INSERT INTO files VALUES ('held', 9, 'old')",
        "INSERT INTO files VALUES ('gone', 9, 'old')",
        "INSERT INTO files VALUES ('own', 9, 'old')",
    ]
    new = Replica(tmp_path, bucket, "new", FILES_SCHEMA, *found, keep_changes_s=0)
    assert all(change.stamp.wall_ms == 0 for path in ("x", "held", "gone", "own") for change in new.sync.history("files", path))
    sync_all(new, a, b)
    expected = [("gone", 9, "old"), ("own", 9, "old"), ("x", 1, None)]  # the bucket's state wins where it has one
    assert new.rows() == a.rows() == b.rows() == expected
    for path in ("gone", "own"):
        first, last = new.sync.history("files", path)
        assert first.stamp.wall_ms == 0 and last.stamp.wall_ms > 0 and last.row == first.row  # written again, now
    assert_consistent(a, b, new)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_no_acks_are_written_and_no_delete_is_forgotten_before_they_are_due(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b", keep_changes_s=None)
    a.execute("INSERT INTO files VALUES ('gone', 1, NULL)")
    sync_all(a, b)
    a.execute("DELETE FROM files WHERE path = 'gone'")
    sync_all(a, b, rounds=3)
    assert keys(bucket, "acks") == []  # a's first is due a day after its first sync, and b writes none
    assert tombstones(a) == tombstones(b) == 1
    assert len(keys(bucket, "replicas")) == 2  # b is registered, although it has written nothing


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_write_of_a_new_database_that_is_younger_than_a_forgotten_delete_can_be_keeps_its_stamp(tmp_path: Path, bucket: str) -> None:
    a, b = delete_that_all_apply(tmp_path, bucket)
    sync_all(a, b, rounds=2)
    assert tombstones(a) == 0 and keys(bucket, "acks")  # the others forget deletes
    # A database that keeps deletes for an hour, with a row from before it syncs and a write of just now.
    new = Replica(tmp_path, bucket, "new", FILES_SCHEMA, "INSERT INTO files VALUES ('found', 9, 'old')", keep_changes_s=3600.0)
    new.execute("INSERT INTO files VALUES ('written', 2, NULL)")
    (written,) = new.sync.history("files", "written")
    new.sync.sync()
    assert new.sync.history("files", "written") == [written]  # no delete that is forgotten can be later than it
    assert len(new.sync.history("files", "found")) == 2  # when the row that was found is from is not known
    a.sync.sync()
    (applied,) = a.sync.history("files", "written")
    assert applied.stamp == written.stamp
    assert a.rows() == new.rows() == [("found", 9, "old"), ("written", 2, None), ("x", 1, None)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize(("argument", "value"), [("local_poll_s", 0), ("local_poll_s", -1.0), ("snapshot_every", -1), ("keep_changes_s", -0.5), ("poll_s", 0)])
def test_an_argument_that_can_not_be_is_refused_before_anything_is_done_to_the_database(tmp_path: Path, bucket: str, argument: str, value: float) -> None:
    db = make_database(tmp_path, FILES_SCHEMA)
    with pytest.raises(ValueError, match=argument):
        Sync(db, bucket, "db", ["files"], **{"poll_s": 60.0, argument: value})  # type: ignore[arg-type]
    with db.read() as tx:  # no table and no trigger of dsqlite's
        assert [row[0] for row in tx.execute("SELECT name FROM sqlite_master").fetchall()] == ["files", "sqlite_autoindex_files_1"]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_retiring_a_replica_counts_as_an_upload_and_a_second_time_changes_nothing(tmp_path: Path, bucket: str) -> None:
    a, b, gone = (Replica(tmp_path, bucket, name) for name in "abc")
    sync_all(a, b, gone)
    before = a.sync.usage
    a.sync.retire(gone.sync.replica)
    (retirement,) = [key for key in keys(bucket, "replicas") if ".retired" in key]
    assert a.sync.usage.uploaded_bytes - before.uploaded_bytes == size(bucket, [retirement])
    b.sync.retire(gone.sync.replica)  # by another replica: the first stands
    assert read_object(bucket, retirement)["by"] == a.sync.replica
    assert {peer.replica for peer in a.sync.peers() if peer.retired} == {gone.sync.replica}


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_replica_id_that_has_not_synced_the_database_can_not_be_retired(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    a.sync.sync()
    never_synced = Replica(tmp_path, bucket, "b").sync.replica
    for unknown in (never_synced, a.sync.replica[:-1], ""):
        with pytest.raises(ValueError, match="no replica with the id"):
            a.sync.retire(unknown)
    assert keys(bucket, "replicas") == [f"db/replicas/{a.sync.replica}.json.gz"]  # nothing was written
    assert a.sync.peers() == [Peer(a.sync.replica)]
