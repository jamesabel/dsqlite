"""Sync between replicas through a (mocked) bucket. All tests here are AI-authored (Claude Code)."""

import random
import time
from collections.abc import Callable
from pathlib import Path

import pytest
from awsimple import Pub, S3Access
from botocore.exceptions import ClientError, EndpointConnectionError
from msqlite import Database

from dsqlite import ReplicaIdConflictError, Sync, Usage
from dsqlite._bucket import Bucket, load

SCHEMA = "CREATE TABLE files (path TEXT PRIMARY KEY, size INTEGER, note TEXT)"


class Replica:
    """One database file and its Sync."""

    def __init__(self, directory: Path, bucket: str, name: str, schema: str = SCHEMA, **kwargs: object) -> None:
        self.db = Database(directory / f"{name}.sqlite")
        with self.db.write() as tx:
            tx.execute(schema)
        self.sync = Sync(self.db, bucket, "db", ["files"], **kwargs)  # type: ignore[arg-type]

    def execute(self, *statements: str) -> None:
        """Run the statements in one transaction."""
        with self.db.write() as tx:
            for statement in statements:
                tx.execute(statement)

    def rows(self) -> list[tuple[object, ...]]:
        with self.db.read() as tx:
            return [tuple(row) for row in tx.execute("SELECT * FROM files ORDER BY path").fetchall()]


def keys(bucket: str, kind: str) -> list[str]:
    return S3Access(bucket).keys(f"db/{kind}/")


def wait_for(condition: Callable[[], bool], timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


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
    a.sync.sync()
    b.sync.sync()
    b.execute("UPDATE files SET note = 'b older' WHERE path = 'x'", "UPDATE files SET note = 'b updates this' WHERE path = 'y'")
    time.sleep(0.01)
    a.execute("UPDATE files SET note = 'a newer' WHERE path = 'x'", "DELETE FROM files WHERE path = 'y'")
    for replica in (a, b, a, b):
        replica.sync.sync()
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
    for _pass in range(2):
        for replica in replicas:
            replica.sync.sync()
    assert replicas[0].rows() == replicas[1].rows() == replicas[2].rows()
    assert replicas[0].rows()  # the run left something to compare
    assert all(replica.sync.sync().applied == 0 for replica in replicas)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_transaction_is_pushed_and_applied_whole_g5(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    b = Replica(tmp_path, bucket, "b", schema="CREATE TABLE files (path TEXT PRIMARY KEY, size INTEGER CHECK (size < 100), note TEXT)")
    a.execute("INSERT INTO files VALUES ('ok', 1, NULL)", "INSERT INTO files VALUES ('too big', 100, NULL)")
    a.sync.sync()
    (key,) = keys(bucket, "changes")
    assert len(load(S3Access(bucket).read_bytes(key))["changes"]) == 2  # one object holds the whole transaction
    import sqlite3

    with pytest.raises(sqlite3.IntegrityError):  # the second row violates b's local constraint
        b.sync.sync()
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
    restarted = Sync(a.db, bucket, "db", ["files"])
    assert restarted.sync().pushed == 2  # the interrupted range again, alone in its object, then the later write in another
    after = {key: S3Access(bucket).get_s3_object_metadata(key).etag for key in keys(bucket, "changes")}
    assert len(after) == 2
    assert all(after[key] == etag for key, etag in before.items())  # the object that was already there is untouched
    b.sync.sync()
    assert b.rows() == a.rows() == [("x", 1, None), ("y", 2, None)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_local_reads_and_writes_work_offline_g1(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch) -> None:
    a = Replica(tmp_path, bucket, "a")

    def offline(*args: object, **kwargs: object) -> None:
        raise EndpointConnectionError(endpoint_url="https://s3.amazonaws.com")

    monkeypatch.setattr(S3Access, "write_bytes", offline)
    monkeypatch.setattr(S3Access, "keys", offline)
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    with pytest.raises(EndpointConnectionError):
        a.sync.sync()
    a.execute("UPDATE files SET size = 2")
    assert a.rows() == [("x", 2, None)]
    monkeypatch.undo()
    assert a.sync.sync().pushed == 2  # everything written offline is pushed once the bucket is back


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_changes_wait_for_a_matching_schema(tmp_path: Path, bucket: str, caplog: pytest.LogCaptureFixture) -> None:
    a = Replica(tmp_path, bucket, "a", schema="CREATE TABLE files (path TEXT PRIMARY KEY, size INTEGER, note TEXT, owner TEXT)")
    b = Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL, 'me')")
    a.sync.sync()
    assert b.sync.sync().held == [a.sync.replica]
    assert "held until the local schema matches" in caplog.text
    assert b.rows() == []
    b.execute("ALTER TABLE files ADD COLUMN owner TEXT")
    upgraded = Sync(b.db, bucket, "db", ["files"])
    assert upgraded.sync().applied == 1
    assert b.rows() == [("x", 1, None, "me")]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_new_replica_starts_from_a_snapshot(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)", "INSERT INTO files VALUES ('gone', 1, NULL)")
    a.sync.sync()
    b.sync.sync()
    b.execute("UPDATE files SET size = 2 WHERE path = 'x'", "DELETE FROM files WHERE path = 'gone'")
    b.sync.sync()
    a.sync.sync()
    a.sync.snapshot()
    b.execute("INSERT INTO files VALUES ('after', 3, NULL)")  # after the snapshot
    b.sync.sync()

    c = Replica(tmp_path, bucket, "c")
    read: list[str] = []
    original = Bucket.get_changes
    c.sync._bucket.get_changes = lambda key: read.append(key) or original(c.sync._bucket, key)  # type: ignore[method-assign,func-returns-value]
    c.sync.sync()
    assert c.rows() == b.rows() == [("after", 3, None), ("x", 2, None)]
    assert len(read) == 1  # only the change object written after the snapshot was read

    replay = Replica(tmp_path, bucket, "replay")  # the same state as replaying every change
    replay.sync._bucket.latest_snapshot = lambda: None  # type: ignore[method-assign]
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
    b.sync.sync()
    a.sync.sync()
    a.sync.restore("files", "x", a.sync.history("files", "x")[0].stamp)
    a.sync.sync()
    b.sync.sync()
    assert a.rows() == b.rows() == [("x", 1, None)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_copied_database_is_detected_and_fixed_with_a_new_replica_id(tmp_path: Path, bucket: str) -> None:
    import shutil

    a = Replica(tmp_path, bucket, "a")
    a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
    a.db.close()
    shutil.copy(tmp_path / "a.sqlite", tmp_path / "copy.sqlite")
    copy_db = Database(tmp_path / "copy.sqlite")
    copy = Sync(copy_db, bucket, "db", ["files"])
    assert copy.replica == a.sync.replica
    with copy_db.write() as tx:
        tx.execute("UPDATE files SET size = 2")
    a.sync.sync()
    with pytest.raises(ReplicaIdConflictError):
        copy.sync()
    assert copy.new_replica_id() != a.sync.replica
    copy.sync()
    a.sync.sync()
    assert a.rows() == [("x", 2, None)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_background_sync_without_notifications(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a", notifications=False, poll_s=0.2, local_poll_s=0.05)
    b = Replica(tmp_path, bucket, "b", notifications=False, poll_s=0.2, local_poll_s=0.05)
    with a.sync, b.sync:
        a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
        wait_for(lambda: b.rows() == [("x", 1, None)])
        b.execute("UPDATE files SET size = 2")
        wait_for(lambda: a.rows() == [("x", 2, None)])


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_background_sync_is_woken_by_a_notification(tmp_path: Path, bucket: str) -> None:
    # The poll interval is far longer than the test, so only a notification can deliver the change in time.
    a = Replica(tmp_path, bucket, "a", poll_s=3600.0, local_poll_s=0.05)
    b = Replica(tmp_path, bucket, "b", poll_s=3600.0, local_poll_s=0.05)
    a.sync.start()
    b.sync.start()
    try:
        wait_for(lambda: all(replica.sync._worker is not None and replica.sync._worker._sub is not None for replica in (a, b)))
        time.sleep(2.0)  # let both subscriptions finish being set up
        a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
        wait_for(lambda: b.rows() == [("x", 1, None)], timeout_s=60.0)
    finally:
        a.sync.stop()
        b.sync.stop()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_background_thread_survives_being_offline_and_reports_faults(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    a = Replica(tmp_path, bucket, "a", notifications=False, poll_s=0.1, local_poll_s=0.05)
    real_keys = S3Access.keys
    failure: list[Exception] = [EndpointConnectionError(endpoint_url="https://s3.amazonaws.com")]

    def keys_or_fail(self: S3Access, *args: str, **kwargs: str) -> list[str]:
        if failure:
            raise failure[0]
        return real_keys(self, *args, **kwargs)

    monkeypatch.setattr(S3Access, "keys", keys_or_fail)
    monkeypatch.setattr("threading.excepthook", lambda args: None)  # the fault below is expected to end the thread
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
    with pytest.raises(ZeroDivisionError):
        a.sync.stop()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_usage_counts_the_requests_and_bytes_of_a_sync(tmp_path: Path, bucket: str) -> None:
    a, b = Replica(tmp_path, bucket, "a"), Replica(tmp_path, bucket, "b")
    assert a.sync.usage == Usage()  # creating a Sync makes no request
    a.execute("INSERT INTO files VALUES ('x', 1, 'from a')")
    a.sync.sync()
    pushed = a.sync.usage
    assert pushed.uploads == 2  # the replica's registration and its one change object
    assert pushed.downloads == 0
    assert pushed.uploaded_bytes == sum(len(S3Access(bucket).read_bytes(key)) for key in keys(bucket, "replicas") + keys(bucket, "changes"))
    assert pushed.tier1_requests > pushed.uploads  # the bucket listings of the pull as well
    assert pushed.tier2_requests >= pushed.uploads  # each write is checked
    b.sync.sync()
    pulled = b.sync.usage
    assert (pulled.uploads, pulled.uploaded_bytes, pulled.downloads) == (0, 0, 1)
    assert pulled.downloaded_bytes == len(S3Access(bucket).read_bytes(keys(bucket, "changes")[0]))
    assert a.sync.usage == pushed  # each Sync counts its own
    both = pushed + pulled
    assert (both.uploads, both.downloads, both.tier1_requests) == (2, 1, pushed.tier1_requests + pulled.tier1_requests)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_usage_includes_the_background_thread(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a", notifications=False, poll_s=0.2, local_poll_s=0.05)
    with a.sync:
        a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
        wait_for(lambda: a.sync.usage.uploads == 2)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_row_deleted_by_a_replace_is_deleted_on_the_other_replica(tmp_path: Path, bucket: str) -> None:
    schema = "CREATE TABLE files (path TEXT PRIMARY KEY, size INTEGER, note TEXT UNIQUE)"
    a, b = Replica(tmp_path, bucket, "a", schema), Replica(tmp_path, bucket, "b", schema)
    a.execute("INSERT INTO files VALUES ('x', 1, 'only one')")
    a.sync.sync()
    b.sync.sync()
    assert b.rows() == [("x", 1, "only one")]
    a.execute("INSERT OR REPLACE INTO files VALUES ('y', 2, 'only one')")  # deletes x on a
    a.sync.sync()
    b.sync.sync()
    assert a.rows() == b.rows() == [("y", 2, "only one")]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_changes_of_a_table_that_is_not_synced_any_more_are_not_uploaded(tmp_path: Path, bucket: str) -> None:
    a = Replica(tmp_path, bucket, "a")
    a.execute("CREATE TABLE other (id TEXT PRIMARY KEY)")
    both = Sync(a.db, bucket, "db", ["files", "other"])
    a.execute("INSERT INTO other VALUES ('o')")
    only_files = Sync(a.db, bucket, "db", ["files"])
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
    again = Sync(a.db, bucket, "db", ["files"], snapshot_every=2)  # as the next run of the application
    a.execute("INSERT INTO files VALUES ('y', 1, NULL)")
    again.sync()
    assert len(keys(bucket, "snapshots")) == 1
    a.execute("INSERT INTO files VALUES ('z', 1, NULL)")
    again.sync()
    assert len(keys(bucket, "snapshots")) == 1  # counting started again


def client_error(code: str, status: int) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, "ListObjectsV2")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize("refusal", [client_error("SlowDown", 503), client_error("InternalError", 500), client_error("ExpiredToken", 400), client_error("TooManyRequests", 429)])
def test_the_background_thread_survives_a_refusal_that_passes(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, refusal: ClientError) -> None:
    a = Replica(tmp_path, bucket, "a", notifications=False, poll_s=0.1, local_poll_s=0.05)
    real_keys = S3Access.keys
    refusals = [refusal]

    def keys_or_refuse(self: S3Access, *args: str, **kwargs: str) -> list[str]:
        if refusals:
            raise refusals[0]
        return real_keys(self, *args, **kwargs)

    monkeypatch.setattr(S3Access, "keys", keys_or_refuse)
    with a.sync:
        wait_for(lambda: "AWS refused the request for now" in caplog.text)
        assert a.sync.failure is None
        refusals.clear()  # AWS accepts requests again
        a.execute("INSERT INTO files VALUES ('x', 1, NULL)")
        wait_for(lambda: len(keys(bucket, "changes")) == 1)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_background_thread_ends_on_a_refusal_that_does_not_pass(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch) -> None:
    a = Replica(tmp_path, bucket, "a", notifications=False, poll_s=0.1, local_poll_s=0.05)

    def refuse(self: S3Access, *args: str, **kwargs: str) -> list[str]:
        raise client_error("AccessDenied", 403)

    monkeypatch.setattr(S3Access, "keys", refuse)
    monkeypatch.setattr("threading.excepthook", lambda args: None)  # the refusal is expected to end the thread
    a.sync.start()
    wait_for(lambda: a.sync.failure is not None)
    with pytest.raises(ClientError, match="AccessDenied"):
        a.sync.stop()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_background_thread_survives_being_offline_when_the_notifications_start(tmp_path: Path, bucket: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    offline = [True]

    class PubOrOffline(Pub):  # type: ignore[misc]
        def __init__(self, *args: object, **kwargs: object) -> None:
            if offline:
                raise EndpointConnectionError(endpoint_url="https://sns.amazonaws.com")
            super().__init__(*args, **kwargs)

    monkeypatch.setattr("dsqlite._sync.Pub", PubOrOffline)
    a = Replica(tmp_path, bucket, "a", poll_s=0.1, local_poll_s=0.05)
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
