"""Change capture, history and applying remote changes, with no network. All tests here are AI-authored (Claude Code)."""

import itertools
import random
import sqlite3
import struct
from pathlib import Path

import pytest
from msqlite import Database

from dsqlite import Change, HistoryError, SchemaMismatchError, Stamp, TableError
from dsqlite._bucket import dump, from_wire, load, to_wire
from dsqlite._local import Local
from dsqlite._types import key_of

from .helpers import execute, make_database, rows, trigger_tables

SCHEMA = "CREATE TABLE files (path TEXT PRIMARY KEY, size INTEGER, mtime REAL, digest BLOB)"


def make(tmp_path: Path, name: str = "a") -> tuple[Database, Local]:
    """A database with the files table, and its Local."""
    db = make_database(tmp_path, SCHEMA, name=name)
    return db, Local(db, ["files"])


def ops(local: Local, table: str, pk: object) -> list[str]:
    """What each write in the history of a row was, oldest first: "put" or "delete"."""
    return [change.op for change in local.history(table, pk)]  # type: ignore[arg-type]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_every_write_is_recorded_with_its_row_image(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    execute(db, "INSERT INTO files VALUES ('a', 1, 1.5, x'00FF')")
    execute(db, "UPDATE files SET size = 2 WHERE path = 'a'")
    execute(db, "DELETE FROM files WHERE path = 'a'")
    history = local.history("files", "a")
    assert [change.op for change in history] == ["put", "put", "delete"]
    assert history[0].row == {"path": "a", "size": 1, "mtime": 1.5, "digest": b"\x00\xff"}
    assert history[1].row == {"path": "a", "size": 2, "mtime": 1.5, "digest": b"\x00\xff"}
    assert history[2].row is None
    assert all(change.origin == "local" and change.stamp.replica == local.replica for change in history)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_stamps_strictly_increase_even_within_one_statement(tmp_path: Path) -> None:
    db, _local = make(tmp_path)
    with db.write() as tx:
        tx.executemany("INSERT INTO files (path) VALUES (?)", [(str(i),) for i in range(200)])
        tx.execute("UPDATE files SET size = 1")
        stamps = [(row[0], row[1]) for row in tx.execute("SELECT wall_ms, counter FROM dsqlite_change ORDER BY seq").fetchall()]
    assert len(stamps) == 400
    assert all(earlier < later for earlier, later in itertools.pairwise(stamps))


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_clock_does_not_go_backwards_when_the_wall_clock_does(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    future = 10**14  # far ahead of the wall clock
    with db.write() as tx:
        tx.execute("UPDATE dsqlite_state SET wall_ms = ?, counter = 7", (future,))
        tx.execute("INSERT INTO files (path) VALUES ('a')")
    assert local.history("files", "a")[0].stamp == Stamp(future, 8, local.replica)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_values_round_trip_exactly(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    generator = random.Random(0)
    reals = [struct.unpack("<d", generator.randbytes(8))[0] for _index in range(2000)]
    reals = [value for value in reals if value == value]  # SQLite stores NaN as NULL
    reals += [0.1, 1e300, 5e-324, -0.0, 1.7976931348623157e308, float("inf"), float("-inf")]
    values: list[tuple[object, object, object]] = [(2**63 - 1, value, generator.randbytes(5)) for value in reals]
    values += [(-(2**63), None, b""), (None, 3.0, None)]
    with db.write() as tx:
        tx.executemany("INSERT INTO files VALUES (?, ?, ?, ?)", [(f'k{i} "quoted" \\ \n\t\x01 é 😀', *value) for i, value in enumerate(values)])
    expected = rows(db)
    changes = local.local_changes(1, 10**9)
    assert len(changes) == len(values)

    other_db, other = make(tmp_path, "b")
    wire = load(dump({"format": 1, "changes": [to_wire(change) for change in changes]}))["changes"]  # as a peer receives them
    other.apply([from_wire(item) for item in wire], {local.replica: 1})
    assert [tuple(map(repr, row)) for row in rows(other_db)] == [tuple(map(repr, row)) for row in expected]  # repr distinguishes -0.0 and types


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_changing_the_primary_key_deletes_the_old_key(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    execute(db, "INSERT INTO files (path, size) VALUES ('old', 1)", "UPDATE files SET path = 'new' WHERE path = 'old'")
    assert ops(local, "files", "old") == ["put", "delete"]
    assert ops(local, "files", "new") == ["put"]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_writes_through_a_plain_sqlite3_connection_are_captured(tmp_path: Path) -> None:
    _db, local = make(tmp_path)
    connection = sqlite3.connect(tmp_path / "a.sqlite")
    connection.execute("INSERT OR IGNORE INTO files (path) VALUES ('raw')")
    connection.execute("INSERT OR REPLACE INTO files (path, size) VALUES ('raw', 5)")
    connection.commit()
    connection.close()
    assert [change.row["size"] for change in local.history("files", "raw") if change.row] == [None, 5]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_rolled_back_writes_are_not_recorded(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    with pytest.raises(ZeroDivisionError), db.write() as tx:
        tx.execute("INSERT INTO files (path) VALUES ('a')")
        raise ZeroDivisionError
    assert local.history("files", "a") == []
    assert local.start_push() is None


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_existing_rows_are_recorded_once_when_sync_is_first_attached(tmp_path: Path) -> None:
    db = make_database(tmp_path, SCHEMA, "INSERT INTO files (path, size) VALUES ('before', 1)")
    local = Local(db, ["files"])
    assert [change.row for change in local.history("files", "before")] == [{"path": "before", "size": 1, "mtime": None, "digest": None}]
    again = Local(db, ["files"])  # the triggers are already in place, so nothing is recorded again
    assert len(again.history("files", "before")) == 1
    assert again.replica == local.replica


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_triggers_follow_a_schema_change(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    execute(db, "INSERT INTO files (path) VALUES ('a')", "ALTER TABLE files ADD COLUMN owner TEXT")
    local = Local(db, ["files"])
    execute(db, "UPDATE files SET owner = 'me'")
    last = local.history("files", "a")[-1]
    assert last.row is not None and last.row["owner"] == "me"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_tables_that_cannot_be_synced_are_rejected(tmp_path: Path) -> None:
    db = make_database(tmp_path, "CREATE TABLE keyless (a, b)")
    for tables in (["keyless"], ["missing"], ["dsqlite_change"], []):
        with pytest.raises(TableError):
            Local(db, tables)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_composite_primary_key(tmp_path: Path) -> None:
    db = make_database(tmp_path, "CREATE TABLE pairs (b INTEGER, a TEXT, v, PRIMARY KEY (a, b))")
    local = Local(db, ["pairs"])
    execute(db, "INSERT INTO pairs VALUES (2, 'x', 'v1')")
    (change,) = local.history("pairs", ("x", 2))
    assert (change.key, change.pk) == ("t78,i2", ("x", 2))
    with pytest.raises(TableError):
        local.history("pairs", "x")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_restore_writes_an_earlier_state_as_a_new_local_write(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    for statement in ("INSERT INTO files (path, size) VALUES ('a', 1)", "UPDATE files SET size = 2", "DELETE FROM files"):
        with db.write() as tx:
            tx.execute(statement)
    first, second, deleted = local.history("files", "a")
    local.restore("files", "a", first.stamp)
    assert rows(db) == [("a", 1, None, None)]
    local.restore("files", "a", deleted.stamp)
    assert rows(db) == []
    local.restore("files", "a", second.stamp)
    assert rows(db) == [("a", 2, None, None)]
    assert len(local.history("files", "a")) == 6
    with pytest.raises(HistoryError):
        local.restore("files", "a", Stamp(1, 1, "nobody"))


def remote(pk: str, wall_ms: int, size: int | None, replica: str = "peer") -> Change:
    """A change of a files row as a peer made it at a time: a put with the size, or a delete if the size is None."""
    row = None if size is None else {"path": pk, "size": size, "mtime": None, "digest": None}
    return Change("files", key_of((pk,)), "delete" if size is None else "put", Stamp(wall_ms, 0, replica), row)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_apply_keeps_the_greatest_stamp_g3(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    assert local.apply([remote("a", 200, 2), remote("a", 100, 1), remote("b", 100, 1), remote("b", 200, None)], {"peer": 4}) == (3, 1)
    assert rows(db) == [("a", 2, None, None)]  # the older put of "a" lost, and the delete of "b" won
    assert local.apply([remote("b", 150, 3)], {"peer": 5}) == (0, 1)  # older than the tombstone
    assert rows(db) == [("a", 2, None, None)]
    assert local.apply([remote("a", 200, 9, replica="zzz")], {"zzz": 1}) == (1, 0)  # same time and counter: the greater replica id wins
    assert local.apply([remote("a", 200, 8, replica="aaa")], {"aaa": 1}) == (0, 1)
    assert rows(db) == [("a", 9, None, None)]
    assert len(local.history("files", "a")) == 4  # losers are still history
    assert local.peer_positions() == {"peer": 5, "zzz": 1, "aaa": 1}
    assert local.start_push() is None  # applied changes are not local changes


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_local_write_after_apply_is_newer_than_what_was_applied(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    future = 10**14
    local.apply([remote("a", future, 1)], {"peer": 1})
    execute(db, "UPDATE files SET size = 2")
    assert local.history("files", "a")[-1].stamp > Stamp(future, 0, "peer")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_apply_is_idempotent(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    changes = [remote("a", 100, 1), remote("a", 200, None), remote("b", 100, 1)]
    local.apply(changes, {"peer": 3})
    before = rows(db)
    assert local.apply(changes, {"peer": 3}) == (0, 3)
    assert rows(db) == before
    assert len(local.history("files", "a")) == 2


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_apply_is_all_or_nothing_g5(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    mismatched = Change("files", key_of(("b",)), "put", Stamp(100, 0, "peer"), {"path": "b", "unknown": 1})
    with pytest.raises(SchemaMismatchError):
        local.apply([remote("a", 100, 1), mismatched], {"peer": 2})
    assert rows(db) == []
    assert local.history("files", "a") == []
    assert local.peer_positions() == {}
    with db.write() as tx:  # the applying flag was rolled back, so local writes are captured again
        tx.execute("INSERT INTO files (path) VALUES ('c')")
    assert len(local.history("files", "c")) == 1


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_an_interrupted_push_repeats_the_same_range_g6(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    execute(db, "INSERT INTO files (path) VALUES ('a')", "INSERT INTO files (path) VALUES ('b')")
    assert local.start_push() == (1, 2)
    with db.write() as tx:  # written after the push started, as if the process had then crashed before finishing
        tx.execute("INSERT INTO files (path) VALUES ('c')")
    assert local.start_push() == (1, 2)
    assert [change.pk for change in local.local_changes(1, 2)] == [("a",), ("b",)]
    local.finish_push(2)
    assert local.start_push() == (3, 3)
    local.finish_push(3)
    assert local.start_push() is None
    assert not local.has_unpushed()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_snapshot_holds_the_current_state_of_every_row(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    execute(db, "INSERT INTO files (path, size) VALUES ('a', 1)", "UPDATE files SET size = 2", "INSERT INTO files (path) VALUES ('gone')", "DELETE FROM files WHERE path = 'gone'")
    local.apply([remote("r", 10**14, 7)], {"peer": 3})
    with local.snapshot() as (stream, positions):
        changes = list(stream)
    assert [(change.pk, change.op, change.row and change.row["size"]) for change in changes] == [(("a",), "put", 2), (("gone",), "delete", None), (("r",), "put", 7)]
    assert positions == {"peer": 3}  # and none of its own: it has pushed nothing

    other_db, other = make(tmp_path, "b")
    other.apply(changes, positions)
    assert rows(other_db) == rows(db)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_keys_are_the_same_in_sql_and_python(tmp_path: Path) -> None:
    db = make_database(tmp_path, "CREATE TABLE things (a, b, v, PRIMARY KEY (a, b))")
    local = Local(db, ["things"])
    keys = [(1, "text é 😀 ,'\""), (-(2**63), b"\x00,\xff"), ("", None), (2**63 - 1, "")]
    with db.write() as tx:
        tx.executemany("INSERT INTO things VALUES (?, ?, 0)", keys)
    for pk in keys:
        (change,) = local.history("things", pk)
        assert change.pk == pk
        assert change.key == key_of(pk)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_real_primary_key_value_is_refused(tmp_path: Path) -> None:
    db = make_database(tmp_path, "CREATE TABLE things (k PRIMARY KEY, v)")
    local = Local(db, ["things"])
    with pytest.raises(sqlite3.IntegrityError, match="REAL primary key"), db.write() as tx:
        tx.execute("INSERT INTO things VALUES (1.5, 0)")
    with pytest.raises(TableError, match="REAL primary key"):
        local.history("things", 1.5)
    execute(db, "DROP TRIGGER dsqlite_things_insert", "INSERT INTO things VALUES (1.5, 0)")
    with pytest.raises(TableError, match="REAL primary key"):  # found when the triggers are put back
        Local(db, ["things"])


UNIQUE_SCHEMA = "CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT UNIQUE, first TEXT COLLATE NOCASE, last TEXT, UNIQUE (first, last))"


def make_users(tmp_path: Path) -> tuple[Database, Local]:
    """A database with the users table, which has unique indexes besides its primary key, and its Local."""
    db = make_database(tmp_path, UNIQUE_SCHEMA, name="users")
    return db, Local(db, ["users"])


def live_keys(db: Database) -> list[str]:
    """The keys dsqlite holds as existing rows."""
    with db.read() as tx:
        return [str(row[0]) for row in tx.execute("SELECT key FROM dsqlite_row WHERE deleted = 0 ORDER BY key").fetchall()]


def table_keys(db: Database, table: str = "users") -> list[str]:
    """The keys of the rows that are in the table."""
    with db.read() as tx:
        return sorted(key_of((row[0],)) for row in tx.execute(f"SELECT id FROM {table}").fetchall())


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize(
    "statement",
    [
        "INSERT OR REPLACE INTO users VALUES ('b', 'a@x', 'Bob', 'B')",  # the email of a
        "REPLACE INTO users VALUES ('b', 'b@x', 'ANN', 'A')",  # the name of a: two columns, one compared without case
        "UPDATE OR REPLACE users SET email = 'a@x' WHERE id = 'c'",
        "INSERT OR REPLACE INTO users VALUES ('b', 'a@x', 'cy', 'C')",  # the email of a and the name of c
    ],
)
def test_a_row_deleted_by_a_replace_is_recorded_as_deleted(tmp_path: Path, statement: str) -> None:
    db, local = make_users(tmp_path)
    execute(db, "INSERT INTO users VALUES ('a', 'a@x', 'Ann', 'A')", "INSERT INTO users VALUES ('c', 'c@x', 'Cy', 'C')")
    with db.write() as tx:
        tx.execute(statement)
    assert live_keys(db) == table_keys(db)  # what dsqlite holds as existing is what exists
    assert key_of(("a",)) not in table_keys(db)
    history = local.history("users", "a")
    assert [change.op for change in history] == ["put", "delete"]
    assert history[1].origin == "local"
    with db.read() as tx:
        assert tx.execute("SELECT COUNT(*) FROM dsqlite_replaced").fetchone()[0] == 0


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_replace_of_the_same_row_and_writes_that_replace_nothing_record_no_delete(tmp_path: Path) -> None:
    db, local = make_users(tmp_path)
    execute(db, "INSERT INTO users VALUES ('a', 'a@x', 'Ann', 'A')", "INSERT INTO users VALUES ('c', NULL, NULL, NULL)")
    with db.write() as tx:
        tx.execute("INSERT OR REPLACE INTO users VALUES ('a', 'a@x', 'Ann', 'A2')")  # the same row again
        tx.execute("INSERT OR IGNORE INTO users VALUES ('b', 'a@x', 'Bob', 'B')")  # not written, so a is still there
        tx.execute("INSERT INTO users VALUES ('d', NULL, NULL, NULL)")  # NULL is not the unique value of c
        tx.execute("UPDATE users SET last = 'A3' WHERE id = 'a'")
        tx.execute("UPDATE OR REPLACE users SET id = 'e' WHERE id = 'd'")  # a new key, nothing replaced
    with pytest.raises(sqlite3.IntegrityError), db.write() as tx:
        tx.execute("INSERT INTO users VALUES ('f', 'a@x', 'Fay', 'F')")  # refused
    assert table_keys(db) == live_keys(db) == sorted(key_of((pk,)) for pk in ("a", "c", "e"))
    assert ops(local, "users", "a") == ["put", "put", "put"]
    assert ops(local, "users", "c") == ["put"]
    assert ops(local, "users", "d") == ["put", "delete"]  # the old key of e
    assert local.history("users", "b") == local.history("users", "f") == []


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_replace_triggers_are_only_on_tables_with_unique_indexes_and_follow_them(tmp_path: Path) -> None:
    plain = {f"dsqlite_users_{suffix}" for suffix in ("insert", "update", "rekey", "delete")}
    replace = {f"dsqlite_users_{suffix}" for suffix in ("replace_insert", "replace_update", "replaced_insert", "replaced_update")}
    db = make_database(tmp_path, "CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT)", name="users")
    Local(db, ["users"])
    assert set(trigger_tables(db)) == plain
    execute(db, "CREATE UNIQUE INDEX users_email ON users (email)")
    Local(db, ["users"])
    assert set(trigger_tables(db)) == plain | replace
    execute(db, "DROP INDEX users_email", "CREATE INDEX users_plain ON users (email)")  # an index that is not unique replaces nothing
    Local(db, ["users"])
    assert set(trigger_tables(db)) == plain


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize(
    ("index", "kind"),
    [
        ("CREATE UNIQUE INDEX users_partial ON users (email) WHERE email IS NOT NULL", "partial"),
        ("CREATE UNIQUE INDEX users_expression ON users (lower(email))", "on an expression"),
    ],
)
def test_a_table_with_a_unique_index_that_is_partial_or_on_an_expression_is_refused(tmp_path: Path, index: str, kind: str) -> None:
    db = make_database(tmp_path, "CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT)", index, name="users")
    with pytest.raises(TableError, match=f"unique index that is {kind}"):
        Local(db, ["users"])
    assert trigger_tables(db) == {}  # nothing was installed
    execute(db, f"DROP INDEX {index.split()[3]}", "CREATE INDEX users_email ON users (lower(email)) WHERE email IS NOT NULL")
    Local(db, ["users"])  # the same index, not unique, is no obstacle


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_table_that_is_not_synced_any_more_loses_its_triggers_and_is_not_recorded(tmp_path: Path) -> None:
    db = make_database(
        tmp_path,
        "CREATE TABLE kept (id TEXT PRIMARY KEY)",
        "CREATE TABLE dropped (id TEXT PRIMARY KEY, u TEXT UNIQUE)",
        "CREATE TRIGGER app_trigger AFTER INSERT ON dropped BEGIN SELECT 1; END",
        name="two",
    )
    both = Local(db, ["kept", "dropped"])
    execute(db, "INSERT INTO dropped VALUES ('a', 'x')")
    assert len(both.history("dropped", "a")) == 1
    local = Local(db, ["kept"])
    triggers = trigger_tables(db)
    assert set(triggers.values()) == {"kept", "dropped"}
    assert [name for name, table in triggers.items() if table == "dropped"] == ["app_trigger"]  # the application's own stays
    execute(db, "INSERT INTO dropped VALUES ('b', 'y')")
    assert len(rows(db, "dsqlite_change WHERE tbl = 'dropped'", "seq")) == 1  # the write before, and not this one
    # What was recorded of the table is a range to push that holds nothing to upload.
    assert local.start_push() == (1, 1)
    assert local.local_changes(1, 1) == []
    local.finish_push(1, uploaded=False)
    assert local.start_push() is None
    assert local.objects_since_snapshot() == 0


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_change_objects_are_counted_towards_the_next_snapshot_in_the_database(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    execute(db, "INSERT INTO files (path) VALUES ('a')")
    first_last = local.start_push()
    assert first_last is not None
    local.finish_push(first_last[1])
    local.apply([], {"peer": 1}, objects=1)
    local.apply([], {"peer": 2})  # a snapshot is not a change object
    assert local.objects_since_snapshot() == 2
    assert Local(db, ["files"]).objects_since_snapshot() == 2  # kept in the database, not in the object
    assert local.snapshot_seen() is None
    local.snapshot_uploaded("a snapshot's key")
    assert local.objects_since_snapshot() == 0
    assert Local(db, ["files"]).snapshot_seen() == "a snapshot's key"


def plan(db: Database, statement: str) -> str:
    """SQLite's query plan of a statement."""
    with db.read() as tx:
        return " | ".join(str(row[3]) for row in tx.execute(f"EXPLAIN QUERY PLAN {statement}").fetchall())


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_noting_the_rows_a_write_replaces_searches_the_unique_indexes(tmp_path: Path) -> None:
    db, local = make_users(tmp_path)
    table = local.tables["users"]
    assert len(table.unique) == 2
    # NEW and OLD only exist in a trigger, so here they are the aliases of two one-row subqueries.
    select = table.replaced_select("NEW", "OLD").replace("NEW.", "new_row.").replace("OLD.", "old_row.")
    found = plan(db, f"SELECT * FROM (SELECT * FROM users LIMIT 1) AS new_row, (SELECT * FROM users LIMIT 1) AS old_row WHERE EXISTS ({select})")
    assert found.count("SEARCH t USING INDEX") == 2  # one per unique index
    assert "SCAN t" not in found  # and never the whole table, which every write would then read


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_what_was_written_without_triggers_is_recorded_when_they_are_put_back(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    with db.write() as tx:
        tx.executemany("INSERT INTO files (path) VALUES (?)", [("kept",), ("deleted",)])
    execute(db, "DROP TRIGGER dsqlite_files_delete", "DROP TRIGGER dsqlite_files_insert", "DELETE FROM files WHERE path = 'deleted'", "INSERT INTO files (path) VALUES ('added')")
    assert ops(local, "files", "deleted") == ["put"]
    again = Local(db, ["files"])
    assert ops(again, "files", "deleted") == ["put", "delete"]
    assert ops(again, "files", "added") == ["put"]
    assert ops(again, "files", "kept") == ["put"]
    assert rows(db) == [("added", None, None, None), ("kept", None, None, None)]
    for statement in again.tables["files"].baseline_sql()[-2:]:  # the two that look for recorded rows that are gone
        assert "CORRELATED" not in plan(db, statement)  # the table is read once, not once per recorded row


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_change_that_is_never_sent_is_not_the_position_that_a_replica_says_it_has_pushed(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    execute(db, "INSERT INTO files (path, size) VALUES ('a', 1)")
    # Its first pull gives it a later write of the row, so its own is not the row's state, and is not sent.
    later = Stamp(10**13, 0, "peer")
    local.apply([Change("files", key_of(("a",)), "put", later, {"path": "a", "size": 2, "mtime": None, "digest": None})], {"peer": 4}, seen=True)
    assert local.reconcile((later.wall_ms, later.counter), started=1.0) == 0
    first, last = local.start_push() or (0, 0)
    assert local.local_changes(first, last) == []  # so no object is uploaded for it
    local.finish_push(last, uploaded=False)
    applied = local.applied()
    # No other replica can get to a position that no object has: saying it would keep them all from forgetting deletes.
    assert applied.positions == {"peer": 4} and not applied.unpushed
    execute(db, "INSERT INTO files (path, size) VALUES ('b', 1)")
    first, last = local.start_push() or (0, 0)
    assert [change.key for change in local.local_changes(first, last)] == [key_of(("b",))]
    local.finish_push(last)
    assert local.applied().positions == {"peer": 4, local.replica: last}
