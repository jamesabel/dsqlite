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

SCHEMA = "CREATE TABLE files (path TEXT PRIMARY KEY, size INTEGER, mtime REAL, digest BLOB)"


def make(tmp_path: Path, name: str = "a") -> tuple[Database, Local]:
    db = Database(tmp_path / f"{name}.sqlite")
    with db.write() as tx:
        tx.execute(SCHEMA)
    return db, Local(db, ["files"])


def rows(db: Database) -> list[tuple[object, ...]]:
    with db.read() as tx:
        return [tuple(row) for row in tx.execute("SELECT * FROM files ORDER BY path").fetchall()]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_every_write_is_recorded_with_its_row_image(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    with db.write() as tx:
        tx.execute("INSERT INTO files VALUES ('a', 1, 1.5, x'00FF')")
    with db.write() as tx:
        tx.execute("UPDATE files SET size = 2 WHERE path = 'a'")
    with db.write() as tx:
        tx.execute("DELETE FROM files WHERE path = 'a'")
    history = local.history("files", "a")
    assert [change.op for change in history] == ["put", "put", "delete"]
    assert history[0].row == {"path": "a", "size": 1, "mtime": 1.5, "digest": b"\x00\xff"}
    assert history[1].row == {"path": "a", "size": 2, "mtime": 1.5, "digest": b"\x00\xff"}
    assert history[2].row is None
    assert all(change.origin == "local" and change.stamp.replica == local.replica for change in history)
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_stamps_strictly_increase_even_within_one_statement(tmp_path: Path) -> None:
    db, _local = make(tmp_path)
    with db.write() as tx:
        tx.executemany("INSERT INTO files (path) VALUES (?)", [(str(i),) for i in range(200)])
        tx.execute("UPDATE files SET size = 1")
        stamps = [(row[0], row[1]) for row in tx.execute("SELECT wall_ms, counter FROM dsqlite_change ORDER BY seq").fetchall()]
    assert len(stamps) == 400
    assert all(earlier < later for earlier, later in itertools.pairwise(stamps))
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_clock_does_not_go_backwards_when_the_wall_clock_does(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    future = 10**14  # far ahead of the wall clock
    with db.write() as tx:
        tx.execute("UPDATE dsqlite_state SET wall_ms = ?, counter = 7", (future,))
        tx.execute("INSERT INTO files (path) VALUES ('a')")
    assert local.history("files", "a")[0].stamp == Stamp(future, 8, local.replica)
    db.close()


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
    db.close()
    other_db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_changing_the_primary_key_deletes_the_old_key(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    with db.write() as tx:
        tx.execute("INSERT INTO files (path, size) VALUES ('old', 1)")
        tx.execute("UPDATE files SET path = 'new' WHERE path = 'old'")
    assert [change.op for change in local.history("files", "old")] == ["put", "delete"]
    assert [change.op for change in local.history("files", "new")] == ["put"]
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_writes_through_a_plain_sqlite3_connection_are_captured(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    connection = sqlite3.connect(tmp_path / "a.sqlite")
    connection.execute("INSERT OR IGNORE INTO files (path) VALUES ('raw')")
    connection.execute("INSERT OR REPLACE INTO files (path, size) VALUES ('raw', 5)")
    connection.commit()
    connection.close()
    assert [change.row["size"] for change in local.history("files", "raw") if change.row] == [None, 5]
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_rolled_back_writes_are_not_recorded(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    with pytest.raises(ZeroDivisionError), db.write() as tx:
        tx.execute("INSERT INTO files (path) VALUES ('a')")
        raise ZeroDivisionError
    assert local.history("files", "a") == []
    assert local.start_push() is None
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_existing_rows_are_recorded_once_when_sync_is_first_attached(tmp_path: Path) -> None:
    db = Database(tmp_path / "a.sqlite")
    with db.write() as tx:
        tx.execute(SCHEMA)
        tx.execute("INSERT INTO files (path, size) VALUES ('before', 1)")
    local = Local(db, ["files"])
    assert [change.row for change in local.history("files", "before")] == [{"path": "before", "size": 1, "mtime": None, "digest": None}]
    again = Local(db, ["files"])  # the triggers are already in place, so nothing is recorded again
    assert len(again.history("files", "before")) == 1
    assert again.replica == local.replica
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_triggers_follow_a_schema_change(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    with db.write() as tx:
        tx.execute("INSERT INTO files (path) VALUES ('a')")
        tx.execute("ALTER TABLE files ADD COLUMN owner TEXT")
    local = Local(db, ["files"])
    with db.write() as tx:
        tx.execute("UPDATE files SET owner = 'me'")
    last = local.history("files", "a")[-1]
    assert last.row is not None and last.row["owner"] == "me"
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_tables_that_cannot_be_synced_are_rejected(tmp_path: Path) -> None:
    db = Database(tmp_path / "a.sqlite")
    with db.write() as tx:
        tx.execute("CREATE TABLE keyless (a, b)")
    for tables in (["keyless"], ["missing"], ["dsqlite_change"], []):
        with pytest.raises(TableError):
            Local(db, tables)
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_composite_primary_key(tmp_path: Path) -> None:
    db = Database(tmp_path / "a.sqlite")
    with db.write() as tx:
        tx.execute("CREATE TABLE pairs (b INTEGER, a TEXT, v, PRIMARY KEY (a, b))")
    local = Local(db, ["pairs"])
    with db.write() as tx:
        tx.execute("INSERT INTO pairs VALUES (2, 'x', 'v1')")
    (change,) = local.history("pairs", ("x", 2))
    assert (change.key, change.pk) == ("t78,i2", ("x", 2))
    with pytest.raises(TableError):
        local.history("pairs", "x")
    db.close()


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
    db.close()


def remote(pk: str, wall_ms: int, size: int | None, replica: str = "peer") -> Change:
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
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_local_write_after_apply_is_newer_than_what_was_applied(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    future = 10**14
    local.apply([remote("a", future, 1)], {"peer": 1})
    with db.write() as tx:
        tx.execute("UPDATE files SET size = 2")
    assert local.history("files", "a")[-1].stamp > Stamp(future, 0, "peer")
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_apply_is_idempotent(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    changes = [remote("a", 100, 1), remote("a", 200, None), remote("b", 100, 1)]
    local.apply(changes, {"peer": 3})
    before = rows(db)
    assert local.apply(changes, {"peer": 3}) == (0, 3)
    assert rows(db) == before
    assert len(local.history("files", "a")) == 2
    db.close()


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
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_an_interrupted_push_repeats_the_same_range_g6(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    with db.write() as tx:
        tx.execute("INSERT INTO files (path) VALUES ('a')")
        tx.execute("INSERT INTO files (path) VALUES ('b')")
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
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_snapshot_holds_the_current_state_of_every_row(tmp_path: Path) -> None:
    db, local = make(tmp_path)
    with db.write() as tx:
        tx.execute("INSERT INTO files (path, size) VALUES ('a', 1)")
        tx.execute("UPDATE files SET size = 2")
        tx.execute("INSERT INTO files (path) VALUES ('gone')")
        tx.execute("DELETE FROM files WHERE path = 'gone'")
    local.apply([remote("r", 10**14, 7)], {"peer": 3})
    changes, positions = local.snapshot()
    assert [(change.pk, change.op, change.row and change.row["size"]) for change in changes] == [(("a",), "put", 2), (("gone",), "delete", None), (("r",), "put", 7)]
    assert positions == {"peer": 3, local.replica: 0}

    other_db, other = make(tmp_path, "b")
    other.apply(changes, positions)
    assert rows(other_db) == rows(db)
    db.close()
    other_db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_keys_are_the_same_in_sql_and_python(tmp_path: Path) -> None:
    db = Database(tmp_path / "a.sqlite")
    with db.write() as tx:
        tx.execute("CREATE TABLE things (a, b, v, PRIMARY KEY (a, b))")
    local = Local(db, ["things"])
    keys = [(1, "text é 😀 ,'\""), (-(2**63), b"\x00,\xff"), ("", None), (2**63 - 1, "")]
    with db.write() as tx:
        tx.executemany("INSERT INTO things VALUES (?, ?, 0)", keys)
    for pk in keys:
        (change,) = local.history("things", pk)
        assert change.pk == pk
        assert change.key == key_of(pk)
    db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_real_primary_key_value_is_refused(tmp_path: Path) -> None:
    db = Database(tmp_path / "a.sqlite")
    with db.write() as tx:
        tx.execute("CREATE TABLE things (k PRIMARY KEY, v)")
    local = Local(db, ["things"])
    with pytest.raises(sqlite3.IntegrityError, match="REAL primary key"), db.write() as tx:
        tx.execute("INSERT INTO things VALUES (1.5, 0)")
    with pytest.raises(TableError, match="REAL primary key"):
        local.history("things", 1.5)
    with db.write() as tx:
        tx.execute("DROP TRIGGER dsqlite_things_insert")
        tx.execute("INSERT INTO things VALUES (1.5, 0)")
    with pytest.raises(TableError, match="REAL primary key"):  # found when the triggers are put back
        Local(db, ["things"])
    db.close()
