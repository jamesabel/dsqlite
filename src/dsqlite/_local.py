"""
The local half of dsqlite: change capture, history, and applying remote changes. Nothing here touches the network.

Rows are read by index, so the application's Database may use the default row factory or sqlite3.Row.

``dsqlite_state`` has one row, which holds everything that is one value per database. It is read and written through
_state() and _set_state() (inside a transaction that does more) or Local._get() and Local._set() (on their own).
"""

import heapq
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import astuple, dataclass
from typing import Any

from msqlite import Database, Transaction

from ._sql import (
    ADVANCE,
    CHANGE_COLUMNS,
    MIGRATIONS,
    ROW_COLUMNS,
    SEQ,
    STAMP,
    STAMP_COLUMNS,
    TICK,
    Table,
    check_database,
    install,
    own_triggers,
    read_table,
    remove_all,
    remove_unsynced,
    same_stamp,
    stamp_columns,
    table_schema,
)
from ._types import Change, CheckIssue, DifferentSchemaError, HistoryError, LocalSchemaVersionError, Stamp, TableError, TargetChangedError, key_of, row_issue, values_of

# Conditions on dsqlite_change (alias c), for Local._read() and Local._stream():
_CURRENT = f"EXISTS (SELECT 1 FROM dsqlite_row AS r WHERE r.tbl = c.tbl AND r.key = c.key AND {same_stamp('r', 'c')})"  # the change is the current state of its row
_HAS_STAMP = " AND ".join(f"c.{column} = ?" for column in STAMP)  # the change has the stamp given as parameters
_SENT = "c.origin = 'local' AND c.unsent = 0"  # the change is one that this replica pushes: its own, and not one it never sends (see Local.reconcile())
# True if there are local changes that no push has started for (an expression, for a SELECT).
_UNPUSHED = "EXISTS (SELECT 1 FROM dsqlite_change WHERE origin = 'local' AND seq > (SELECT pushed_seq FROM dsqlite_state))"
_BATCH = 1000  # the rows that Local._stream() reads at a time

START_OVER = "A schema change takes a greater schema_version and a new start (dsqlite.start_over())."


def _state(tx: Transaction, *columns: str) -> tuple[Any, ...]:
    """The values of columns of dsqlite_state."""
    return tuple(tx.execute(f"SELECT {', '.join(columns)} FROM dsqlite_state").fetchone())


def _set_state(tx: Transaction, **values: Any) -> None:
    """Set columns of dsqlite_state, each given as a keyword."""
    tx.execute(f"UPDATE dsqlite_state SET {', '.join(f'{column} = ?' for column in values)}", tuple(values.values()))


def _stays(tx: Transaction, column: str, value: Any) -> Any:
    """
    Record a value in a column of dsqlite_state that then stays the same. Returns None if it is recorded now, or
    was already; if another value is recorded, nothing is changed and that value is returned.
    """
    (recorded,) = _state(tx, column)
    if recorded is not None and recorded != value:
        return recorded
    _set_state(tx, **{column: value})
    return None


def _or_none[T](value: Any, cast: Callable[[Any], T]) -> T | None:
    """A value read from the database as a type, or None if it is NULL there."""
    return None if value is None else cast(value)


def _peer_positions(tx: Transaction) -> dict[str, int]:
    """Per peer replica, the last seq of its changes that has been applied here."""
    return {str(row[0]): int(row[1]) for row in tx.execute("SELECT replica, last_seq FROM dsqlite_peer").fetchall()}


def _forgettable(alias: str, first: int, aged: bool) -> str:
    """
    The condition that a row of a table alias has a stamp that the other replicas may have forgotten a delete with
    (see Local.reconcile()): no later than a time and counter, which are the parameters numbered ``first`` and the
    next, and, if ``aged``, from before the time that is the parameter after those.
    """
    condition = f"({alias}.wall_ms, {alias}.counter) <= (?{first}, ?{first + 1})"
    return f"{condition} AND {alias}.wall_ms < ?{first + 2}" if aged else condition


def start_over(db: Database) -> None:
    """
    Remove everything dsqlite keeps in a database: its triggers and its tables, with the history and the replica id.
    The application's tables and their rows are not touched. No Sync of the database may be in use.

    The next Sync created on the database starts from scratch, as on a database dsqlite has never seen: a new
    replica, whose existing rows are recorded as there before any synced write: another replica's state of a row
    wins over them, and rows that only this database has are added to the others. This is how an application changes the
    schema of its synced tables, or moves a database to another bucket or name. For a schema change it changes its
    tables, starts over and creates its Sync with a greater ``schema_version``, on every computer. dsqlite takes no
    other part in a migration.
    """
    with db.write() as tx:
        remove_all(tx)


@dataclass
class LocalCheck:
    """What Local.check() found in the local database, and what of it is to be compared with the bucket: all as of one moment."""

    issues: list[CheckIssue]  # the inconsistencies within the database
    rows: int  # the rows of the synced tables
    registered: bool  # this replica has recorded its id in the bucket
    positions: dict[str, int]  # per peer, the last seq of its changes applied here
    stamps: dict[tuple[str, str], Stamp]  # the winning stamp of each row, by table and key
    pushed: list[Change]  # the local changes that are recorded as pushed
    unpushed: list[Change]  # and those that are not
    remote: set[tuple[str, str, Stamp]]  # the table, key and stamp of each change of another replica in the history
    live: set[tuple[str, str]]  # the table and key of each row that is recorded as there, not deleted


@dataclass(frozen=True)
class Applied:
    """What a replica has applied as of one moment, which it writes to the bucket for the others (see Local.applied())."""

    positions: dict[str, int]  # per replica, the last seq of its changes that is applied here; its own: that is in the bucket
    clock: tuple[int, int]  # the time and counter of the hybrid logical clock: no stamp here is greater
    seq: int  # the last seq of the local history
    unpushed: bool  # there are local changes that are not in the bucket


class Local:
    """
    dsqlite's tables and triggers in one local database.

    Creating one brings dsqlite's own schema up to date, installs the change-capture triggers of the synced tables,
    records whatever was written to them while no triggers were there, and removes the triggers of tables that are
    not synced any more.

    :param db: the application's database
    :param tables: the names of the tables to sync
    :param target: where the database syncs (the bucket and name), which then stays the same: a database that has
        synced somewhere else is refused with TargetChangedError. None for no such check.
    :param schema_version: the application's version of the schema of the synced tables, which then stays the same
        too: a database that has synced under another version is refused with SchemaMismatchError
    """

    def __init__(self, db: Database, tables: Sequence[str], target: str | None = None, schema_version: int = 1) -> None:
        if not tables:
            raise TableError("no tables to sync")
        self.db = db
        db.migrate(MIGRATIONS, name="dsqlite")
        with db.write() as tx:
            check_database(tx)
            if target is not None and (recorded := _stays(tx, "target", target)) is not None:
                raise TargetChangedError(f"this database has synced with {recorded}: to sync it with {target}, start over (dsqlite.start_over())")
            if (recorded := _stays(tx, "schema_version", schema_version)) is not None:
                raise LocalSchemaVersionError(f"this database has synced under schema version {recorded}, not {schema_version}. {START_OVER}")
            self.tables = {name: read_table(tx, name) for name in tables}
            self.schema = {name: table_schema(tx, name) for name in sorted(self.tables)}  # as the bucket has it (see Bucket.put_schema())
            for table in self.tables.values():
                install(tx, table)
            remove_unsynced(tx, self.tables)
            self.replica = str(_state(tx, "replica")[0])  # this database's replica id

    # dsqlite_state

    def _get(self, *columns: str) -> tuple[Any, ...]:
        """The values of columns of dsqlite_state, as they are now."""
        with self.db.read() as tx:
            return _state(tx, *columns)

    def _set(self, **values: Any) -> None:
        """Set columns of dsqlite_state, each given as a keyword."""
        with self.db.write() as tx:
            _set_state(tx, **values)

    # tables, keys and recorded changes

    def _table(self, name: str) -> Table:
        """A synced table, by name."""
        try:
            return self.tables[name]
        except KeyError:
            raise TableError(f'table "{name}" is not synced') from None

    def key(self, table_name: str, pk: Any) -> str:
        """The key of a row, from its primary key value, or a tuple of values for a composite primary key."""
        table = self._table(table_name)
        values = tuple(pk) if isinstance(pk, (tuple, list)) else (pk,)
        if len(values) != len(table.pk):
            raise TableError(f'the primary key of "{table.name}" has {len(table.pk)} column(s), got {len(values)} value(s)')
        return key_of(values)

    @staticmethod
    def _select(table: Table, where: str) -> str:
        """The SELECT of the recorded changes of a table that match a condition on dsqlite_change (alias c), each with its row image; a row of it is read by _change()."""
        return (
            f"SELECT c.seq, c.key, c.op, {stamp_columns('c')}, c.origin, {table.column_list('i')} "
            f"FROM dsqlite_change AS c LEFT JOIN {table.shadow} AS i ON i.{SEQ} = c.seq WHERE c.tbl = ? AND {where}"
        )

    @staticmethod
    def _change(table: Table, row: Sequence[Any]) -> tuple[int, Change]:
        """The seq and the change of a row of _select()."""
        image = dict(zip(table.columns, row[7:], strict=True)) if row[2] == "put" else None
        return row[0], Change(table=table.name, key=row[1], op=row[2], stamp=Stamp(row[3], row[4], row[5]), row=image, origin=row[6])

    def _read(self, tx: Transaction, where: str, parameters: tuple[Any, ...] = (), tables: Sequence[Table] | None = None) -> list[Change]:
        """
        The recorded changes that match a condition on dsqlite_change (alias c), with their row images, in seq order.
        ``tables`` limits them to those tables; the default is every synced table.
        """
        found: list[tuple[int, Change]] = []
        for table in self.tables.values() if tables is None else tables:
            rows = tx.execute(self._select(table, where), (table.name, *parameters)).fetchall()
            found.extend(self._change(table, row) for row in rows)
        return [change for _seq, change in sorted(found, key=lambda item: item[0])]

    def _stream(self, tx: Transaction, table: Table, where: str) -> Iterator[tuple[int, Change]]:
        """
        As _read() for one table, but read from the database as it is asked for, a batch at a time: each change with
        its seq, in seq order. It is for what may not fit in memory, and is only good inside its transaction.
        """
        cursor = tx.execute(f"{self._select(table, where)} ORDER BY c.seq", (table.name,))
        while rows := cursor.fetchmany(_BATCH):
            for row in rows:
                yield self._change(table, row)

    # history

    def history(self, table_name: str, pk: Any) -> list[Change]:
        """Every recorded write of one row, oldest first."""
        key = self.key(table_name, pk)
        with self.db.read() as tx:
            return sorted(self._read(tx, "c.key = ?", (key,), [self._table(table_name)]), key=lambda change: change.stamp)

    def restore(self, table_name: str, pk: Any, stamp: Stamp) -> None:
        """
        Write the state a row had at ``stamp`` back to the table. This is an ordinary local write, so it gets a new
        stamp and syncs like any other.
        """
        table = self._table(table_name)
        key = self.key(table_name, pk)
        with self.db.write() as tx:
            found = self._read(tx, f"c.key = ? AND {_HAS_STAMP}", (key, *astuple(stamp)), [table])
            if not found:
                raise HistoryError(f'no write of "{table.name}" {values_of(key)} with {stamp}')
            self._write(tx, table, found[0])

    @staticmethod
    def _check(table: Table, change: Change) -> None:
        """Raise SchemaMismatchError if the change's row does not have exactly the table's columns."""
        if change.row is not None and set(change.row) != set(table.columns):
            raise DifferentSchemaError(f'table "{table.name}" has columns {sorted(table.columns)} here, the change has {sorted(change.row)}. {START_OVER}')

    def _write(self, tx: Transaction, table: Table, change: Change) -> None:
        """Put or delete the change's row in its table."""
        if change.row is None:
            tx.execute(table.delete_sql(), values_of(change.key))
        else:
            self._check(table, change)
            tx.execute(table.put_sql(), tuple(change.row[column] for column in table.columns))

    # push

    def registered(self) -> bool:
        """True if this replica has recorded its id in the bucket."""
        return bool(self._get("registered")[0])

    def set_registered(self) -> None:
        """Record that this replica's id is in the bucket."""
        self._set(registered=1)

    def has_unpushed(self) -> bool:
        """True if there are local changes that no push has started for."""
        with self.db.read() as tx:
            return bool(tx.execute(f"SELECT {_UNPUSHED}").fetchone()[0])

    def start_push(self) -> tuple[int, int] | None:
        """
        The seq range of local changes to push next, or None if there are none. The range is recorded before it is
        returned, so a push interrupted by a crash is repeated with exactly the same range.
        """
        with self.db.write() as tx:
            pushed_seq, pending_first, pending_last = _state(tx, "pushed_seq", "pending_first", "pending_last")
            if pending_first is not None:
                return int(pending_first), int(pending_last)
            first, last = tx.execute("SELECT MIN(seq), MAX(seq) FROM dsqlite_change WHERE origin = 'local' AND seq > ?", (pushed_seq,)).fetchone()
            if first is None:
                return None
            _set_state(tx, pending_first=first, pending_last=last)
            return int(first), int(last)

    def local_changes(self, first: int, last: int) -> list[Change]:
        """The local changes in a seq range that are pushed, in order. Writers are serialized, so a committed range holds only whole transactions."""
        with self.db.read() as tx:
            return self._read(tx, f"{_SENT} AND c.seq BETWEEN ? AND ?", (first, last))

    def finish_push(self, last: int, uploaded: bool = True) -> None:
        """
        Record that the range started by start_push(), which ends at ``last``, is done. ``uploaded`` says that it is
        in the bucket as a change object, which counts towards the next snapshot; a range that holds no changes of
        the synced tables is done without one.
        """
        with self.db.write() as tx:
            tx.execute(
                "UPDATE dsqlite_state SET pushed_seq = ?, pending_first = NULL, pending_last = NULL, objects_since_snapshot = objects_since_snapshot + ?",
                (last, int(uploaded)),
            )

    def pushed_seq(self) -> int:
        """The seq up to which every local change is in the bucket."""
        return int(self._get("pushed_seq")[0])

    # pull

    def peer_positions(self) -> dict[str, int]:
        """Per peer replica, the last seq of its changes that has been applied here."""
        with self.db.read() as tx:
            return _peer_positions(tx)

    def apply(self, changes: Sequence[Change], positions: dict[str, int], objects: int = 0, seen: bool = False) -> tuple[int, int]:
        """
        Apply remote changes in one transaction and advance the peer positions with them. A change is written to its
        table only if its stamp is greater than the row's current one; every change is recorded in the history.
        ``objects`` is how many change objects the changes are, which count towards the next snapshot. ``seen``
        notes the row of each change as one that the bucket has (see reconcile()).
        Returns (changes that won, changes that were superseded).

        Raises SchemaMismatchError if a change does not fit the local schema, and sqlite3.IntegrityError if writing
        one violates a constraint of the local database. Either leaves the database untouched.
        """
        applied = superseded = 0
        with self.db.write() as tx:
            _set_state(tx, applying=1)  # rolled back with everything else if this fails
            newest = Stamp(0, 0, "")
            for change in changes:
                if change.table not in self.tables:
                    raise DifferentSchemaError(f'table "{change.table}" is not synced here. {START_OVER}')
                table = self.tables[change.table]
                self._check(table, change)
                stamp = change.stamp
                newest = max(newest, stamp)
                if seen:
                    tx.execute("INSERT OR IGNORE INTO dsqlite_seen (tbl, key) VALUES (?, ?)", (table.name, change.key))
                recorded = tx.execute(
                    f"INSERT OR IGNORE INTO dsqlite_change ({CHANGE_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, 'remote')",
                    (table.name, change.key, change.op, *astuple(stamp)),
                )
                if recorded.rowcount == 1 and change.row is not None:  # not already in the history
                    tx.execute(table.image_sql(), (recorded.lastrowid, *(change.row[column] for column in table.columns)))
                current = tx.execute(f"SELECT {STAMP_COLUMNS} FROM dsqlite_row WHERE tbl = ? AND key = ?", (table.name, change.key)).fetchone()
                if current is not None and stamp <= Stamp(*current):
                    superseded += 1
                    continue
                self._write(tx, table, change)
                tx.execute(
                    f"INSERT OR REPLACE INTO dsqlite_row ({ROW_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?)",
                    (table.name, change.key, *astuple(stamp), int(change.op == "delete")),
                )
                applied += 1
            tx.execute(ADVANCE, (newest.wall_ms, newest.counter))  # the next local write must get a stamp greater than everything seen
            for replica, last_seq in positions.items():
                tx.execute("INSERT INTO dsqlite_peer (replica, last_seq) VALUES (?1, ?2) ON CONFLICT (replica) DO UPDATE SET last_seq = MAX(last_seq, ?2)", (replica, last_seq))
            tx.execute("UPDATE dsqlite_state SET applying = 0, objects_since_snapshot = objects_since_snapshot + ?", (objects,))
        return applied, superseded

    def pulled(self) -> tuple[float | None, str | None]:
        """
        When the last pull that left nothing behind started (time.time(); None if there has been none), and the key
        of the snapshot that this replica last started from (None if it has started from none).
        """
        pulled_at, snapshot_applied = self._get("pulled_at", "snapshot_applied")
        return _or_none(pulled_at, float), _or_none(snapshot_applied, str)

    def set_pulled(self, started: float) -> None:
        """Record that a pull that started at this time has left nothing behind."""
        self._set(pulled_at=started)

    def set_snapshot_applied(self, key: str) -> None:
        """Record that this replica has started from the snapshot ``key``."""
        self._set(snapshot_applied=key)

    # a replica that is new to the bucket

    def reconcile(self, floor: tuple[int, int] | None, started: float, before_ms: int | None = None) -> int:
        """
        The end of the first pull of a replica that is new to the bucket, which started at ``started``: give a new
        stamp to what this database has that the bucket may have forgotten. Returns how many rows got one.

        The others forget that a row was deleted once all of them have applied the delete (drop_tombstones()), and
        no stamp of what they have forgotten is greater than ``floor`` (the time and counter of the greatest clock
        they have written to the bucket; None if they have written none), and each is of before the time
        ``before_ms``: they only forget deletes that are older than keep_changes_s (None: of any time). A row state
        here that is no later than the one and from before the other, and that the pull has not given this
        replica, would be taken by those that have forgotten and refused by those that have not. So it becomes a
        write of now, which all take: a row that only this database has is added to the others, also if they once
        deleted it.

        A local change from up to then that is not its row's state (any more) is never pushed (``unsent``): where
        the delete that beat it is forgotten, it would be taken for a new row.
        """
        touched = 0
        aged = before_ms is not None
        with self.db.write() as tx:
            if floor is not None:
                limits = (*floor, before_ms) if aged else floor
                tx.execute(ADVANCE, floor)
                for table in self.tables.values():
                    unknown = tx.execute(
                        f"SELECT r.key, r.deleted, {stamp_columns('r')} FROM dsqlite_row AS r WHERE r.tbl = ?1 AND {_forgettable('r', 2, aged)} "
                        "AND NOT EXISTS (SELECT 1 FROM dsqlite_seen AS s WHERE s.tbl = r.tbl AND s.key = r.key)",
                        (table.name, *limits),
                    ).fetchall()
                    for key, deleted, *stamp in unknown:
                        self._write_again(tx, table, str(key), bool(deleted), Stamp(*stamp))
                    touched += len(unknown)
                tx.execute(
                    "UPDATE dsqlite_change AS c SET unsent = 1 WHERE c.origin = 'local' AND c.seq > (SELECT pushed_seq FROM dsqlite_state) "
                    f"AND {_forgettable('c', 1, aged)} AND NOT {_CURRENT}",
                    limits,
                )
            tx.execute("DELETE FROM dsqlite_seen")
            _set_state(tx, pulled_at=started)
        return touched

    @staticmethod
    def _write_again(tx: Transaction, table: Table, key: str, deleted: bool, stamp: Stamp) -> None:
        """
        Record the state of a row, which it has had since ``stamp``, as a local write of now: the same put with the
        same row image, or the same delete, with a new stamp, which becomes the row's.
        """
        before = tx.execute(f"SELECT c.seq FROM dsqlite_change AS c WHERE c.tbl = ? AND c.key = ? AND {_HAS_STAMP}", (table.name, key, *astuple(stamp))).fetchone()
        tx.execute(TICK)
        recorded = tx.execute(
            f"INSERT INTO dsqlite_change ({CHANGE_COLUMNS}) SELECT ?, ?, ?, {STAMP_COLUMNS}, 'local' FROM dsqlite_state",
            (table.name, key, "delete" if deleted else "put"),
        )
        if not deleted:
            tx.execute(f"INSERT INTO {table.image_columns} SELECT ?, {table.column_list()} FROM {table.shadow} WHERE {SEQ} = ?", (recorded.lastrowid, before[0]))
        tx.execute(f"UPDATE dsqlite_row SET ({STAMP_COLUMNS}) = (SELECT {STAMP_COLUMNS} FROM dsqlite_state) WHERE tbl = ? AND key = ?", (table.name, key))

    def new_replica_id(self) -> str:
        """
        Give this database a new replica id, for a database file that was copied from another replica. Everything it
        has recorded locally is pushed again under the new id, which is harmless because applying is idempotent.
        """
        with self.db.write() as tx:
            # It is new to the bucket: it pulls everything again, which tells what the bucket has of its rows.
            tx.execute(
                "UPDATE dsqlite_state SET replica = lower(hex(randomblob(16))), registered = 0, pushed_seq = 0, pending_first = NULL, pending_last = NULL, "
                "pulled_at = NULL, snapshot_applied = NULL, acked_at = NULL"
            )
            tx.execute("DELETE FROM dsqlite_peer")
            tx.execute("DELETE FROM dsqlite_seen")
            self.replica = str(_state(tx, "replica")[0])
        return self.replica

    # what every replica has applied, and the deletes that can be forgotten

    def applied(self) -> Applied:
        """What this replica has applied, as of now (see Applied)."""
        tables = ", ".join("?" for _table in self.tables)
        with self.db.read() as tx:
            positions = _peer_positions(tx)
            # Its own position is the last change that it has pushed. One that it never sends is in no object, so
            # no other replica gets as far: counted, it would keep them all from forgetting a delete.
            own = tx.execute(
                f"SELECT MAX(c.seq) FROM dsqlite_change AS c WHERE {_SENT} AND c.tbl IN ({tables}) AND c.seq <= (SELECT pushed_seq FROM dsqlite_state)", tuple(self.tables)
            ).fetchone()[0]
            wall_ms, counter = _state(tx, "wall_ms", "counter")
            seq, unpushed = tx.execute(f"SELECT (SELECT MAX(seq) FROM dsqlite_change), {_UNPUSHED}").fetchone()
        if own:
            positions[self.replica] = int(own)
        return Applied(positions, (int(wall_ms), int(counter)), int(seq or 0), bool(unpushed))

    def drop_tombstones(self, seq: int, before_ms: int) -> int:
        """
        Forget that rows were deleted: those whose delete is in the local history up to ``seq`` and has a stamp of
        before the time ``before_ms``. The caller knows that every replica has applied them (see Sync._ack()). The
        deletes stay in the history. Returns how many were forgotten.
        """
        with self.db.write() as tx:
            dropped = tx.execute(
                "DELETE FROM dsqlite_row WHERE deleted = 1 AND wall_ms < ? AND EXISTS "
                f"(SELECT 1 FROM dsqlite_change AS c WHERE c.tbl = dsqlite_row.tbl AND c.key = dsqlite_row.key AND {same_stamp('c', 'dsqlite_row')} AND c.seq <= ?)",
                (before_ms, seq),
            )
            return int(dropped.rowcount)

    def acked_at(self) -> float | None:
        """When this replica last looked whether to write what it has applied to the bucket (time.time()), if it has."""
        return _or_none(self._get("acked_at")[0], float)

    def set_acked(self, at: float) -> None:
        """Record that this replica has looked whether to write what it has applied to the bucket."""
        self._set(acked_at=at)

    # snapshot

    @contextmanager
    def snapshot(self) -> Iterator[tuple[Iterator[Change], dict[str, int]]]:
        """
        A consistent view of every synced row's current state (including tombstones), with the position in each
        replica's changes that the view includes (this replica's own being what it has pushed). A replica that has
        pushed nothing has no position: it is not registered in the bucket, so it is nobody's peer yet.

        The changes are read from the database as they are asked for, in seq order, so a database that does not fit
        in memory can be uploaded. That is why this is a context: they are one read transaction, which ends with it.
        """
        with self.db.read() as tx:
            positions = _peer_positions(tx)
            pushed = int(_state(tx, "pushed_seq")[0])
            if pushed:
                positions[self.replica] = pushed
            streams = [self._stream(tx, table, _CURRENT) for table in self.tables.values()]
            yield (change for _seq, change in heapq.merge(*streams, key=lambda item: item[0])), positions

    def objects_since_snapshot(self) -> int:
        """How many change objects this replica has pushed or pulled since it last uploaded a snapshot, in any process."""
        return int(self._get("objects_since_snapshot")[0])

    def snapshot_seen(self) -> str | None:
        """The key of the newest snapshot in the bucket that this replica knows of, if it knows of one."""
        return _or_none(self._get("snapshot_seen")[0], str)

    def snapshot_uploaded(self, key: str) -> None:
        """The bucket has the snapshot ``key``, uploaded by this replica or by another: start counting change objects towards the next one again."""
        self._set(objects_since_snapshot=0, snapshot_seen=key)

    # check

    def check(self) -> LocalCheck:
        """
        Check the database against itself: SQLite's own integrity check, the triggers, and each synced table against
        what is recorded of it (see Table.check_sql()). It reads the whole of the synced tables and of the history,
        in one read transaction, and changes nothing.
        """
        issues: list[CheckIssue] = []
        with self.db.read() as tx:
            faults = [str(row[0]) for row in tx.execute("PRAGMA integrity_check").fetchall()]
            if faults != ["ok"]:
                issues.append(CheckIssue("local", f"SQLite's integrity check of the database file: {'; '.join(faults[:5])}", count=len(faults)))
            triggers = {name: sql for name, _table_name, sql in own_triggers(tx)}
            rows = sum(self._check_table(tx, table, triggers, issues) for table in self.tables.values())
            pushed_seq, registered = _state(tx, "pushed_seq", "registered")
            recorded = tx.execute(f"SELECT tbl, key, {STAMP_COLUMNS}, deleted FROM dsqlite_row").fetchall()
            remote = tx.execute(f"SELECT tbl, key, {STAMP_COLUMNS} FROM dsqlite_change WHERE origin = 'remote'").fetchall()
            return LocalCheck(
                issues=issues,
                rows=rows,
                registered=bool(registered),
                positions=_peer_positions(tx),
                stamps={(str(row[0]), str(row[1])): Stamp(row[2], row[3], row[4]) for row in recorded},
                pushed=self._read(tx, f"{_SENT} AND c.seq <= ?", (pushed_seq,)),
                unpushed=self._read(tx, f"{_SENT} AND c.seq > ?", (pushed_seq,)),
                remote={(str(row[0]), str(row[1]), Stamp(row[2], row[3], row[4])) for row in remote if row[0] in self.tables},
                live={(str(row[0]), str(row[1])) for row in recorded if not row[5]},
            )

    @staticmethod
    def _check_table(tx: Transaction, table: Table, triggers: dict[str, str], issues: list[CheckIssue]) -> int:
        """
        check(), for one synced table: its triggers against those that the database has (``triggers``, by name),
        and its rows against what is recorded of them. Adds what it finds to ``issues``, and returns the number of
        rows of the table.
        """
        if any(triggers.get(name) != sql for name, sql in table.triggers().items()):
            issues.append(
                CheckIssue("local", f'the change-capture triggers of table "{table.name}" are not there or not as they should be: its writes are not recorded until a Sync is created again')
            )
        for message, select in table.check_sql():
            keys = [str(row[0]) for row in tx.execute(select).fetchall() if row[0] is not None]
            if keys:
                issues.append(row_issue("local", message, table.name, keys))
        return int(tx.execute(f"SELECT COUNT(*) FROM {table.quoted}").fetchone()[0])
