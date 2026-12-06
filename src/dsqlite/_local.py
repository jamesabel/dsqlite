"""
The local half of dsqlite: change capture, history, and applying remote changes. Nothing here touches the network.

Rows are read by index, so the application's Database may use the default row factory or sqlite3.Row.
"""

from collections.abc import Sequence
from dataclasses import astuple
from typing import Any

from msqlite import Database, Transaction

from ._sql import (
    CHANGE_COLUMNS,
    MIGRATIONS,
    ROW_COLUMNS,
    SEQ,
    STAMP,
    STAMP_COLUMNS,
    Table,
    check_database,
    install,
    quote_identifier,
    read_table,
    remove_all,
    remove_unsynced,
    same_stamp,
    stamp_columns,
)
from ._types import Change, HistoryError, SchemaMismatchError, Stamp, TableError, TargetChangedError, key_of, values_of

# Conditions on dsqlite_change (alias c), for Local._read():
_CURRENT = f"EXISTS (SELECT 1 FROM dsqlite_row AS r WHERE r.tbl = c.tbl AND r.key = c.key AND {same_stamp('r', 'c')})"  # the change is the current state of its row
_HAS_STAMP = " AND ".join(f"c.{column} = ?" for column in STAMP)  # the change has the stamp given as parameters


def _replica(tx: Transaction) -> str:
    """This database's replica id."""
    return str(tx.execute("SELECT replica FROM dsqlite_state").fetchone()[0])


def _peer_positions(tx: Transaction) -> dict[str, int]:
    """Per peer replica, the last seq of its changes that has been applied here."""
    return {str(row[0]): int(row[1]) for row in tx.execute("SELECT replica, last_seq FROM dsqlite_peer").fetchall()}


START_OVER = "The schema of the synced tables is fixed for a database in a bucket: after a schema change, start over (dsqlite.start_over())."


def start_over(db: Database) -> None:
    """
    Remove everything dsqlite keeps in a database: its triggers and its tables, with the history and the replica id.
    The application's tables and their rows are not touched. No Sync of the database may be in use.

    The next Sync created on the database starts from scratch, as on a database dsqlite has never seen: a new
    replica, whose existing rows are recorded as written at that moment. This is how an application changes the
    schema of its synced tables, or moves a database to another bucket or name: it starts over under a name that
    nothing has synced under yet, on every computer. dsqlite takes no other part in a migration.
    """
    with db.write() as tx:
        remove_all(tx)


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
    """

    def __init__(self, db: Database, tables: Sequence[str], target: str | None = None) -> None:
        if not tables:
            raise TableError("no tables to sync")
        self.db = db
        db.migrate(MIGRATIONS, name="dsqlite")
        with db.write() as tx:
            check_database(tx)
            if target is not None:
                recorded = tx.execute("SELECT target FROM dsqlite_state").fetchone()[0]
                if recorded is not None and recorded != target:
                    raise TargetChangedError(f"this database has synced with {recorded}: to sync it with {target}, start over (dsqlite.start_over())")
                tx.execute("UPDATE dsqlite_state SET target = ?", (target,))
            self.tables = {name: read_table(tx, name) for name in tables}
            for table in self.tables.values():
                install(tx, table)
            remove_unsynced(tx, self.tables)
            self.replica = _replica(tx)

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

    def _read(self, tx: Transaction, where: str, parameters: tuple[Any, ...] = (), tables: Sequence[Table] | None = None) -> list[Change]:
        """
        The recorded changes that match a condition on dsqlite_change (alias c), with their row images, in seq order.
        ``tables`` limits them to those tables; the default is every synced table.
        """
        found: list[tuple[int, Change]] = []
        for table in self.tables.values() if tables is None else tables:
            rows = tx.execute(
                f"SELECT c.seq, c.key, c.op, {stamp_columns('c')}, c.origin, {table.column_list('i')} "
                f"FROM dsqlite_change AS c LEFT JOIN {table.shadow} AS i ON i.{SEQ} = c.seq WHERE c.tbl = ? AND {where}",
                (table.name, *parameters),
            ).fetchall()
            for row in rows:
                image = dict(zip(table.columns, row[7:], strict=True)) if row[2] == "put" else None
                found.append((row[0], Change(table=table.name, key=row[1], op=row[2], stamp=Stamp(row[3], row[4], row[5]), row=image, origin=row[6])))
        return [change for _seq, change in sorted(found, key=lambda item: item[0])]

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
            raise SchemaMismatchError(f'table "{table.name}" has columns {sorted(table.columns)} here, the change has {sorted(change.row)}. {START_OVER}')

    def _write(self, tx: Transaction, table: Table, change: Change) -> None:
        """Put or delete the change's row in its table."""
        if change.row is None:
            tx.execute(table.delete_sql(), values_of(change.key))
        else:
            self._check(table, change)
            tx.execute(table.put_sql(), tuple(change.row[column] for column in table.columns))

    # push

    def start_push(self) -> tuple[int, int] | None:
        """
        The seq range of local changes to push next, or None if there are none. The range is recorded before it is
        returned, so a push interrupted by a crash is repeated with exactly the same range.
        """
        with self.db.write() as tx:
            pushed_seq, pending_first, pending_last = tx.execute("SELECT pushed_seq, pending_first, pending_last FROM dsqlite_state").fetchone()
            if pending_first is not None:
                return int(pending_first), int(pending_last)
            first, last = tx.execute("SELECT MIN(seq), MAX(seq) FROM dsqlite_change WHERE origin = 'local' AND seq > ?", (pushed_seq,)).fetchone()
            if first is None:
                return None
            tx.execute("UPDATE dsqlite_state SET pending_first = ?, pending_last = ?", (first, last))
            return int(first), int(last)

    def local_changes(self, first: int, last: int) -> list[Change]:
        """The local changes in a seq range, in order. Writers are serialized, so a committed range holds only whole transactions."""
        with self.db.read() as tx:
            return self._read(tx, "c.origin = 'local' AND c.seq BETWEEN ? AND ?", (first, last))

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

    # pull

    def peer_positions(self) -> dict[str, int]:
        """Per peer replica, the last seq of its changes that has been applied here."""
        with self.db.read() as tx:
            return _peer_positions(tx)

    def apply(self, changes: Sequence[Change], positions: dict[str, int], objects: int = 0) -> tuple[int, int]:
        """
        Apply remote changes in one transaction and advance the peer positions with them. A change is written to its
        table only if its stamp is greater than the row's current one; every change is recorded in the history.
        ``objects`` is how many change objects the changes are, which count towards the next snapshot.
        Returns (changes that won, changes that were superseded).

        Raises SchemaMismatchError if a change does not fit the local schema, and sqlite3.IntegrityError if writing
        one violates a constraint of the local database. Either leaves the database untouched.
        """
        applied = superseded = 0
        with self.db.write() as tx:
            tx.execute("UPDATE dsqlite_state SET applying = 1")  # rolled back with everything else if this fails
            newest = Stamp(0, 0, "")
            for change in changes:
                if change.table not in self.tables:
                    raise SchemaMismatchError(f'table "{change.table}" is not synced here. {START_OVER}')
                table = self.tables[change.table]
                self._check(table, change)
                stamp = change.stamp
                newest = max(newest, stamp)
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
            # The next local write must get a stamp greater than everything seen.
            tx.execute("UPDATE dsqlite_state SET wall_ms = ?1, counter = ?2 WHERE (wall_ms, counter) < (?1, ?2)", (newest.wall_ms, newest.counter))
            for replica, last_seq in positions.items():
                tx.execute("INSERT INTO dsqlite_peer (replica, last_seq) VALUES (?1, ?2) ON CONFLICT (replica) DO UPDATE SET last_seq = MAX(last_seq, ?2)", (replica, last_seq))
            tx.execute("UPDATE dsqlite_state SET applying = 0, objects_since_snapshot = objects_since_snapshot + ?", (objects,))
        return applied, superseded

    # bookkeeping

    def has_unpushed(self) -> bool:
        """True if there are local changes that no push has started for."""
        with self.db.read() as tx:
            return bool(tx.execute("SELECT EXISTS (SELECT 1 FROM dsqlite_change WHERE origin = 'local' AND seq > (SELECT pushed_seq FROM dsqlite_state))").fetchone()[0])

    def flag(self, name: str) -> bool:
        """The ``registered`` or ``bootstrapped`` flag."""
        with self.db.read() as tx:
            return bool(tx.execute(f"SELECT {quote_identifier(name)} FROM dsqlite_state").fetchone()[0])

    def set_flag(self, name: str) -> None:
        """Set the ``registered`` or ``bootstrapped`` flag, which then stays set."""
        with self.db.write() as tx:
            tx.execute(f"UPDATE dsqlite_state SET {quote_identifier(name)} = 1")

    def new_replica_id(self) -> str:
        """
        Give this database a new replica id, for a database file that was copied from another replica. Everything it
        has recorded locally is pushed again under the new id, which is harmless because applying is idempotent.
        """
        with self.db.write() as tx:
            tx.execute("UPDATE dsqlite_state SET replica = lower(hex(randomblob(16))), registered = 0, pushed_seq = 0, pending_first = NULL, pending_last = NULL")
            self.replica = _replica(tx)
        return self.replica

    # snapshot

    def snapshot(self) -> tuple[list[Change], dict[str, int]]:
        """
        A consistent view of every synced row's current state (including tombstones), with the position in each
        replica's changes that the view includes (this replica's own being what it has pushed).
        """
        with self.db.read() as tx:
            changes = self._read(tx, _CURRENT)
            positions = _peer_positions(tx)
            positions[self.replica] = int(tx.execute("SELECT pushed_seq FROM dsqlite_state").fetchone()[0])
        return changes, positions

    def objects_since_snapshot(self) -> int:
        """How many change objects this replica has pushed or pulled since it last uploaded a snapshot, in any process."""
        with self.db.read() as tx:
            return int(tx.execute("SELECT objects_since_snapshot FROM dsqlite_state").fetchone()[0])

    def snapshot_seen(self) -> str | None:
        """The key of the newest snapshot in the bucket that this replica knows of, if it knows of one."""
        with self.db.read() as tx:
            seen = tx.execute("SELECT snapshot_seen FROM dsqlite_state").fetchone()[0]
        return None if seen is None else str(seen)

    def snapshot_uploaded(self, key: str) -> None:
        """The bucket has the snapshot ``key``, uploaded by this replica or by another: start counting change objects towards the next one again."""
        with self.db.write() as tx:
            tx.execute("UPDATE dsqlite_state SET objects_since_snapshot = 0, snapshot_seen = ?", (key,))
