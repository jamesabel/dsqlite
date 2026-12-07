"""
SQL text generation: dsqlite's own schema, row keys, and the change-capture triggers.

Change capture is pure SQL, with no user-defined functions, so a write made through any connection to the database
file is captured.

A row is identified across replicas by its key: the primary key values as text, each value a type letter followed
by its content (``i`` and decimal digits for an integer, ``t`` and the hex of its UTF-8 for text, ``b`` and hex for
a blob, ``n`` for NULL), joined by commas. It is built only from integer-to-text conversion and hex(), which give the
same text in every SQLite version. A REAL has no such form, so REAL primary key values are not supported.

The row image of each write is kept as native values in a shadow table per synced table (``dsqlite_image_<table>``),
so every value, a REAL included, is recorded exactly.

A row that SQLite deletes to make room for another (INSERT OR REPLACE, UPDATE OR REPLACE and REPLACE, when the new
row has the unique values of a different row) fires no delete trigger. Those deletes are captured by a pair of
triggers per table that has unique indexes besides its primary key: before the write, the rows it would replace are
noted in ``dsqlite_replaced``; after it, which is only reached if the write happened, they are recorded as deleted.
A unique index that is partial or on an expression can not be covered so, and a table that has one is refused.
"""

import sqlite3
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any

from msqlite import Transaction

from ._types import REAL_KEY, DSQLiteError, TableError

PREFIX = "dsqlite_"  # of every table and trigger that is dsqlite's own
SEQ = "dsqlite_seq"  # the shadow table's key column

# The columns of a stamp, as they are named in dsqlite_state, dsqlite_change and dsqlite_row.
STAMP = ("wall_ms", "counter", "replica")
STAMP_COLUMNS = ", ".join(STAMP)
CHANGE_COLUMNS = f"tbl, key, op, {STAMP_COLUMNS}, origin"  # of dsqlite_change, without its seq
ROW_COLUMNS = f"tbl, key, {STAMP_COLUMNS}, deleted"  # of dsqlite_row

# One step per schema version, applied by msqlite's Database.migrate(name="dsqlite").
MIGRATIONS: list[tuple[int, str]] = [
    (
        1,
        """
        CREATE TABLE dsqlite_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            replica TEXT NOT NULL,                 -- this replica's id
            applying INTEGER NOT NULL DEFAULT 0,   -- 1 only inside a transaction that applies remote changes
            wall_ms INTEGER NOT NULL DEFAULT 0,    -- hybrid logical clock
            counter INTEGER NOT NULL DEFAULT 0,
            pushed_seq INTEGER NOT NULL DEFAULT 0, -- every local change up to this seq is in the bucket
            pending_first INTEGER,                 -- seq range of a push that has started and not finished
            pending_last INTEGER,
            registered INTEGER NOT NULL DEFAULT 0,   -- 1 once this replica's id is recorded in the bucket
            bootstrapped INTEGER NOT NULL DEFAULT 0  -- 1 once the first pull has looked for a snapshot to start from
        );
        INSERT INTO dsqlite_state (id, replica) VALUES (1, lower(hex(randomblob(16))));

        -- Every write of every synced row, local and remote: the push queue and the history.
        -- The row image of a put is in the table's shadow table, under the same seq.
        CREATE TABLE dsqlite_change (
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            tbl TEXT NOT NULL,
            key TEXT NOT NULL,
            op TEXT NOT NULL CHECK (op IN ('put', 'delete')),
            wall_ms INTEGER NOT NULL,
            counter INTEGER NOT NULL,
            replica TEXT NOT NULL,
            origin TEXT NOT NULL CHECK (origin IN ('local', 'remote'))
        );
        CREATE UNIQUE INDEX dsqlite_change_key ON dsqlite_change (tbl, key, wall_ms, counter, replica);

        -- The winning stamp of each row, including deleted rows (tombstones).
        CREATE TABLE dsqlite_row (
            tbl TEXT NOT NULL,
            key TEXT NOT NULL,
            wall_ms INTEGER NOT NULL,
            counter INTEGER NOT NULL,
            replica TEXT NOT NULL,
            deleted INTEGER NOT NULL,
            PRIMARY KEY (tbl, key)
        ) WITHOUT ROWID;

        -- Per peer replica, how far its change objects have been applied.
        CREATE TABLE dsqlite_peer (
            replica TEXT PRIMARY KEY,
            last_seq INTEGER NOT NULL
        ) WITHOUT ROWID;
        """,
    ),
    (
        2,
        """
        -- Change objects pushed or pulled since this replica last uploaded a snapshot.
        ALTER TABLE dsqlite_state ADD COLUMN objects_since_snapshot INTEGER NOT NULL DEFAULT 0;

        -- The rows that the write in progress replaces, if it is a REPLACE: they fire no delete trigger.
        -- Filled before each write of a table with unique indexes, and emptied after it.
        CREATE TABLE dsqlite_replaced (
            tbl TEXT NOT NULL,
            key TEXT NOT NULL
        );
        """,
    ),
    (
        3,
        """
        -- The bucket and name that this state syncs with, once a Sync has been created.
        ALTER TABLE dsqlite_state ADD COLUMN target TEXT;
        -- The newest snapshot in the bucket that this replica knows of: the one it uploaded, or found when one was due.
        ALTER TABLE dsqlite_state ADD COLUMN snapshot_seen TEXT;
        """,
    ),
    (
        4,
        """
        -- The application's version of the schema of the synced tables that this state syncs under, once a Sync has
        -- been created. A database that synced before there were versions synced under version 1.
        ALTER TABLE dsqlite_state ADD COLUMN schema_version INTEGER;
        UPDATE dsqlite_state SET schema_version = 1 WHERE registered = 1 OR bootstrapped = 1;
        """,
    ),
    (
        5,
        """
        -- When the last pull that left nothing behind started (time.time()). A replica that has not pulled for long
        -- may lack change objects that have since been deleted from the bucket, and starts from a snapshot again.
        -- (`bootstrapped` is not used any more.) A replica that has never pulled everything has no time here: it
        -- is new to the bucket. One that synced before this was recorded is not new, and pulled long ago.
        ALTER TABLE dsqlite_state ADD COLUMN pulled_at REAL;
        UPDATE dsqlite_state SET pulled_at = 0 WHERE registered = 1 OR bootstrapped = 1;
        -- The snapshot that this replica last started from, which it need not read again.
        ALTER TABLE dsqlite_state ADD COLUMN snapshot_applied TEXT;
        -- When this replica last looked whether to write to the bucket what it has applied (time.time()).
        ALTER TABLE dsqlite_state ADD COLUMN acked_at REAL;
        -- 1 for a local change that is never pushed: one that was no longer its row's state when this replica, new
        -- to the bucket, had pulled for the first time, and that a replica which has forgotten a delete of the row
        -- would take for a new row (see Local.reconcile()). It stays in the history.
        ALTER TABLE dsqlite_change ADD COLUMN unsent INTEGER NOT NULL DEFAULT 0;
        -- Scratch. The rows that the bucket has given a replica that is new to it, until its first pull is done:
        -- what it has of the others is what the bucket does not know.
        CREATE TABLE dsqlite_seen (
            tbl TEXT NOT NULL,
            key TEXT NOT NULL,
            PRIMARY KEY (tbl, key)
        ) WITHOUT ROWID;
        """,
    ),
]

# The time and counter of the stamp of a row that was there before dsqlite recorded its writes: less than any write's.
FOUND = "0, 0"

# Milliseconds since the Unix epoch. julianday() is used because unixepoch('subsec') needs SQLite 3.42.
NOW_MS = "CAST((julianday('now') - 2440587.5) * 86400000.0 AS INTEGER)"

# Advances the hybrid logical clock: the stamp never goes backwards, even if the wall clock does.
TICK = f"UPDATE dsqlite_state SET counter = CASE WHEN {NOW_MS} > wall_ms THEN 0 ELSE counter + 1 END, wall_ms = MAX(wall_ms, {NOW_MS})"

# Moves the hybrid logical clock up to a time and counter (the two parameters) if it is behind them: the next local
# write then gets a stamp greater than every stamp that has that time and counter or less.
ADVANCE = "UPDATE dsqlite_state SET wall_ms = ?1, counter = ?2 WHERE (wall_ms, counter) < (?1, ?2)"


def quote_identifier(name: str) -> str:
    """A table, column or trigger name as SQL."""
    return '"' + name.replace('"', '""') + '"'


def quote_literal(text: str) -> str:
    """Text as an SQL string literal."""
    return "'" + text.replace("'", "''") + "'"


def stamp_columns(alias: str) -> str:
    """The stamp columns of a table alias, as a column list."""
    return ", ".join(f"{alias}.{column}" for column in STAMP)


def same_stamp(a: str, b: str) -> str:
    """The condition that the rows of two table aliases have the same stamp."""
    return " AND ".join(f"{a}.{column} = {b}.{column}" for column in STAMP)


def _key_part(expression: str, real: str) -> str:
    """SQL for the key text of one primary key value (see the module docstring); ``real`` is the SQL for a REAL value."""
    x = expression
    return f"CASE typeof({x}) WHEN 'integer' THEN 'i' || {x} WHEN 'text' THEN 't' || hex({x}) WHEN 'blob' THEN 'b' || hex({x}) WHEN 'null' THEN 'n' ELSE {real} END"


@dataclass(frozen=True)
class Table:
    """
    A synced table: its columns in declaration order, its primary key columns in key order, and its unique indexes
    besides the primary key, each as its (column, collation) pairs.
    """

    name: str
    columns: tuple[str, ...]
    pk: tuple[str, ...]
    unique: tuple[tuple[tuple[str, str], ...], ...] = ()

    @property
    def quoted(self) -> str:
        """The table's name as an SQL identifier."""
        return quote_identifier(self.name)

    @property
    def literal(self) -> str:
        """The table's name as an SQL string literal, which is how dsqlite's own tables refer to it (column ``tbl``)."""
        return quote_literal(self.name)

    @property
    def shadow_name(self) -> str:
        """The name of the table that holds this table's row images."""
        return f"{PREFIX}image_{self.name}"

    @property
    def shadow(self) -> str:
        """The name of the shadow table (see shadow_name) as an SQL identifier."""
        return quote_identifier(self.shadow_name)

    @property
    def placeholders(self) -> str:
        """One positional parameter per column."""
        return ", ".join("?" for _column in self.columns)

    @property
    def image_columns(self) -> str:
        """The shadow table with its columns, as an INSERT names them: the change's seq, then the table's columns."""
        return f"{self.shadow} ({SEQ}, {self.column_list()})"

    def no_image(self, change: str = "c") -> str:
        """The condition that a row of dsqlite_change (by its alias) has no row image."""
        return f"NOT EXISTS (SELECT 1 FROM {self.shadow} AS i WHERE i.{SEQ} = {change}.seq)"

    def column_list(self, row: str = "") -> str:
        """The quoted column names, each prefixed with ``row`` and a dot if given."""
        return ", ".join((f"{row}." if row else "") + quote_identifier(c) for c in self.columns)

    def key_expression(self, row: str, real: str = "NULL") -> str:
        """
        SQL for the key of ``row`` (NEW, OLD or a table alias). ``real`` is the SQL evaluated for a REAL primary key
        value: a trigger raises there, and elsewhere such rows are refused before the SQL runs.
        """
        return " || ',' || ".join(f"({_key_part(f'{row}.{quote_identifier(c)}', real)})" for c in self.pk)

    def put_sql(self) -> str:
        """An upsert of a whole row, with one positional parameter per column in declaration order."""
        key = ", ".join(quote_identifier(c) for c in self.pk)
        others = [c for c in self.columns if c not in self.pk]
        action = "DO UPDATE SET " + ", ".join(f"{quote_identifier(c)} = excluded.{quote_identifier(c)}" for c in others) if others else "DO NOTHING"
        return f"INSERT INTO {self.quoted} ({self.column_list()}) VALUES ({self.placeholders}) ON CONFLICT ({key}) {action}"

    def delete_sql(self) -> str:
        """A delete of one row, with one positional parameter per primary key column in key order."""
        return f"DELETE FROM {self.quoted} WHERE " + " AND ".join(f"{quote_identifier(c)} IS ?" for c in self.pk)

    def image_sql(self) -> str:
        """An insert of a row image, with the change's seq and then one positional parameter per column."""
        return f"INSERT INTO {self.image_columns} VALUES (?, {self.placeholders})"

    def _log(self, row: str, op: str) -> str:
        """The trigger body that stamps and records one write of ``row``."""
        tbl = self.literal
        key = self.key_expression(row, real=f"RAISE(ABORT, 'dsqlite: {REAL_KEY}')")
        body = f"    {TICK};\n    INSERT INTO dsqlite_change ({CHANGE_COLUMNS})\n        SELECT {tbl}, {key}, '{op}', {STAMP_COLUMNS}, 'local' FROM dsqlite_state;\n"
        if op == "put":
            body += f"    INSERT INTO {self.image_columns} VALUES (last_insert_rowid(), {self.column_list(row)});\n"
        return body + (
            # Delete then insert, not INSERT OR REPLACE: inside a trigger the conflict policy of the application's
            # own statement (e.g. INSERT OR IGNORE) would override it.
            f"    DELETE FROM dsqlite_row WHERE tbl = {tbl} AND key = {key};\n"
            f"    INSERT INTO dsqlite_row ({ROW_COLUMNS})\n"
            f"        SELECT {tbl}, {key}, {STAMP_COLUMNS}, {int(op == 'delete')} FROM dsqlite_state;\n"
        )

    def replaced_select(self, *written: str) -> str:
        """
        A SELECT of the table name and key of the rows that a write would replace: those that have the unique values
        of the NEW row in one of the unique indexes. ``written`` are the rows (NEW, OLD) that are the written row
        itself, which is not replaced.

        It is one SELECT per unique index, each a search of that index, in a UNION (a row found through two indexes
        is one row). One SELECT with the indexes' conditions joined by OR would read the whole table.
        """
        key = self.key_expression("t")
        others = " AND ".join(f"{key} IS NOT {self.key_expression(row)}" for row in written)
        selects = []
        for index in self.unique:
            same = " AND ".join(f"t.{quote_identifier(column)} = NEW.{quote_identifier(column)} COLLATE {quote_identifier(collation)}" for column, collation in index)
            selects.append(f"SELECT {self.literal}, {key} FROM {self.quoted} AS t WHERE {same} AND {others}")
        return "\n        UNION ".join(selects)

    def _note_replaced(self, *written: str) -> str:
        """The trigger body that notes the rows a write would replace (see replaced_select())."""
        # Every row of every table notes its own: what an earlier write noted and did not use (INSERT OR IGNORE) goes.
        return f"    DELETE FROM dsqlite_replaced;\n    INSERT INTO dsqlite_replaced (tbl, key)\n        {self.replaced_select(*written)};\n"

    @staticmethod
    def _log_replaced() -> str:
        """
        The trigger body that records the noted rows as deleted. It runs after the write, so the write happened,
        and a row with the unique values of the written row can then only be gone.
        """
        recorded = "EXISTS (SELECT 1 FROM dsqlite_row AS r WHERE r.tbl = p.tbl AND r.key = p.key AND r.deleted = 0)"
        set_stamp = ", ".join(f"{column} = (SELECT {column} FROM dsqlite_state)" for column in STAMP)
        return (
            f"    {TICK};\n"
            f"    INSERT INTO dsqlite_change ({CHANGE_COLUMNS})\n"
            f"        SELECT p.tbl, p.key, 'delete', {stamp_columns('s')}, 'local' FROM dsqlite_replaced AS p, dsqlite_state AS s WHERE {recorded};\n"
            f"    UPDATE dsqlite_row SET deleted = 1, {set_stamp}\n"
            f"        WHERE deleted = 0 AND (tbl, key) IN (SELECT tbl, key FROM dsqlite_replaced);\n"
            f"    DELETE FROM dsqlite_replaced;\n"
        )

    def triggers(self) -> dict[str, str]:
        """The CREATE TRIGGER statement of each change-capture trigger, by trigger name."""
        local = "(SELECT applying FROM dsqlite_state) = 0"  # remote changes being applied are not local writes
        key_changed = f"{self.key_expression('OLD')} IS NOT {self.key_expression('NEW')}"
        definitions = {
            "insert": ("AFTER INSERT", local, self._log("NEW", "put")),
            "update": ("AFTER UPDATE", local, self._log("NEW", "put")),
            # An update that changes the primary key is also a delete of the old key.
            "rekey": ("AFTER UPDATE", f"{local} AND {key_changed}", self._log("OLD", "delete")),
            "delete": ("AFTER DELETE", local, self._log("OLD", "delete")),
        }
        if self.unique:
            # A REPLACE deletes the rows in its way without firing the delete trigger (see the module docstring).
            replaced = f"{local} AND EXISTS (SELECT 1 FROM dsqlite_replaced)"
            definitions |= {
                "replace_insert": ("BEFORE INSERT", local, self._note_replaced("NEW")),
                "replace_update": ("BEFORE UPDATE", local, self._note_replaced("NEW", "OLD")),
                "replaced_insert": ("AFTER INSERT", replaced, self._log_replaced()),
                "replaced_update": ("AFTER UPDATE", replaced, self._log_replaced()),
            }
        statements = {}
        for suffix, (event, when, body) in definitions.items():
            name = f"{PREFIX}{self.name}_{suffix}"
            statements[name] = f"CREATE TRIGGER {quote_identifier(name)} {event} ON {self.quoted}\nWHEN {when}\nBEGIN\n{body}END"
        return statements

    def baseline_sql(self) -> list[str]:
        """
        Statements that record what the triggers could not see: rows that exist but were never recorded (as puts) and
        recorded rows that no longer exist (as deletes). Run once whenever the triggers are (re)created.

        A row that was never recorded gets the least stamp there is (FOUND), not the current time: when it was
        written is not known, and it must not win over a write that another replica has synced. So a replica that
        joins rows it already has to a database that others have synced takes their state of those rows, and adds
        the rows that only it has. A delete is something this replica did, and gets the current time. So does a row
        that exists although it is recorded as deleted: this replica wrote it again, after the delete.
        """
        tbl = self.literal
        table = self.quoted
        key = self.key_expression("t")
        stamp = stamp_columns("s")
        found = f"{FOUND}, s.replica"  # the stamp of a row that was found
        is_found = f"c.wall_ms = 0 AND c.counter = 0 AND c.replica = s.replica AND {self.no_image()}"
        set_stamp = ", ".join(f"{column} = s.{column}" for column in STAMP)
        unrecorded = f"NOT EXISTS (SELECT 1 FROM dsqlite_row AS r WHERE r.tbl = {tbl} AND r.key = {key})"
        # NOT IN reads the table once for all rows. NOT EXISTS (... WHERE key = r.key) would read it once per row,
        # since no index has the key expression.
        missing = f"r.tbl = {tbl} AND r.deleted = 0 AND r.key NOT IN (SELECT {key} FROM {table} AS t)"
        rewritten = f"EXISTS (SELECT 1 FROM dsqlite_row AS r WHERE r.tbl = {tbl} AND r.key = {key} AND r.deleted = 1)"
        is_rewritten = f"c.op = 'put' AND {same_stamp('c', 's')} AND {self.no_image()}"
        return [
            TICK,  # one stamp for the whole baseline
            # rows that exist but were never recorded: a put, its row image, and the row's winning stamp
            f"INSERT INTO dsqlite_change ({CHANGE_COLUMNS}) SELECT {tbl}, {key}, 'put', {found}, 'local' FROM {table} AS t, dsqlite_state AS s WHERE {unrecorded}",
            f"INSERT INTO {self.image_columns} SELECT c.seq, {self.column_list('t')} FROM {table} AS t, dsqlite_state AS s JOIN dsqlite_change AS c ON c.tbl = {tbl} AND c.key = {key} AND {is_found}",
            f"INSERT INTO dsqlite_row ({ROW_COLUMNS}) SELECT {tbl}, {key}, {found}, 0 FROM {table} AS t, dsqlite_state AS s WHERE {unrecorded}",
            # rows that exist but are recorded as deleted: a put now, its row image, and the row's winning stamp
            f"INSERT INTO dsqlite_change ({CHANGE_COLUMNS}) SELECT {tbl}, {key}, 'put', {stamp}, 'local' FROM {table} AS t, dsqlite_state AS s WHERE {rewritten}",
            f"INSERT INTO {self.image_columns} SELECT c.seq, {self.column_list('t')} FROM {table} AS t, dsqlite_state AS s JOIN dsqlite_change AS c ON c.tbl = {tbl} AND c.key = {key} AND {is_rewritten}",
            f"UPDATE dsqlite_row AS r SET deleted = 0, {set_stamp} FROM dsqlite_state AS s WHERE r.tbl = {tbl} AND r.deleted = 1 AND r.key IN (SELECT {key} FROM {table} AS t)",
            # recorded rows that no longer exist: a delete, and the tombstone
            f"INSERT INTO dsqlite_change ({CHANGE_COLUMNS}) SELECT r.tbl, r.key, 'delete', {stamp}, 'local' FROM dsqlite_row AS r, dsqlite_state AS s WHERE {missing}",
            f"UPDATE dsqlite_row AS r SET deleted = 1, {set_stamp} FROM dsqlite_state AS s WHERE {missing}",
        ]

    def check_sql(self) -> list[tuple[str, str]]:
        """
        What must hold between the table and what dsqlite has recorded of it: for each, what is wrong where it does
        not, and a SELECT of the keys of the rows or writes where it does not.
        """
        tbl = self.literal
        table = self.quoted
        key = self.key_expression("t")
        current = f"JOIN dsqlite_change AS c ON c.tbl = r.tbl AND c.key = r.key AND {same_stamp('c', 'r')}"  # the write that is the row's state
        same = " AND ".join(f"t.{quote_identifier(c)} IS i.{quote_identifier(c)}" for c in self.columns)
        return [
            (
                "rows are in the table but not recorded, so they do not sync",
                f"SELECT {key} FROM {table} AS t WHERE NOT EXISTS (SELECT 1 FROM dsqlite_row AS r WHERE r.tbl = {tbl} AND r.key = {key} AND r.deleted = 0)",
            ),
            (
                "rows are recorded but not in the table",
                f"SELECT r.key FROM dsqlite_row AS r WHERE r.tbl = {tbl} AND r.deleted = 0 AND r.key NOT IN (SELECT {key} FROM {table} AS t)",
            ),
            (
                "rows differ from their recorded state",
                f"SELECT r.key FROM {table} AS t JOIN dsqlite_row AS r ON r.tbl = {tbl} AND r.key = {key} AND r.deleted = 0 {current} JOIN {self.shadow} AS i ON i.{SEQ} = c.seq WHERE NOT ({same})",
            ),
            (
                "the recorded state of rows is not in the history",
                f"SELECT r.key FROM dsqlite_row AS r WHERE r.tbl = {tbl} AND NOT EXISTS (SELECT 1 FROM dsqlite_change AS c WHERE c.tbl = r.tbl AND c.key = r.key AND {same_stamp('c', 'r')})",
            ),
            (
                "rows are recorded as deleted and their last write is not a delete, or the reverse",
                f"SELECT r.key FROM dsqlite_row AS r {current} WHERE r.tbl = {tbl} AND r.deleted != (c.op = 'delete')",
            ),
            (
                "writes in the history have no row image",
                f"SELECT c.key FROM dsqlite_change AS c WHERE c.tbl = {tbl} AND c.op = 'put' AND {self.no_image()}",
            ),
        ]


def _table_info(tx: Transaction, name: str) -> list[Sequence[Any]]:
    """The columns of a table, each as (cid, name, type, notnull, default, position in the primary key); none if there is no such table."""
    info: list[Sequence[Any]] = tx.execute(f"PRAGMA table_info({quote_identifier(name)})").fetchall()
    return info


def read_table(tx: Transaction, name: str) -> Table:
    """Read a table's columns and primary key from the database."""
    if name.startswith(PREFIX):
        raise TableError(f'"{name}" is one of dsqlite\'s own tables')
    info = _table_info(tx, name)
    if not info:
        raise TableError(f'table "{name}" does not exist')
    columns = tuple(str(row[1]) for row in info)
    pk = tuple(str(row[1]) for row in sorted((row for row in info if row[5]), key=lambda row: int(row[5])))
    if not pk:
        raise TableError(f'table "{name}" has no declared primary key, so its rows cannot be identified across replicas')
    if SEQ in columns:
        raise TableError(f'table "{name}" has a column named "{SEQ}", which dsqlite reserves')
    return Table(name, columns, pk, _unique_indexes(tx, name))


def table_schema(tx: Transaction, name: str) -> dict[str, object]:
    """
    The schema of a table as it is written to the bucket: ``columns``, each as its name, declared type, NOT NULL,
    default and position in the primary key, which is what replicas must have in common, and ``sql``, the table's
    CREATE TABLE statement, for a replica to make the table from.
    """
    info = _table_info(tx, name)
    sql = tx.execute("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)).fetchone()[0]
    return {"columns": [[str(row[1]), str(row[2]), int(row[3]), None if row[4] is None else str(row[4]), int(row[5])] for row in info], "sql": str(sql)}


def same_columns(a: dict[str, Any], b: dict[str, Any]) -> bool:
    """
    True if two schemas (each the table_schema() of its tables, by table name) have the same tables with the same
    columns, which is what replicas must have in common. The order that a table declares its columns in is not: rows
    are synced by column name.
    """

    def by_name(schema: dict[str, Any]) -> dict[str, list[Any]]:
        return {name: sorted(table["columns"], key=lambda column: str(column[0])) for name, table in schema.items()}

    return by_name(a) == by_name(b)


def _unique_indexes(tx: Transaction, name: str) -> tuple[tuple[tuple[str, str], ...], ...]:
    """
    The unique indexes of a table besides its primary key, each as its (column, collation) pairs. A unique index that
    is partial or on an expression is refused: which rows a write replaces through it can not be told from its
    columns, so a row that a REPLACE deletes through it would not be recorded as deleted.
    """
    indexes = []
    for row in tx.execute(f"PRAGMA index_list({quote_identifier(name)})").fetchall():  # (seq, name, unique, origin, partial)
        if row[2] and row[3] != "pk":
            keys = [key for key in tx.execute(f"PRAGMA index_xinfo({quote_identifier(row[1])})").fetchall() if key[5]]  # (seqno, cid, name, desc, collation, is a key column)
            if row[4] or any(key[2] is None for key in keys):
                kind = "partial" if row[4] else "on an expression"
                raise TableError(f'table "{name}" has a unique index that is {kind} ("{row[1]}"): a row replaced through it could not be recorded as deleted')
            indexes.append(tuple((str(key[2]), str(key[4])) for key in keys))
    return tuple(sorted(indexes))


def _drop_triggers(tx: Transaction, names: Iterable[str]) -> None:
    """Drop triggers, by name."""
    for name in names:
        tx.execute(f"DROP TRIGGER {quote_identifier(name)}")


def remove_all(tx: Transaction) -> None:
    """Remove everything dsqlite keeps in the database: its triggers, its tables, and the record of its schema version."""
    _drop_triggers(tx, (name for name, _table_name, _sql in own_triggers(tx)))
    tables = [str(row[0]) for row in tx.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()]
    for name in tables:
        if name.startswith(PREFIX):
            tx.execute(f"DROP TABLE {quote_identifier(name)}")
    if "msqlite_migrations" in tables:  # where msqlite keeps the version of named migrations
        tx.execute("DELETE FROM msqlite_migrations WHERE name = 'dsqlite'")


def own_triggers(tx: Transaction) -> list[tuple[str, str, str]]:
    """dsqlite's triggers in the database, as (trigger name, table name, CREATE TRIGGER statement)."""
    rows = tx.execute("SELECT name, tbl_name, sql FROM sqlite_master WHERE type = 'trigger'").fetchall()
    return [(str(row[0]), str(row[1]), str(row[2])) for row in rows if str(row[0]).startswith(PREFIX)]


def remove_unsynced(tx: Transaction, synced: Iterable[str]) -> None:
    """
    Remove dsqlite's triggers from the tables that are not synced (any more). What was recorded of them stays as
    history; what is written to them from now on is not recorded.
    """
    synced = set(synced)
    _drop_triggers(tx, (name for name, table_name, _sql in own_triggers(tx) if table_name not in synced))


def install(tx: Transaction, table: Table) -> bool:
    """
    Make the table's shadow table and change-capture triggers match its current columns and unique indexes. Returns
    True if the triggers were (re)created, in which case the baseline has also been recorded.
    """
    # Shadow columns have no declared type, so they store each value exactly as it is.
    tx.execute(f"CREATE TABLE IF NOT EXISTS {table.shadow} ({SEQ} INTEGER PRIMARY KEY)")
    present = {str(row[1]) for row in _table_info(tx, table.shadow_name)}
    for column in table.columns:
        if column not in present:
            tx.execute(f"ALTER TABLE {table.shadow} ADD COLUMN {quote_identifier(column)}")

    wanted = table.triggers()
    existing = {name: sql for name, table_name, sql in own_triggers(tx) if table_name == table.name}
    if existing == wanted:
        return False
    _drop_triggers(tx, existing)  # also those that are not wanted any more, e.g. after the table's last unique index was dropped
    for sql in wanted.values():
        tx.execute(sql)
    real = " OR ".join(f"typeof({quote_identifier(c)}) = 'real'" for c in table.pk)
    if tx.execute(f"SELECT EXISTS (SELECT 1 FROM {table.quoted} WHERE {real})").fetchone()[0]:
        raise TableError(f'table "{table.name}": {REAL_KEY}')
    for statement in table.baseline_sql():
        tx.execute(statement)
    return True


def check_database(tx: Transaction) -> None:
    """Refuse a database dsqlite cannot work in: UPDATE ... FROM (SQLite 3.33) is required, and keys assume text is stored as UTF-8."""
    if sqlite3.sqlite_version_info < (3, 33, 0):
        raise DSQLiteError(f"dsqlite needs SQLite 3.33 or later, this Python has {sqlite3.sqlite_version}")
    encoding = str(tx.execute("PRAGMA encoding").fetchone()[0])
    if encoding != "UTF-8":
        raise DSQLiteError(f"dsqlite needs a UTF-8 database, this one is {encoding}")
