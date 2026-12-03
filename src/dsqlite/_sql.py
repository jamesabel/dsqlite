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
"""

import sqlite3
from dataclasses import dataclass

from msqlite import Transaction

from ._types import REAL_KEY, DSQLiteError, TableError

PREFIX = "dsqlite_"
SEQ = "dsqlite_seq"  # the shadow table's key column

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
]

# Milliseconds since the Unix epoch. julianday() is used because unixepoch('subsec') needs SQLite 3.42.
NOW_MS = "CAST((julianday('now') - 2440587.5) * 86400000.0 AS INTEGER)"

# Advances the hybrid logical clock: the stamp never goes backwards, even if the wall clock does.
TICK = f"UPDATE dsqlite_state SET counter = CASE WHEN {NOW_MS} > wall_ms THEN 0 ELSE counter + 1 END, wall_ms = MAX(wall_ms, {NOW_MS})"


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def quote_literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _key_part(expression: str, real: str) -> str:
    x = expression
    return f"CASE typeof({x}) WHEN 'integer' THEN 'i' || {x} WHEN 'text' THEN 't' || hex({x}) WHEN 'blob' THEN 'b' || hex({x}) WHEN 'null' THEN 'n' ELSE {real} END"


@dataclass(frozen=True)
class Table:
    """A synced table: its columns in declaration order and its primary key columns in key order."""

    name: str
    columns: tuple[str, ...]
    pk: tuple[str, ...]

    @property
    def shadow(self) -> str:
        """The (quoted) name of the table that holds this table's row images."""
        return quote_identifier(f"{PREFIX}image_{self.name}")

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
        placeholders = ", ".join("?" for _column in self.columns)
        key = ", ".join(quote_identifier(c) for c in self.pk)
        others = [c for c in self.columns if c not in self.pk]
        action = "DO UPDATE SET " + ", ".join(f"{quote_identifier(c)} = excluded.{quote_identifier(c)}" for c in others) if others else "DO NOTHING"
        return f"INSERT INTO {quote_identifier(self.name)} ({self.column_list()}) VALUES ({placeholders}) ON CONFLICT ({key}) {action}"

    def delete_sql(self) -> str:
        """A delete of one row, with one positional parameter per primary key column in key order."""
        return f"DELETE FROM {quote_identifier(self.name)} WHERE " + " AND ".join(f"{quote_identifier(c)} IS ?" for c in self.pk)

    def image_sql(self) -> str:
        """An insert of a row image, with the change's seq and then one positional parameter per column."""
        return f"INSERT INTO {self.shadow} ({SEQ}, {self.column_list()}) VALUES (?, {', '.join('?' for _column in self.columns)})"

    def _log(self, row: str, op: str) -> str:
        """The trigger body that stamps and records one write of ``row``."""
        tbl = quote_literal(self.name)
        key = self.key_expression(row, real=f"RAISE(ABORT, 'dsqlite: {REAL_KEY}')")
        body = (
            f"    {TICK};\n"
            f"    INSERT INTO dsqlite_change (tbl, key, op, wall_ms, counter, replica, origin)\n"
            f"        SELECT {tbl}, {key}, '{op}', wall_ms, counter, replica, 'local' FROM dsqlite_state;\n"
        )
        if op == "put":
            body += f"    INSERT INTO {self.shadow} ({SEQ}, {self.column_list()}) VALUES (last_insert_rowid(), {self.column_list(row)});\n"
        return body + (
            # Delete then insert, not INSERT OR REPLACE: inside a trigger the conflict policy of the application's
            # own statement (e.g. INSERT OR IGNORE) would override it.
            f"    DELETE FROM dsqlite_row WHERE tbl = {tbl} AND key = {key};\n"
            f"    INSERT INTO dsqlite_row (tbl, key, wall_ms, counter, replica, deleted)\n"
            f"        SELECT {tbl}, {key}, wall_ms, counter, replica, {int(op == 'delete')} FROM dsqlite_state;\n"
        )

    def triggers(self) -> dict[str, str]:
        """The CREATE TRIGGER statement of each change-capture trigger, by trigger name."""
        table = quote_identifier(self.name)
        local = "(SELECT applying FROM dsqlite_state) = 0"  # remote changes being applied are not local writes
        key_changed = f"{self.key_expression('OLD')} IS NOT {self.key_expression('NEW')}"
        definitions = {
            "insert": ("AFTER INSERT", local, self._log("NEW", "put")),
            "update": ("AFTER UPDATE", local, self._log("NEW", "put")),
            # An update that changes the primary key is also a delete of the old key.
            "rekey": ("AFTER UPDATE", f"{local} AND {key_changed}", self._log("OLD", "delete")),
            "delete": ("AFTER DELETE", local, self._log("OLD", "delete")),
        }
        statements = {}
        for suffix, (event, when, body) in definitions.items():
            name = f"{PREFIX}{self.name}_{suffix}"
            statements[name] = f"CREATE TRIGGER {quote_identifier(name)} {event} ON {table}\nWHEN {when}\nBEGIN\n{body}END"
        return statements

    def baseline_sql(self) -> list[str]:
        """
        Statements that record what the triggers could not see: rows that exist but were never recorded (as puts) and
        recorded rows that no longer exist (as deletes). Run once whenever the triggers are (re)created.
        """
        tbl = quote_literal(self.name)
        table = quote_identifier(self.name)
        key = self.key_expression("t")
        unrecorded = f"NOT EXISTS (SELECT 1 FROM dsqlite_row AS r WHERE r.tbl = {tbl} AND r.key = {key})"
        missing = f"r.tbl = {tbl} AND r.deleted = 0 AND NOT EXISTS (SELECT 1 FROM {table} AS t WHERE {key} = r.key)"
        this_stamp = "c.wall_ms = s.wall_ms AND c.counter = s.counter AND c.replica = s.replica"
        return [
            TICK,
            f"INSERT INTO dsqlite_change (tbl, key, op, wall_ms, counter, replica, origin) SELECT {tbl}, {key}, 'put', s.wall_ms, s.counter, s.replica, 'local' FROM {table} AS t, dsqlite_state AS s WHERE {unrecorded}",
            f"INSERT INTO {self.shadow} ({SEQ}, {self.column_list()}) SELECT c.seq, {self.column_list('t')} FROM {table} AS t, dsqlite_state AS s JOIN dsqlite_change AS c ON c.tbl = {tbl} AND c.key = {key} AND {this_stamp}",
            f"INSERT INTO dsqlite_row (tbl, key, wall_ms, counter, replica, deleted) SELECT {tbl}, {key}, s.wall_ms, s.counter, s.replica, 0 FROM {table} AS t, dsqlite_state AS s WHERE {unrecorded}",
            f"INSERT INTO dsqlite_change (tbl, key, op, wall_ms, counter, replica, origin) SELECT r.tbl, r.key, 'delete', s.wall_ms, s.counter, s.replica, 'local' FROM dsqlite_row AS r, dsqlite_state AS s WHERE {missing}",
            f"UPDATE dsqlite_row AS r SET deleted = 1, wall_ms = s.wall_ms, counter = s.counter, replica = s.replica FROM dsqlite_state AS s WHERE {missing}",
        ]


def read_table(tx: Transaction, name: str) -> Table:
    """Read a table's columns and primary key from the database."""
    if name.startswith(PREFIX):
        raise TableError(f'"{name}" is one of dsqlite\'s own tables')
    info = tx.execute(f"PRAGMA table_info({quote_identifier(name)})").fetchall()  # (cid, name, type, notnull, default, pk position)
    if not info:
        raise TableError(f'table "{name}" does not exist')
    columns = tuple(str(row[1]) for row in info)
    pk = tuple(str(row[1]) for row in sorted((row for row in info if row[5]), key=lambda row: int(row[5])))
    if not pk:
        raise TableError(f'table "{name}" has no declared primary key, so its rows cannot be identified across replicas')
    if SEQ in columns:
        raise TableError(f'table "{name}" has a column named "{SEQ}", which dsqlite reserves')
    return Table(name, columns, pk)


def install(tx: Transaction, table: Table) -> bool:
    """
    Make the table's shadow table and change-capture triggers match its current columns. Returns True if any trigger
    was created, in which case the baseline has also been recorded.
    """
    # Shadow columns have no declared type, so they store each value exactly as it is.
    tx.execute(f"CREATE TABLE IF NOT EXISTS {table.shadow} ({SEQ} INTEGER PRIMARY KEY)")
    present = {str(row[1]) for row in tx.execute(f"PRAGMA table_info({table.shadow})").fetchall()}
    for column in table.columns:
        if column not in present:
            tx.execute(f"ALTER TABLE {table.shadow} ADD COLUMN {quote_identifier(column)}")

    wanted = table.triggers()
    existing = {str(row[0]): str(row[1]) for row in tx.execute("SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ?", (table.name,)).fetchall()}
    if all(existing.get(name) == sql for name, sql in wanted.items()):
        return False
    for name, sql in wanted.items():
        tx.execute(f"DROP TRIGGER IF EXISTS {quote_identifier(name)}")
        tx.execute(sql)
    real = " OR ".join(f"typeof({quote_identifier(c)}) = 'real'" for c in table.pk)
    if tx.execute(f"SELECT EXISTS (SELECT 1 FROM {quote_identifier(table.name)} WHERE {real})").fetchone()[0]:
        raise TableError(f'table "{table.name}": {REAL_KEY}')
    for statement in table.baseline_sql():
        tx.execute(statement)
    return True


def check_database(tx: Transaction) -> None:
    """UPDATE ... FROM (SQLite 3.33) is required, and keys assume text is stored as UTF-8."""
    if sqlite3.sqlite_version_info < (3, 33, 0):
        raise DSQLiteError(f"dsqlite needs SQLite 3.33 or later, this Python has {sqlite3.sqlite_version}")
    encoding = str(tx.execute("PRAGMA encoding").fetchone()[0])
    if encoding != "UTF-8":
        raise DSQLiteError(f"dsqlite needs a UTF-8 database, this one is {encoding}")
