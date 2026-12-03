"""Value types and exceptions shared across dsqlite."""

from dataclasses import dataclass, field
from typing import Any, Literal

type Op = Literal["put", "delete"]
type Origin = Literal["local", "remote"]


@dataclass(frozen=True, order=True)
class Stamp:
    """
    The version of one row write. Stamps are totally ordered (wall clock, then counter, then replica id), and the
    greatest stamp of a row wins.
    """

    wall_ms: int
    counter: int
    replica: str


@dataclass(frozen=True)
class Change:
    """
    One recorded write of one row. ``row`` maps column names to values and is None for a delete. ``key`` identifies
    the row across replicas (see key_of()); ``pk`` is the same thing as primary key values.
    """

    table: str
    key: str
    op: Op
    stamp: Stamp
    row: dict[str, Any] | None
    origin: Origin = "remote"

    @property
    def pk(self) -> tuple[Any, ...]:
        return values_of(self.key)


@dataclass
class SyncResult:
    """What one sync cycle did."""

    pushed: int = 0  # local changes uploaded
    applied: int = 0  # remote changes that won and were written to the tables
    superseded: int = 0  # remote changes recorded in history only, because the local row was newer
    held: list[str] = field(default_factory=list)  # peer replica ids whose changes wait for a local schema change


class DSQLiteError(Exception):
    """Base class for dsqlite errors."""


class TableError(DSQLiteError):
    """A table cannot be synced (it does not exist, has no declared primary key, or is one of dsqlite's own)."""


class SchemaMismatchError(DSQLiteError):
    """A remote change names a table or column that this replica's schema does not have."""


class HistoryError(DSQLiteError):
    """A requested historical state does not exist."""


REAL_KEY = "a REAL primary key value cannot be synced"


def key_of(values: tuple[Any, ...]) -> str:
    """
    The key of primary key values: each value as a type letter followed by its content (``i`` and decimal digits for
    an integer, ``t`` and the hex of its UTF-8 for text, ``b`` and hex for a blob, ``n`` for NULL), joined by commas.
    """
    parts = []
    for value in values:
        if value is None:
            parts.append("n")
        elif isinstance(value, int):  # bool included, as SQLite stores it
            parts.append(f"i{int(value)}")
        elif isinstance(value, str):
            parts.append("t" + value.encode().hex().upper())
        elif isinstance(value, bytes):
            parts.append("b" + value.hex().upper())
        else:
            raise TableError(f"{REAL_KEY}: {value!r}" if isinstance(value, float) else f"not a primary key value: {value!r}")
    return ",".join(parts)


def values_of(key: str) -> tuple[Any, ...]:
    """The primary key values of a key."""
    values: list[Any] = []
    for part in key.split(","):
        letter, content = part[0], part[1:]
        if letter == "n":
            values.append(None)
        elif letter == "i":
            values.append(int(content))
        elif letter == "t":
            values.append(bytes.fromhex(content).decode())
        else:
            values.append(bytes.fromhex(content))
    return tuple(values)
