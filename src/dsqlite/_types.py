"""
Value types and exceptions shared across dsqlite, and the two functions that turn primary key values into a row key
and back. Everything that an application gets from dsqlite or catches is defined here.
"""

from dataclasses import astuple, dataclass, field
from typing import Any, Literal, Self

type Op = Literal["put", "delete"]
type Origin = Literal["local", "remote"]
# What made the background thread sync: its start (and once more when its notifications have started to arrive, for
# what the peers pushed until then), the poll interval passing, a peer's notification, a local change to push, or the
# application asking (Sync.wake()).
type Trigger = Literal["start", "poll", "notification", "local", "manual"]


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
        """The row's primary key values, in key order."""
        return values_of(self.key)


@dataclass
class SyncResult:
    """What one sync cycle did."""

    pushed: int = 0  # local changes uploaded
    applied: int = 0  # remote changes that won and were written to the tables
    superseded: int = 0  # remote changes recorded in history only, because the local row was newer
    # Peer replica ids (or "snapshot") whose changes wait, because applying them violates a constraint of the local
    # database. They are tried again at each sync, and applied once the local data allows it.
    held: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class SyncEvent:
    """One sync cycle of the background thread that reached the bucket, as given to a Sync's ``on_sync``."""

    when: float  # when the cycle ended (time.time())
    trigger: Trigger  # what made the background thread run it
    result: SyncResult  # what it did: nothing pushed, applied or superseded if it found no change


@dataclass(frozen=True)
class SyncStatus:
    """How the background syncing of a Sync is doing (Sync.status), for showing to a user."""

    running: bool = False  # the background thread is running
    syncing: bool = False  # it is in a sync cycle right now
    last_synced: float | None = None  # when its last cycle that reached the bucket ended (time.time()); None if none has
    last_trigger: Trigger | None = None  # what made it run that cycle; None if there has been none
    unpushed: bool = False  # there are local changes that have not been pushed yet
    # Why the last cycle was not completed. While running: AWS could not be reached or refused for now, and the next
    # cycle tries again. Not running: the fault that ended the thread (Sync.failure). None: nothing is wrong.
    problem: Exception | None = None
    # The replicas (or "snapshot") whose changes waited at the last sync that completed, by this Sync on any thread,
    # because applying them violates a constraint of the local database (SyncResult.held). None: nothing waits.
    held: tuple[str, ...] = ()


@dataclass(frozen=True)
class Usage:
    """
    What a Sync has used of S3 that AWS charges for, since it was created: requests, and the bytes of the objects
    read. It has no prices: AWS's differ by region and change. The notifications (SNS, SQS and DynamoDB) are not
    counted.

    A request that S3 refused is counted (AWS charges for it), one that got no answer (e.g. offline) is not.
    """

    uploads: int = 0  # objects written (PutObject requests)
    uploaded_bytes: int = 0  # their size, as sent (compressed)
    downloads: int = 0  # objects read (GetObject requests)
    downloaded_bytes: int = 0  # their size, as received: what data transfer out of AWS is charged for
    tier1_requests: int = 0  # requests AWS prices as "tier 1": the uploads, and the bucket listings
    tier2_requests: int = 0  # requests AWS prices as "tier 2": the downloads, and the checks of what was written

    def __add__(self, other: Self) -> Self:
        """The usage of both, e.g. of a Sync and the one that replaced it."""
        return type(self)(*(mine + theirs for mine, theirs in zip(astuple(self), astuple(other), strict=True)))


@dataclass(frozen=True)
class Stored:
    """What a database holds in its bucket, from every replica: what AWS charges storage for."""

    objects: int = 0  # the objects: schemas, registrations and retirements, change objects, snapshots with their parts, and acks
    size: int = 0  # their size in bytes, as stored (compressed)


@dataclass(frozen=True)
class Peer:
    """A replica of the database as the bucket knows it (Sync.peers()), e.g. for deciding which to retire."""

    replica: str  # its id
    retired: bool = False  # the application has retired it (Sync.retire())
    # When it last wrote to the bucket what it has applied (time.time() there); None if it has not. While a replica
    # that is not retired writes none, the others keep the record of every row deleted since its last.
    acked: float | None = None


@dataclass(frozen=True)
class GlobalSchema:
    """The schema of a database's synced tables as the bucket has it, which is the one every replica has (Sync.global_schema())."""

    version: int  # the application's number for it: the greatest in the bucket
    tables: dict[str, str]  # the CREATE TABLE statement of each synced table, as the replica that published it had it


@dataclass(frozen=True)
class CheckIssue:
    """One kind of inconsistency that Sync.check() found, with the rows or changes that have it."""

    where: Literal["local", "bucket"]  # which side is not as it should be: the local database, or the bucket
    message: str  # what is wrong
    table: str | None = None  # the synced table it is about, if it is about rows or changes of one
    count: int = 1  # how many rows or changes have it
    rows: tuple[tuple[Any, ...], ...] = ()  # the primary key values of the first few of them

    def __str__(self) -> str:
        """The issue as one line of text."""
        text = f"{self.where}: {self.message}"
        if self.table is not None:
            text += f' (table "{self.table}", {self.count}, e.g. {", ".join(repr(row[0] if len(row) == 1 else row) for row in self.rows)})'
        return text


@dataclass(frozen=True)
class CheckResult:
    """What Sync.check() found: the inconsistencies, and how much it looked at."""

    issues: tuple[CheckIssue, ...] = ()  # none if the local database and the bucket are consistent
    rows: int = 0  # the rows of the synced tables that were checked
    objects: int = 0  # the change objects of the bucket that were read
    changes: int = 0  # the changes in them that were compared with the local database
    unpushed: int = 0  # local changes that are not in the bucket yet, which is not an inconsistency: the next sync pushes them
    unpulled: int = 0  # change objects of other replicas that are not applied here yet, likewise: the next sync pulls them
    bucket: bool = True  # the bucket was compared, not only the local database checked

    @property
    def ok(self) -> bool:
        """True if no inconsistency was found."""
        return not self.issues


class DSQLiteError(Exception):
    """Base class for dsqlite errors."""


class TableError(DSQLiteError):
    """A table cannot be synced (it does not exist, has no declared primary key, or is one of dsqlite's own)."""


class SchemaMismatchError(DSQLiteError):
    """
    The synced tables of this database do not have the schema that the bucket has for the database, which is the
    one schema of all its replicas. An application that changes the schema gives it a greater ``schema_version``
    and starts over (see start_over()). Which mismatch it is, and so what there is to do, is the subclass.
    """


class NewerSchemaError(SchemaMismatchError):
    """
    The bucket has a newer version of the schema than this replica (``version``): another replica has changed the
    schema. This one changes its tables to it, starts over and syncs as that version.
    """

    def __init__(self, message: str, version: int) -> None:
        super().__init__(message)
        self.version = version  # the version that the bucket has


class UnpublishedSchemaError(SchemaMismatchError):
    """
    The bucket does not have this replica's version of the schema, and has what was synced under an earlier one. If
    the version is meant, Sync.change_schema() makes the change, which deletes that.
    """


class DifferentSchemaError(SchemaMismatchError):
    """The synced tables or their columns are not those that the bucket has for this version of the schema."""


class LocalSchemaVersionError(SchemaMismatchError):
    """The local database has synced under another version of the schema: it starts over before it syncs under this one."""


class TargetChangedError(DSQLiteError):
    """
    The local database has synced with another bucket or under another name. What it has recorded belongs there, so
    to sync it somewhere else it starts over (see start_over()).
    """


class RetiredError(DSQLiteError):
    """
    This replica is retired (Sync.retire()): the others no longer wait for it, and may have forgotten deletes that it
    has not applied. To sync the database again it starts over (start_over()), as a new replica.
    """


class HistoryError(DSQLiteError):
    """A requested historical state does not exist."""


class ReplicaIdConflictError(DSQLiteError):
    """
    The bucket already holds a different object under this replica's id. Two databases are using one replica id,
    which happens when a database file is copied: call Sync.new_replica_id() on the copy.
    """


class BucketNotFoundError(DSQLiteError):
    """The S3 bucket does not exist. dsqlite does not create it: the application or its user does."""


class FormatError(DSQLiteError):
    """A bucket object was written by a newer dsqlite than this one."""


REAL_KEY = "a REAL primary key value cannot be synced"  # the message wherever one is refused: in Python and in the triggers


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
    """The primary key values of a key (the reverse of key_of())."""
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


EXAMPLES = 5  # how many rows a CheckIssue names


def row_issue(where: Literal["local", "bucket"], message: str, table: str, keys: list[str]) -> CheckIssue:
    """The CheckIssue of rows or changes of a table, by their keys."""
    return CheckIssue(where, message, table, len(keys), tuple(values_of(key) for key in keys[:EXAMPLES]))
