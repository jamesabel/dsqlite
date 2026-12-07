"""
dsqlite: row-level last-write-wins sync of a local SQLite database through an S3 bucket.

Everything an application uses is imported here: ``Sync`` (the one class), ``start_over()`` and ``uuid7()``, the
values that Sync returns, and the exceptions it raises. The modules, from the local database outwards:

- ``_types``: the values and exceptions, and row keys
- ``_sql``: the SQL text of dsqlite's own tables and of the change-capture triggers
- ``_local`` (``Local``): everything in the local database, with no network
- ``_aws``: what a refusal by AWS means
- ``_bucket`` (``Bucket``): the objects in the bucket, their layout and format
- ``_check``: the comparison of the bucket with the local database, for ``Sync.check()``
- ``_worker``: the background thread of a Sync, and its notifications
- ``_sync`` (``Sync``): pushing, pulling, snapshots and what follows from them
- ``_uuid``: ``uuid7()``
"""

from ._local import start_over
from ._sync import Sync
from ._types import (
    BucketNotFoundError,
    Change,
    CheckIssue,
    CheckResult,
    DifferentSchemaError,
    DSQLiteError,
    FormatError,
    GlobalSchema,
    HistoryError,
    LocalSchemaVersionError,
    NewerSchemaError,
    Peer,
    ReplicaIdConflictError,
    RetiredError,
    SchemaMismatchError,
    Stamp,
    Stored,
    SyncEvent,
    SyncResult,
    SyncStatus,
    TableError,
    TargetChangedError,
    Trigger,
    UnpublishedSchemaError,
    Usage,
)
from ._uuid import uuid7

__all__ = [
    "BucketNotFoundError",
    "Change",
    "CheckIssue",
    "CheckResult",
    "DSQLiteError",
    "DifferentSchemaError",
    "FormatError",
    "GlobalSchema",
    "HistoryError",
    "LocalSchemaVersionError",
    "NewerSchemaError",
    "Peer",
    "ReplicaIdConflictError",
    "RetiredError",
    "SchemaMismatchError",
    "Stamp",
    "Stored",
    "Sync",
    "SyncEvent",
    "SyncResult",
    "SyncStatus",
    "TableError",
    "TargetChangedError",
    "Trigger",
    "UnpublishedSchemaError",
    "Usage",
    "start_over",
    "uuid7",
]
