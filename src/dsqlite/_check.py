"""
The bucket half of Sync.check(): the bucket compared with what Local.check() read of the local database.

It reads only, and reports what it finds as CheckIssues instead of raising. What is merely waiting to be pushed or
pulled is counted, not found wrong, and neither is a change object that has been deleted because a snapshot has
what it had (see BucketCheck._needed()).
"""

from collections.abc import Iterable
from typing import Literal

from ._bucket import Bucket, wire_text
from ._local import Local, LocalCheck
from ._sql import same_columns
from ._types import Change, CheckIssue, Stamp, row_issue

type Row = tuple[str, str]  # a row: its table and key
type Write = tuple[str, str, Stamp]  # one write of a row: its table, key and stamp


def _write(change: Change) -> Write:
    """What identifies a change among all the writes of a database."""
    return change.table, change.key, change.stamp


def _change_issues(where: Literal["local", "bucket"], message: str, rows: Iterable[Row]) -> list[CheckIssue]:
    """A CheckIssue per table for changes that have something wrong, each given as its row."""
    by_table: dict[str, list[str]] = {}
    for table, key in rows:
        by_table.setdefault(table, []).append(key)
    return [row_issue(where, message, table, keys) for table, keys in sorted(by_table.items())]


class BucketCheck:
    """
    One comparison of the bucket with the local database. run() makes it; then ``issues`` has what was found added,
    and ``objects``, ``changes`` and ``unpulled`` say how much was looked at.

    :param bucket: the database's objects in the bucket
    :param local: the local database, for its schema, its synced tables and its replica id
    :param found: what Local.check() read, which the bucket is compared with
    :param schema_version: this replica's version of the schema
    :param issues: the list that what is found is added to
    """

    def __init__(self, bucket: Bucket, local: Local, found: LocalCheck, schema_version: int, issues: list[CheckIssue]) -> None:
        self._bucket = bucket
        self._local = local
        self._found = found
        self._schema_version = schema_version
        self.issues = issues
        self.objects = 0  # the change objects read
        self.changes = 0  # the changes in them
        self.unpulled = 0  # the objects of other replicas that are not applied here yet

    def run(self) -> None:
        """Compare: the schema, then the registrations, then every change object with the local history and rows."""
        if self._schema():
            replicas = self._replicas()
            self._changes(replicas)

    def _issue(self, where: Literal["local", "bucket"], message: str, count: int = 1) -> None:
        """Add an issue that is not about rows of a table."""
        self.issues.append(CheckIssue(where, message, count=count))

    def _schema(self) -> bool:
        """
        The schema in the bucket against this replica's, and what is left under earlier versions. Returns False if
        the bucket has another schema: then it has nothing of this replica's version to compare with.
        """
        mine = self._schema_version
        versions = self._bucket.schema_versions()
        if versions and versions[-1] > mine:
            self._issue("local", f"the schema of this database in the bucket is version {versions[-1]}, and this replica has version {mine}")
            return False
        if versions and mine not in versions:
            self._issue("bucket", f"schema version {mine} of this replica is not in the bucket, which has version {versions[-1]}")
            return False
        replaced: list[int] = []
        if versions:
            theirs, replaced = self._bucket.get_schema(mine)
            if not same_columns(theirs, self._local.schema):
                self._issue("local", f"the bucket has other tables or columns for schema version {mine} than this replica")
                return False
        elif self._found.registered:
            self._issue("bucket", "the schema of this database is not in the bucket, although this replica has synced with it")
        left = sum(len(self._bucket.version_keys(version)) for version in sorted({*versions[:-1], *self._bucket.swept_versions(replaced)}))
        if left:
            self._issue("bucket", "objects that were synced under earlier versions of the schema are left in the bucket, which the first sync of a run deletes", count=left)
        return True

    def _replicas(self) -> list[str]:
        """The registrations against the replicas that the local database knows. Returns the replicas whose changes there are to compare."""
        replica, positions = self._local.replica, self._found.positions
        registered = self._bucket.replicas()
        if self._found.registered and replica not in registered:
            self._issue("bucket", "the registration of this replica is not in the bucket, so the others do not find its changes")
        unregistered = sorted(set(positions) - set(registered))
        if unregistered:
            self._issue("bucket", f"replicas whose changes have been applied here are not registered in the bucket: {', '.join(unregistered)}", count=len(unregistered))
        return sorted({*registered, *positions, replica})

    def _changes(self, replicas: list[str]) -> None:
        """Every change object of these replicas against the local history and rows, in both directions."""
        found = self._found
        own = {_write(change): change for change in (*found.pushed, *found.unpushed)}
        there: set[Write] = set()  # every change in the bucket
        unknown: list[Row] = []  # changes of this replica in the bucket that the history does not have
        different: list[Row] = []  # and those that it has otherwise
        behind: list[Row] = []  # rows that are older than a change that has been applied
        for replica, key, changes in self._bucket.all_changes(replicas):
            self.objects += 1
            self.changes += len(changes)
            there.update(_write(change) for change in changes)
            if replica == self._local.replica:
                for change in changes:
                    recorded = own.get(_write(change))
                    if recorded is None:
                        unknown.append((change.table, change.key))
                    elif wire_text(recorded) != wire_text(change):
                        different.append((change.table, change.key))
            elif self._bucket.first_seq(key) > found.positions.get(replica, 0):
                self.unpulled += 1
            else:
                for change in changes:
                    stamp = found.stamps.get((change.table, change.key))
                    # A row without a stamp is one whose delete this replica has forgotten (Local.drop_tombstones()).
                    if change.table in self._local.tables and stamp is not None and stamp < change.stamp:
                        behind.append((change.table, change.key))
        lost, missing = self._needed([_write(change) for change in found.pushed if _write(change) not in there], sorted(found.remote - there), there)
        self.issues += _change_issues("bucket", "changes that this replica has pushed are not in the bucket", (write[:2] for write in lost))
        self.issues += _change_issues(
            "bucket", "changes of other replicas in the local history are not in the bucket (or their replica has not pushed them yet)", (write[:2] for write in missing)
        )
        self.issues += _change_issues("local", "the bucket has changes of this replica that the local history does not have (a database file restored from a backup, or copied)", unknown)
        self.issues += _change_issues("local", "changes of this replica are not in the local history as they are in the bucket", different)
        self.issues += _change_issues("local", "rows are older than a change of another replica that has been applied", behind)

    def _needed(self, lost: list[Write], missing: list[Write], there: set[Write]) -> tuple[list[Write], list[Write]]:
        """
        Of the changes in the local history that no change object has (``lost``: this replica's own, ``missing``:
        the others'), those that the bucket should still have. ``there`` is every change that the change objects
        have.

        A change object that every snapshot includes is deleted in time (Bucket.collect()): a change is not missing
        if the newest snapshot has it, or a later one of its row. Nor if the snapshot does not have the row at all
        and it is not there here either (a delete that every replica has forgotten), or the row was written again
        since.
        """
        newest = self._bucket.newest_snapshot() if lost or missing else None
        if newest is None:
            return lost, missing
        included = {(change.table, change.key): change.stamp for part in self._bucket.read_snapshot(newest)[1] for change in part}
        latest: dict[Row, Stamp] = {}  # the greatest stamp of each row in the change objects
        for table, key, stamp in there:
            latest[table, key] = max(stamp, latest.get((table, key), stamp))

        def needed(write: Write) -> bool:
            row, stamp = write[:2], write[2]
            snapshot = included.get(row)
            if snapshot is None:
                return row in self._found.live and stamp >= latest.get(row, stamp)
            return stamp > snapshot

        return [write for write in lost if needed(write)], [write for write in missing if needed(write)]
