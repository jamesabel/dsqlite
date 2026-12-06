"""
The bucket: object layout, the wire format, and write-once puts.

    <name>/schemas/<version>.json.gz                    the schema of the synced tables, one per version of it
    <root>/replicas/<replica id>.json.gz                one per replica, so peers can find each other
    <root>/changes/<replica id>/<first seq>.json.gz     one per push, named by the seq of its first change
    <root>/snapshots/<time ns>-<replica id>.json.gz     full state, for starting a new replica

``<root>`` is ``<name>`` for schema version 1 and ``<name>/v<version>`` for a later one: the replicas of each version
of the schema sync among themselves, apart from what was synced under the versions before.

Every object is written once and never changed. Within a version of the schema nothing is deleted but old snapshots:
the newest KEPT_SNAPSHOTS stay (see Bucket.delete_old_snapshots()), and every registration and change object, so the
bucket holds the full history of the version. A new version of the schema deletes everything of the earlier ones
(see Bucket.delete_version()).

An object is gzipped JSON: ``format`` (FORMAT), ``kind`` ("schema", "replica", "changes" or "snapshot"), ``replica`` (the
replica that wrote it) and what the kind needs. A change in it is the dict of to_wire().
"""

import gzip
import json
import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from awsimple import BucketNotFound, S3Access, S3ObjectAlreadyExists, S3RequestTier
from botocore.exceptions import ClientError

from ._types import Change, DSQLiteError, Stamp, Stored, Usage

FORMAT = 1
SUFFIX = ".json.gz"
# A new replica reads only the newest snapshot. The one before it is kept for a replica that is reading it when the
# next is uploaded.
KEPT_SNAPSHOTS = 2

log = logging.getLogger("dsqlite")


class ReplicaIdConflictError(DSQLiteError):
    """
    The bucket already holds a different object under this replica's id. Two databases are using one replica id,
    which happens when a database file is copied: call Sync.new_replica_id() on the copy.
    """


class BucketNotFoundError(DSQLiteError):
    """The S3 bucket does not exist. dsqlite does not create it: the application or its user does."""


class FormatError(DSQLiteError):
    """A bucket object was written by a newer dsqlite than this one."""


# the wire format


def dump(payload: dict[str, Any]) -> bytes:
    """The bytes of a bucket object. The same payload always gives the same bytes, so a repeated push writes the same object."""
    return gzip.compress(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode(), mtime=0)


def load(data: bytes) -> dict[str, Any]:
    """The payload of a bucket object. Raises FormatError if a newer dsqlite wrote it."""
    payload: dict[str, Any] = json.loads(gzip.decompress(data))
    if payload["format"] > FORMAT:
        raise FormatError(f"object format {payload['format']} is newer than this dsqlite understands ({FORMAT})")
    return payload


def _encode(value: Any) -> Any:
    """The JSON form of a row value. Python writes and reads a JSON number exactly, so only what JSON lacks is wrapped."""
    if isinstance(value, bytes):
        return {"$blob": value.hex()}
    if isinstance(value, float) and value in (float("inf"), float("-inf")):
        return {"$real": "inf" if value > 0 else "-inf"}
    return value


def _decode(value: Any) -> Any:
    """The row value of its JSON form (see _encode())."""
    if isinstance(value, dict):
        return bytes.fromhex(value["$blob"]) if "$blob" in value else float(value["$real"])
    return value


def to_wire(change: Change) -> dict[str, Any]:
    """A change as it is in a bucket object: table, key, op, the stamp's wall_ms, counter and replica, and the row image."""
    row = None if change.row is None else {column: _encode(value) for column, value in change.row.items()}
    return {"t": change.table, "k": change.key, "o": change.op, "w": change.stamp.wall_ms, "c": change.stamp.counter, "r": change.stamp.replica, "i": row}


def from_wire(wire: dict[str, Any]) -> Change:
    """The change of its wire form (see to_wire())."""
    row = None if wire["i"] is None else {column: _decode(value) for column, value in wire["i"].items()}
    return Change(table=wire["t"], key=wire["k"], op=wire["o"], stamp=Stamp(wire["w"], wire["c"], wire["r"]), row=row)


def wire_text(change: Change) -> str:
    """A change as text, which is the same for two changes exactly if they are the same write of the same row with the same values."""
    return json.dumps(to_wire(change), sort_keys=True)


def _payload(kind: str, replica: str, changes: list[Change] | None = None, **fields: Any) -> dict[str, Any]:
    """The payload of an object of a kind, written by a replica, with its changes (if it has any) in wire form."""
    payload: dict[str, Any] = {"format": FORMAT, "kind": kind, "replica": replica, **fields}
    if changes is not None:
        payload["changes"] = [to_wire(change) for change in changes]
    return payload


def _changes(payload: dict[str, Any]) -> list[Change]:
    """The changes of a "changes" or "snapshot" payload."""
    return [from_wire(wire) for wire in payload["changes"]]


class Bucket:
    """
    One database's objects in an S3 bucket.

    :param bucket: the S3 bucket
    :param name: the name of the database in the bucket, which starts the key of each of its objects
    :param aws: keyword arguments for awsimple's S3Access (profile, credentials, region)
    :param schema_version: the version of the schema of the synced tables, whose replicas these objects are of
    """

    def __init__(self, bucket: str, name: str, aws: dict[str, Any], schema_version: int = 1) -> None:
        if not name or "/" in name:
            raise ValueError(f"name must be non-empty and contain no '/', got {name!r}")
        if schema_version < 1:
            raise ValueError(f"schema_version must be 1 or greater, got {schema_version!r}")
        self._bucket = bucket
        self._name = name
        self._root = name if schema_version == 1 else f"{name}/v{schema_version}"
        self._aws = aws
        self._thread = threading.local()  # awsimple wants one S3Access per thread
        self._lock = threading.Lock()  # guards what usage() reads, which every thread adds to
        self._accesses: list[S3Access] = []  # the S3Access of every thread, each of which counts its requests
        self._uploaded_bytes = 0

    @property
    def s3(self) -> S3Access:
        """This thread's S3Access."""
        try:
            s3: S3Access = self._thread.s3
        except AttributeError:
            s3 = self._thread.s3 = S3Access(self._bucket, **self._aws)
            with self._lock:
                self._accesses.append(s3)
        return s3

    @contextmanager
    def _found(self) -> Iterator[None]:
        """Around a request: S3 saying that the bucket does not exist, which a listing and a write say differently, is a BucketNotFoundError."""
        try:
            yield
        except BucketNotFound as e:  # awsimple, from a listing
            raise BucketNotFoundError(f'the S3 bucket "{self._bucket}" does not exist') from e
        except ClientError as e:  # S3 itself, from a read or a write
            if e.response.get("Error", {}).get("Code") != "NoSuchBucket":
                raise
            raise BucketNotFoundError(f'the S3 bucket "{self._bucket}" does not exist') from e

    # keys

    def _prefix(self, kind: str) -> str:
        """The start of the keys of this database's objects of a kind: "replicas", "changes" or "snapshots"."""
        return f"{self._root}/{kind}/"

    # the schema

    def _schema_key(self, version: int) -> str:
        """The key of the schema object of a version. The version is zero-padded, so the keys list in version order."""
        return f"{self._name}/schemas/{version:010d}{SUFFIX}"

    def schema_versions(self) -> list[int]:
        """The versions of the schema that the bucket has, in order."""
        prefix = f"{self._name}/schemas/"
        return [int(key.removeprefix(prefix).removesuffix(SUFFIX)) for key in self._keys(prefix)]

    def put_schema(self, replica: str, version: int, tables: dict[str, Any], replaces: list[int]) -> None:
        """
        Write the schema of a version, unless the bucket has that version already: the first replica to write it has
        settled it, and the others compare theirs with it (get_schema()). ``replaces`` is the earlier versions that
        the bucket had something of when this one was written, which is where a program that still runs one of
        them may write after they are deleted.
        """
        data = dump(_payload("schema", replica, version=version, tables=tables, replaces=replaces))
        try:
            with self._found():
                self.s3.write_bytes(data, self._schema_key(version), overwrite=False)
        except S3ObjectAlreadyExists:
            return
        with self._lock:
            self._uploaded_bytes += len(data)

    def get_schema(self, version: int) -> tuple[dict[str, Any], list[int]]:
        """The schema of a version, by table (see table_schema() in _sql.py), and the versions it replaced (see put_schema())."""
        payload = self._get(self._schema_key(version))
        tables: dict[str, Any] = payload["tables"]
        return tables, [int(replaced) for replaced in payload.get("replaces", ())]  # a schema written by dsqlite 0.3.0 does not say

    def _changes_key(self, replica: str, seq: int) -> str:
        """The key of the change object of a replica that starts with a seq. The seq is zero-padded, so the keys list in seq order."""
        return f"{self._prefix('changes')}{replica}/{seq:020d}{SUFFIX}"

    # reading and writing objects

    def _get(self, key: str) -> dict[str, Any]:
        """The payload of an object."""
        with self._found():
            return load(self.s3.read_bytes(key))

    def _keys(self, prefix: str, **listing: str) -> list[str]:
        """The keys that start with a prefix, in order (``listing``: awsimple's ``start_after``)."""
        with self._found():
            keys: list[str] = self.s3.keys(prefix, **listing)
        return keys

    def _put_once(self, key: str, payload: dict[str, Any]) -> None:
        """Write an object that must not exist yet, or must already hold exactly this payload (a repeated push)."""
        data = dump(payload)
        try:
            with self._found():
                self.s3.write_bytes(data, key, overwrite=False)
        except S3ObjectAlreadyExists:
            if self._get(key) != load(data):
                raise ReplicaIdConflictError(f"s3://{self._bucket}/{key} already exists with different content") from None
        with self._lock:
            self._uploaded_bytes += len(data)  # sent in either case

    # replicas

    def register(self, replica: str) -> None:
        """Record a replica in the bucket, which is how the others find its changes."""
        self._put_once(f"{self._prefix('replicas')}{replica}{SUFFIX}", _payload("replica", replica))

    def replicas(self) -> list[str]:
        """The ids of the replicas that have registered."""
        prefix = self._prefix("replicas")
        return [key.removeprefix(prefix).removesuffix(SUFFIX) for key in self._keys(prefix)]

    # changes

    def put_changes(self, replica: str, first_seq: int, last_seq: int, changes: list[Change]) -> str:
        """Write one push: a replica's changes of a seq range. Returns the object's key."""
        # Named by the first seq: two databases wrongly sharing a replica id both continue from the same seq, so
        # the second to push meets the first one's object and the conflict is detected.
        key = self._changes_key(replica, first_seq)
        self._put_once(key, _payload("changes", replica, changes, first_seq=first_seq, last_seq=last_seq))
        return key

    def changes_after(self, replica: str, last_seq: int) -> list[str]:
        """The keys of a replica's change objects that start after a seq, in order."""
        return self._keys(f"{self._prefix('changes')}{replica}/", start_after=self._changes_key(replica, last_seq))

    @staticmethod
    def first_seq(key: str) -> int:
        """The seq of the first change of a change object, which its key ends with."""
        return int(key.rsplit("/", 1)[1].removesuffix(SUFFIX))

    def get_changes(self, key: str) -> tuple[list[Change], int]:
        """The changes of a change object, and the seq of its last one."""
        payload = self._get(key)
        return _changes(payload), int(payload["last_seq"])

    # snapshots

    def put_snapshot(self, replica: str, changes: list[Change], positions: dict[str, int]) -> str:
        """
        Write a snapshot: the current state of every row as changes, and the position in each replica's changes that
        the state includes. Returns the object's key, which starts with the time so that the newest lists last.
        """
        key = f"{self._prefix('snapshots')}{time.time_ns():020d}-{replica}{SUFFIX}"
        self._put_once(key, _payload("snapshot", replica, changes, positions=positions))
        return key

    def delete_old_snapshots(self) -> int:
        """
        Delete the snapshots but the newest KEPT_SNAPSHOTS, which nothing reads any more: each is a copy of the whole
        database, so they are most of what the bucket would otherwise grow by. Returns how many were deleted.

        Credentials that may not delete (no ``s3:DeleteObject``) are not a fault of the syncing: it is a warning,
        the snapshots stay, and nothing is deleted.
        """
        old = self._keys(self._prefix("snapshots"))[:-KEPT_SNAPSHOTS]
        return len(old) if self._delete(old, "old snapshots") else 0

    def _delete(self, keys: list[str], what: str) -> bool:
        """Delete objects. Returns False, with a warning that names ``what`` they are, if these credentials may not delete."""
        try:
            for key in keys:
                with self._found():
                    self.s3.delete_object(key)
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") != "AccessDenied":
                raise
            log.warning(f"{what} in s3://{self._bucket}/{self._name}/ were not deleted, AWS does not allow these credentials to (s3:DeleteObject): {e}")
            return False
        return True

    def has_objects(self, version: int) -> bool:
        """True if a replica has registered under a version of the schema, which the first to sync anything does."""
        root = self._name if version == 1 else f"{self._name}/v{version}"
        return bool(self._keys(f"{root}/replicas/"))

    def delete_version(self, version: int) -> bool:
        """
        Delete everything that was synced under an earlier version of the schema: its registrations, change objects
        and snapshots, and last its schema, so that a deletion that did not finish is seen and finished by the next
        replica. A schema change makes all of it useless. Returns False if these credentials may not delete.
        """
        return self._delete([*self.version_keys(version), self._schema_key(version)], f"the objects of schema version {version}")

    def version_keys(self, version: int) -> list[str]:
        """The keys of everything that is synced under a version of the schema: its registrations, change objects and snapshots."""
        root = self._name if version == 1 else f"{self._name}/v{version}"
        return [key for kind in ("replicas", "changes", "snapshots") for key in self._keys(f"{root}/{kind}/")]

    def newest_snapshot(self) -> str | None:
        """The key of the newest snapshot, or None if there is no snapshot."""
        keys = self._keys(self._prefix("snapshots"))
        return keys[-1] if keys else None

    def latest_snapshot(self) -> tuple[list[Change], dict[str, int]] | None:
        """The changes and positions of the newest snapshot (see put_snapshot()), or None if there is no snapshot."""
        key = self.newest_snapshot()
        if key is None:
            return None
        payload = self._get(key)
        return _changes(payload), {str(replica): int(seq) for replica, seq in payload["positions"].items()}

    # usage

    def stored(self) -> Stored:
        """What this database holds in the bucket (see Stored). It lists the database's objects: a request per 1000 of them."""
        with self._found():
            objects = self.s3.list_objects(f"{self._name}/")
        return Stored(objects=len(objects), size=sum(listed.size for listed in objects.values()))

    def usage(self) -> Usage:
        """What every thread has used of S3 through this Bucket (see Usage)."""
        with self._lock:
            accesses = list(self._accesses)
            uploaded_bytes = self._uploaded_bytes
        tiers = {S3RequestTier.tier1: 0, S3RequestTier.tier2: 0, S3RequestTier.free: 0}
        for s3 in accesses:
            for (tier, _storage_class), count in s3.usage.get_tier_counts().items():
                tiers[tier] += count
        return Usage(
            uploads=sum(s3.usage.get_request_count("PutObject") for s3 in accesses),
            uploaded_bytes=uploaded_bytes,
            downloads=sum(s3.usage.get_request_count("GetObject") for s3 in accesses),
            downloaded_bytes=sum(s3.usage.get_download_size() for s3 in accesses),
            tier1_requests=tiers[S3RequestTier.tier1],
            tier2_requests=tiers[S3RequestTier.tier2],
        )
