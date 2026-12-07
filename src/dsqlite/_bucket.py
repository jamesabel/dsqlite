"""
The bucket: object layout, the wire format, and write-once puts.

    <name>/schemas/<version>.json.gz                    the schema of the synced tables, one per version of it
    <root>/replicas/<replica id>.json.gz                one per replica, so peers can find each other
    <root>/replicas/<replica id>.retired.json.gz        a replica that the application has retired (Sync.retire())
    <root>/acks/<replica id>/<time ns>.json.gz          what a replica has applied, the newest of each being the one that counts
    <root>/changes/<replica id>/<first seq>.json.gz     one per push, named by the seq of its first change
    <root>/snapshots/<time ns>-<replica id>.json.gz     a snapshot: full state, for starting a replica from
    <root>/snapshot-parts/<time ns>-<replica id>/<number>.json.gz    the rows of that snapshot, in parts

``<root>`` is ``<name>`` for schema version 1 and ``<name>/v<version>`` for a later one: the replicas of each version
of the schema sync among themselves, apart from what was synced under the versions before. The kinds of object under
a root are KINDS.

Every object is written once and never changed (Bucket._write_new()). Within a version of the schema, what is
deleted is what something newer has replaced: the snapshots but the newest KEPT_SNAPSHOTS (see
Bucket.delete_old_snapshots()), the change objects that every snapshot left includes, once they are old enough that
no replica can be about to read them (see Bucket.collect()), and a replica's earlier acks. Registrations stay. A new
version of the schema deletes everything of the earlier ones (see Bucket.delete_version()).

An object is gzipped JSON: ``format`` (FORMAT), ``kind`` ("schema", "replica", "retired", "ack", "changes",
"snapshot" or "snapshot-part"), ``replica`` (the replica that wrote it, or for "retired" the one it is about) and
what the kind needs. A change in it is the dict of to_wire().

A snapshot is written in parts of about SNAPSHOT_PART_BYTES, so that neither its writer nor its reader holds the
database in memory, and then its object under ``snapshots/``, which has the positions and the number of parts: a
snapshot is there once it is complete.
"""

import gzip
import json
import logging
import threading
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from awsimple import BucketNotFound, S3Access, S3ListedObject, S3ObjectAlreadyExists, S3RequestTier
from botocore.exceptions import ClientError

from ._aws import is_denied, is_no_bucket
from ._types import BucketNotFoundError, Change, FormatError, ReplicaIdConflictError, Stamp, Stored, Usage

# 2: snapshots are in parts, and change objects are deleted (dsqlite 0.4.0). A dsqlite that knows only format 1 would
# miss deleted changes without noticing, so it is stopped by every object: it raises FormatError.
FORMAT = 2
SUFFIX = ".json.gz"
KINDS = ("replicas", "changes", "snapshots", "snapshot-parts", "acks")  # what a root has: the key of each object starts with <root>/<kind>/
# A new replica reads only the newest snapshot. The one before it is kept for a replica that is reading it when the
# next is uploaded.
KEPT_SNAPSHOTS = 2
SNAPSHOT_PART_BYTES = 8 * 1024 * 1024  # of the rows of a part, about, before they are compressed
RETIRED = ".retired"  # what the key of a retirement has after the replica id

log = logging.getLogger("dsqlite")


@dataclass(frozen=True)
class Ack:
    """What a replica has applied, as it wrote it to the bucket (see Bucket.put_ack())."""

    positions: dict[str, int]  # per replica, the last seq of its changes that the replica had applied; its own: that it had pushed
    clock: tuple[int, int]  # the time and counter of its hybrid logical clock then: it had no greater stamp
    seq: int  # the last seq of its local history then
    at: float  # when it wrote this (time.time() there)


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
    """The changes of a "changes" or "snapshot-part" payload."""
    return [from_wire(wire) for wire in payload["changes"]]


def _positions(payload: dict[str, Any]) -> dict[str, int]:
    """The positions of a "snapshot" or "ack" payload: per replica, a seq of its changes."""
    return {str(replica): int(seq) for replica, seq in payload["positions"].items()}


def _stem(key: str) -> str:
    """What a key has after its last "/", without the suffix: the part that names the object among those of its kind."""
    return key.rsplit("/", 1)[-1].removesuffix(SUFFIX)


def _size(change: Change) -> int:
    """About how many bytes a change is in an object before it is compressed. Only text and blobs are measured."""
    values = () if change.row is None else change.row.values()
    return 96 + len(change.key) + sum(2 * len(value) if isinstance(value, (str, bytes)) else 12 for value in values)


def _parts(changes: Iterable[Change], size: int) -> Iterator[list[Change]]:
    """The changes in lists of about ``size`` bytes each (see _size()), in order."""
    part: list[Change] = []
    held = 0
    for change in changes:
        part.append(change)
        held += _size(change)
        if held >= size:
            yield part
            part, held = [], 0
    if part:
        yield part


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
        self._schema_version = schema_version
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
            if not is_no_bucket(e):
                raise
            raise BucketNotFoundError(f'the S3 bucket "{self._bucket}" does not exist') from e

    # keys

    def _root(self, version: int | None = None) -> str:
        """Where a version of the schema syncs (see the module docstring); the default is this Bucket's own version."""
        version = self._schema_version if version is None else version
        return self._name if version == 1 else f"{self._name}/v{version}"

    def _prefix(self, kind: str, version: int | None = None) -> str:
        """The start of the keys of this database's objects of a kind (one of KINDS), of a version of the schema (the default is this Bucket's own)."""
        return f"{self._root(version)}/{kind}/"

    def _replica_prefix(self, kind: str, replica: str) -> str:
        """The start of the keys of a replica's objects of a kind that has many per replica: "changes" or "acks"."""
        return f"{self._prefix(kind)}{replica}/"

    @property
    def _schemas_prefix(self) -> str:
        """The start of the keys of the schema objects, which are outside the roots: one per version."""
        return f"{self._name}/schemas/"

    def _schema_key(self, version: int) -> str:
        """The key of the schema object of a version. The version is zero-padded, so the keys list in version order."""
        return f"{self._schemas_prefix}{version:010d}{SUFFIX}"

    def _changes_key(self, replica: str, seq: int) -> str:
        """The key of the change object of a replica that starts with a seq. The seq is zero-padded, so the keys list in seq order."""
        return f"{self._replica_prefix('changes', replica)}{seq:020d}{SUFFIX}"

    def _parts_prefix(self, key: str) -> str:
        """The start of the keys of the parts of the snapshot ``key``."""
        return f"{self._prefix('snapshot-parts')}{_stem(key)}/"

    # reading, listing, writing and deleting objects: every request to S3 is made here

    def _get(self, key: str) -> dict[str, Any]:
        """The payload of an object."""
        with self._found():
            return load(self.s3.read_bytes(key))

    def _keys(self, prefix: str, **listing: str) -> list[str]:
        """The keys that start with a prefix, in order (``listing``: awsimple's ``start_after``)."""
        with self._found():
            keys: list[str] = self.s3.keys(prefix, **listing)
        return keys

    def _objects(self, prefix: str) -> dict[str, S3ListedObject]:
        """The objects whose keys start with a prefix, by key, each with what a listing says of it: its size and when it was written."""
        with self._found():
            objects: dict[str, S3ListedObject] = self.s3.list_objects(prefix)
        return objects

    def _write_new(self, key: str, data: bytes) -> bool:
        """
        Write an object unless there is one with the key already, which S3 decides: no object is ever overwritten.
        Returns False if there was one. The bytes are sent, and so counted, in either case.
        """
        try:
            with self._found():
                self.s3.write_bytes(data, key, overwrite=False)
            written = True
        except S3ObjectAlreadyExists:
            written = False
        with self._lock:
            self._uploaded_bytes += len(data)
        return written

    def _put_once(self, key: str, payload: dict[str, Any]) -> None:
        """Write an object that must not exist yet, or must already hold exactly this payload (a repeated push)."""
        data = dump(payload)
        # The format is left out of the comparison: the push may be one that an earlier dsqlite started.
        if not self._write_new(key, data) and {**self._get(key), "format": FORMAT} != load(data):
            raise ReplicaIdConflictError(f"s3://{self._bucket}/{key} already exists with different content")

    def _delete(self, keys: list[str], what: str) -> bool:
        """
        Delete objects. Returns False, with a warning that names ``what`` they are, if these credentials may not
        delete (no ``s3:DeleteObject``): that is not a fault of the syncing, and the objects stay.
        """
        try:
            for key in keys:
                with self._found():
                    self.s3.delete_object(key)
        except ClientError as e:
            if not is_denied(e):
                raise
            log.warning(f"{what} in s3://{self._bucket}/{self._name}/ were not deleted, AWS does not allow these credentials to (s3:DeleteObject): {e}")
            return False
        return True

    # the schema

    def schema_versions(self) -> list[int]:
        """The versions of the schema that the bucket has, in order."""
        return [int(_stem(key)) for key in self._keys(self._schemas_prefix)]

    def put_schema(self, replica: str, version: int, tables: dict[str, Any], replaces: list[int]) -> None:
        """
        Write the schema of a version, unless the bucket has that version already: the first replica to write it has
        settled it, and the others compare theirs with it (get_schema()). ``replaces`` is the earlier versions that
        the bucket had something of when this one was written, which is where a program that still runs one of
        them may write after they are deleted.
        """
        self._write_new(self._schema_key(version), dump(_payload("schema", replica, version=version, tables=tables, replaces=replaces)))

    def get_schema(self, version: int) -> tuple[dict[str, Any], list[int]]:
        """The schema of a version, by table (see table_schema() in _sql.py), and the versions it replaced (see put_schema())."""
        payload = self._get(self._schema_key(version))
        tables: dict[str, Any] = payload["tables"]
        return tables, [int(replaced) for replaced in payload.get("replaces", ())]  # a schema written by dsqlite 0.3.0 does not say

    def swept_versions(self, replaced: Iterable[int]) -> set[int]:
        """
        The earlier versions of the schema that a program may still write under, although they are deleted: those
        that this version replaced (``replaced``, from its schema in the bucket, see get_schema()), whose programs
        may have been in a sync when it did, and version 1, which is where a dsqlite from before the schema was in
        the bucket writes whatever the bucket has. What is found there is useless, and nothing else deletes it.
        """
        return {version for version in (*replaced, 1) if version < self._schema_version}

    def has_objects(self, version: int) -> bool:
        """True if a replica has registered under a version of the schema, which the first to sync anything does."""
        return bool(self._keys(self._prefix("replicas", version)))

    def version_keys(self, version: int) -> list[str]:
        """The keys of everything that is synced under a version of the schema: the objects of every kind (KINDS) under its root."""
        return [key for kind in KINDS for key in self._keys(self._prefix(kind, version))]

    def delete_version(self, version: int) -> bool:
        """
        Delete everything that was synced under an earlier version of the schema (see version_keys()), and last its
        schema, so that a deletion that did not finish is seen and finished by the next replica. A schema change
        makes all of it useless. Returns False if these credentials may not delete.
        """
        return self._delete([*self.version_keys(version), self._schema_key(version)], f"the objects of schema version {version}")

    # replicas

    def register(self, replica: str) -> None:
        """Record a replica in the bucket, which is how the others find its changes."""
        self._put_once(f"{self._prefix('replicas')}{replica}{SUFFIX}", _payload("replica", replica))

    def replicas(self) -> list[str]:
        """The ids of the replicas that have registered."""
        return self.members()[0]

    def members(self) -> tuple[list[str], set[str]]:
        """The ids of the replicas that have registered, and of those that are retired (see retire()): one listing."""
        names = [_stem(key) for key in self._keys(self._prefix("replicas"))]
        return [name for name in names if not name.endswith(RETIRED)], {name.removesuffix(RETIRED) for name in names if name.endswith(RETIRED)}

    def retire(self, replica: str, by: str) -> None:
        """
        Record that a replica is retired: it syncs no more, and the others do not wait for it to apply what they
        have. ``by`` is the replica that says so. One that is retired already, by whichever replica, stays as it is.
        """
        self._write_new(f"{self._prefix('replicas')}{replica}{RETIRED}{SUFFIX}", dump(_payload("retired", replica, by=by)))

    # acks

    def put_ack(self, replica: str, positions: dict[str, int], clock: tuple[int, int], seq: int) -> None:
        """
        Write what a replica has applied (see Ack), for the others to know what every replica has. Its earlier
        ones are deleted, if these credentials may delete: only the newest counts.
        """
        prefix = self._replica_prefix("acks", replica)
        earlier = self._keys(prefix)
        self._put_once(f"{prefix}{time.time_ns():020d}{SUFFIX}", _payload("ack", replica, positions=positions, clock=list(clock), seq=seq))
        self._delete(earlier, "earlier acks")

    def acks(self) -> dict[str, Ack]:
        """The newest ack of each replica that has written one, by replica id."""
        prefix = self._prefix("acks")
        newest: dict[str, str] = {}
        for key in self._keys(prefix):  # in order, so the last of a replica is its newest
            newest[key.removeprefix(prefix).split("/")[0]] = key
        acks = {}
        for replica, key in newest.items():
            payload = self._get(key)
            clock = (int(payload["clock"][0]), int(payload["clock"][1]))
            acks[replica] = Ack(_positions(payload), clock, int(payload["seq"]), at=int(_stem(key)) / 1e9)
        return acks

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
        return self._keys(self._replica_prefix("changes", replica), start_after=self._changes_key(replica, last_seq))

    @staticmethod
    def first_seq(key: str) -> int:
        """The seq of the first change of a change object, which its key ends with."""
        return int(_stem(key))

    def get_changes(self, key: str) -> tuple[list[Change], int]:
        """The changes of a change object, and the seq of its last one."""
        payload = self._get(key)
        return _changes(payload), int(payload["last_seq"])

    def all_changes(self, replicas: Iterable[str]) -> Iterator[tuple[str, str, list[Change]]]:
        """
        Every change object of these replicas that the bucket has, each as the replica, the object's key and its
        changes, a replica at a time and in seq order. It reads each object (a request each) as it is asked for.
        """
        for replica in replicas:
            for key in self.changes_after(replica, 0):
                yield replica, key, self.get_changes(key)[0]

    def collect(self, keep_s: float) -> int:
        """
        Delete the change objects that a new replica has no use for: those that every snapshot in the bucket
        includes, whichever of them a replica starts from, and that were uploaded more than ``keep_s`` seconds ago.
        Returns how many were deleted.

        A replica that is running has applied an object of that age long ago. One that has not pulled for half as
        long starts from the newest snapshot again (Sync._from_snapshot()), which has what the deleted objects had.
        The age is S3's time of the upload against this computer's clock, which may therefore be wrong by half of
        ``keep_s``.

        Credentials that may not delete are a warning, as for old snapshots.
        """
        snapshots = self._keys(self._prefix("snapshots"))
        if not snapshots:
            return 0
        positions = [self.read_snapshot(key)[0] for key in snapshots]
        # A replica applies whole objects, so its position in a peer's changes is the last seq of one of them: the
        # objects that start at or before a position are the ones it includes.
        included = {replica: min(other.get(replica, 0) for other in positions) for replica in positions[0]}
        before = time.time() - keep_s
        old: list[str] = []
        for replica, last_seq in sorted(included.items()):
            if last_seq:
                listed = self._objects(self._replica_prefix("changes", replica))
                old += [key for key, found in listed.items() if self.first_seq(key) <= last_seq and found.mtime.timestamp() <= before]
        return len(old) if self._delete(old, "old change objects") else 0

    # snapshots

    def put_snapshot(self, replica: str, changes: Iterable[Change], positions: dict[str, int]) -> str:
        """
        Write a snapshot: the current state of every row as changes, and the position in each replica's changes that
        the state includes. Returns the snapshot's key, which starts with the time so that the newest lists last.

        The changes are taken as they come and written in parts of about SNAPSHOT_PART_BYTES (see _size()), so they need
        not fit in memory. The snapshot's own object is written last: until then there is no snapshot, and parts
        that an upload left without one are deleted with the old snapshots.
        """
        key = f"{self._prefix('snapshots')}{time.time_ns():020d}-{replica}{SUFFIX}"
        parts = 0
        for part in _parts(changes, SNAPSHOT_PART_BYTES):
            self._put_once(self._part_key(key, parts), _payload("snapshot-part", replica, part))
            parts += 1
        self._put_once(key, _payload("snapshot", replica, positions=positions, parts=parts))
        return key

    def _part_key(self, key: str, number: int) -> str:
        """The key of a part of the snapshot ``key``, by its number, from 0. The number is zero-padded, so the parts list in order."""
        return f"{self._parts_prefix(key)}{number:06d}{SUFFIX}"

    def read_snapshot(self, key: str) -> tuple[dict[str, int], Iterator[list[Change]]]:
        """
        The positions of a snapshot (see put_snapshot()), and its changes a part at a time, each read from the bucket
        when it is asked for.
        """
        payload = self._get(key)
        if "changes" in payload:  # written by a dsqlite before 0.4.0, as one object
            return _positions(payload), iter([_changes(payload)])
        return _positions(payload), (_changes(self._get(self._part_key(key, part))) for part in range(int(payload["parts"])))

    def newest_snapshot(self) -> str | None:
        """The key of the newest snapshot, or None if there is no snapshot."""
        keys = self._keys(self._prefix("snapshots"))
        return keys[-1] if keys else None

    def delete_old_snapshots(self) -> int:
        """
        Delete the snapshots but the newest KEPT_SNAPSHOTS, which nothing reads any more: each is a copy of the whole
        database, so they are most of what the bucket would otherwise grow by. Returns how many were deleted.

        A snapshot's own object goes before its parts, so that none is found that lacks parts. The parts of every
        snapshot older than the oldest that is kept go, which includes those of an upload that did not finish.

        Credentials that may not delete are a warning (see _delete()): the snapshots stay.
        """
        snapshots = self._keys(self._prefix("snapshots"))
        old, kept = snapshots[:-KEPT_SNAPSHOTS], snapshots[-KEPT_SNAPSHOTS:]
        parts = [key for key in self._keys(self._prefix("snapshot-parts")) if kept and key < self._parts_prefix(kept[0])]
        return len(old) if self._delete([*old, *parts], "old snapshots") else 0

    # usage

    def stored(self) -> Stored:
        """What this database holds in the bucket (see Stored). It lists the database's objects: a request per 1000 of them."""
        objects = self._objects(f"{self._name}/")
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
