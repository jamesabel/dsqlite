"""
The bucket: object layout, the wire format, and write-once puts.

    <name>/replicas/<replica id>.json.gz                one per replica, so peers can find each other
    <name>/changes/<replica id>/<first seq>.json.gz     one per push, named by the seq of its first change
    <name>/snapshots/<time ns>-<replica id>.json.gz     full state, for starting a new replica

Every object is written once and never changed or deleted.
"""

import gzip
import json
import threading
import time
from typing import Any

from awsimple import S3Access, S3ObjectAlreadyExists

from ._types import Change, DSQLiteError, Stamp

FORMAT = 1
SUFFIX = ".json.gz"


class ReplicaIdConflictError(DSQLiteError):
    """
    The bucket already holds a different object under this replica's id. Two databases are using one replica id,
    which happens when a database file is copied: call Sync.new_replica_id() on the copy.
    """


class FormatError(DSQLiteError):
    """A bucket object was written by a newer dsqlite than this one."""


def dump(payload: dict[str, Any]) -> bytes:
    return gzip.compress(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode(), mtime=0)


def load(data: bytes) -> dict[str, Any]:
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
    if isinstance(value, dict):
        return bytes.fromhex(value["$blob"]) if "$blob" in value else float(value["$real"])
    return value


def to_wire(change: Change) -> dict[str, Any]:
    row = None if change.row is None else {column: _encode(value) for column, value in change.row.items()}
    return {"t": change.table, "k": change.key, "o": change.op, "w": change.stamp.wall_ms, "c": change.stamp.counter, "r": change.stamp.replica, "i": row}


def from_wire(wire: dict[str, Any]) -> Change:
    row = None if wire["i"] is None else {column: _decode(value) for column, value in wire["i"].items()}
    return Change(table=wire["t"], key=wire["k"], op=wire["o"], stamp=Stamp(wire["w"], wire["c"], wire["r"]), row=row)


class Bucket:
    """One database's objects in an S3 bucket."""

    def __init__(self, bucket: str, name: str, aws: dict[str, Any]) -> None:
        if not name or "/" in name:
            raise ValueError(f"name must be non-empty and contain no '/', got {name!r}")
        self._bucket = bucket
        self._name = name
        self._aws = aws
        self._thread = threading.local()  # awsimple wants one S3Access per thread

    @property
    def s3(self) -> S3Access:
        try:
            s3: S3Access = self._thread.s3
        except AttributeError:
            s3 = self._thread.s3 = S3Access(self._bucket, **self._aws)
        return s3

    def _put_once(self, key: str, payload: dict[str, Any]) -> None:
        """Write an object that must not exist yet, or must already hold exactly this payload (a repeated push)."""
        try:
            self.s3.write_bytes(dump(payload), key, overwrite=False)
        except S3ObjectAlreadyExists:
            if load(self.s3.read_bytes(key)) != load(dump(payload)):
                raise ReplicaIdConflictError(f"s3://{self._bucket}/{key} already exists with different content") from None

    def _changes_key(self, replica: str, seq: int) -> str:
        return f"{self._name}/changes/{replica}/{seq:020d}{SUFFIX}"

    def register(self, replica: str) -> None:
        self._put_once(f"{self._name}/replicas/{replica}{SUFFIX}", {"format": FORMAT, "kind": "replica", "replica": replica})

    def replicas(self) -> list[str]:
        prefix = f"{self._name}/replicas/"
        return [key.removeprefix(prefix).removesuffix(SUFFIX) for key in self.s3.keys(prefix)]

    def put_changes(self, replica: str, first_seq: int, last_seq: int, changes: list[Change]) -> str:
        # Named by the first seq: two databases wrongly sharing a replica id both continue from the same seq, so
        # the second to push meets the first one's object and the conflict is detected.
        key = self._changes_key(replica, first_seq)
        payload = {"format": FORMAT, "kind": "changes", "replica": replica, "first_seq": first_seq, "last_seq": last_seq, "changes": [to_wire(change) for change in changes]}
        self._put_once(key, payload)
        return key

    def changes_after(self, replica: str, last_seq: int) -> list[str]:
        """The keys of a replica's change objects that start after a seq, in order."""
        keys: list[str] = self.s3.keys(f"{self._name}/changes/{replica}/", start_after=self._changes_key(replica, last_seq))
        return keys

    def get_changes(self, key: str) -> tuple[list[Change], int]:
        """The changes of a change object, and the seq of its last one."""
        payload = load(self.s3.read_bytes(key))
        return [from_wire(wire) for wire in payload["changes"]], int(payload["last_seq"])

    def put_snapshot(self, replica: str, changes: list[Change], positions: dict[str, int]) -> str:
        key = f"{self._name}/snapshots/{time.time_ns():020d}-{replica}{SUFFIX}"
        payload = {"format": FORMAT, "kind": "snapshot", "replica": replica, "positions": positions, "changes": [to_wire(change) for change in changes]}
        self._put_once(key, payload)
        return key

    def latest_snapshot(self) -> tuple[list[Change], dict[str, int]] | None:
        keys = self.s3.keys(f"{self._name}/snapshots/")
        if not keys:
            return None
        payload = load(self.s3.read_bytes(keys[-1]))
        return [from_wire(wire) for wire in payload["changes"]], {str(replica): int(seq) for replica, seq in payload["positions"].items()}
