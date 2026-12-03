"""Sync: the public class that ties a local database to a bucket."""

import logging
import threading
import time
from collections.abc import Sequence
from types import TracebackType
from typing import Any, Self

from awsimple import Pub, Sub
from botocore.exceptions import BotoCoreError
from msqlite import Database

from ._bucket import Bucket
from ._local import Local
from ._types import Change, SchemaMismatchError, Stamp, SyncResult

log = logging.getLogger("dsqlite")


class Sync:
    """
    Syncs tables of a local SQLite database with other replicas through an S3 bucket, row by row, newest write wins.

    The application keeps using its ``msqlite.Database`` as before; its reads and writes never wait for the network.
    Creating a Sync installs change-capture triggers on the tables and makes no network request. Call sync() to push
    and pull once, or start() to keep doing so on a background thread.

    :param db: the application's database
    :param bucket: an existing S3 bucket
    :param name: the name of this database in the bucket, shared by all its replicas (several databases can share a bucket)
    :param tables: the tables to sync; each needs a declared primary key and the same schema on every replica
    :param notifications: tell peers about each push, and listen for theirs, through awsimple Pub/Sub (SNS, SQS and
        DynamoDB) while the background thread runs. Without it, peers are found by polling alone.
    :param poll_s: seconds between background pulls when no notification arrives
    :param local_poll_s: seconds between background checks of the local database for changes to push
    :param snapshot_every: upload a snapshot after this many change objects have been pushed or pulled (0 for never)
    """

    def __init__(
        self,
        db: Database,
        bucket: str,
        name: str,
        tables: Sequence[str],
        *,
        notifications: bool = True,
        poll_s: float = 60.0,
        local_poll_s: float = 1.0,
        snapshot_every: int = 1000,
        profile_name: str | None = None,
        aws_access_key_id: str | None = None,
        aws_secret_access_key: str | None = None,
        region_name: str | None = None,
    ) -> None:
        aws = {"profile_name": profile_name, "aws_access_key_id": aws_access_key_id, "aws_secret_access_key": aws_secret_access_key, "region_name": region_name}
        self._aws: dict[str, Any] = {key: value for key, value in aws.items() if value is not None}
        self._local = Local(db, tables)
        self._bucket = Bucket(bucket, name, self._aws)
        self._channel = f"dsqlite-{bucket}-{name}"
        self._notifications = notifications
        self._poll_s = poll_s
        self._local_poll_s = local_poll_s
        self._snapshot_every = snapshot_every
        self._objects_since_snapshot = 0
        self._lock = threading.Lock()  # one sync cycle at a time
        self._worker: _Worker | None = None

    @property
    def replica(self) -> str:
        """This database's replica id."""
        return self._local.replica

    # one cycle

    def sync(self) -> SyncResult:
        """Push local changes, then pull and apply the other replicas' changes. Raises if the bucket cannot be reached."""
        result = SyncResult()
        with self._lock:
            self._push(result)
            self._pull(result)
            if self._snapshot_every and self._objects_since_snapshot >= self._snapshot_every:
                self._snapshot()
        return result

    def _push(self, result: SyncResult) -> None:
        # Twice at most: a range left by an interrupted push goes first, unchanged, then whatever was written since.
        for _attempt in range(2):
            pending = self._local.start_push()
            if pending is None:
                return
            if not self._local.flag("registered"):
                self._bucket.register(self.replica)
                self._local.set_flag("registered")
            first, last = pending
            changes = self._local.local_changes(first, last)
            key = self._bucket.put_changes(self.replica, first, last, changes)
            self._local.finish_push(last)
            result.pushed += len(changes)
            self._objects_since_snapshot += 1
            if self._worker is not None:
                self._worker.publish(key)

    def _pull(self, result: SyncResult) -> None:
        if not self._local.flag("bootstrapped"):
            snapshot = self._bucket.latest_snapshot()
            if snapshot is not None:
                changes, positions = snapshot
                positions.pop(self.replica, None)
                if not self._apply(changes, positions, result, "snapshot"):
                    return
            self._local.set_flag("bootstrapped")
        positions = self._local.peer_positions()
        for peer in self._bucket.replicas():
            if peer == self.replica:
                continue
            for key in self._bucket.changes_after(peer, positions.get(peer, 0)):
                changes, last_seq = self._bucket.get_changes(key)
                if not self._apply(changes, {peer: last_seq}, result, peer):
                    break
                self._objects_since_snapshot += 1

    def _apply(self, changes: list[Change], positions: dict[str, int], result: SyncResult, source: str) -> bool:
        try:
            applied, superseded = self._local.apply(changes, positions)
        except SchemaMismatchError as e:
            # Expected while replicas are being upgraded one at a time: the changes wait in the bucket.
            log.warning(f"changes from {source} are held until the local schema matches: {e}")
            result.held.append(source)
            return False
        result.applied += applied
        result.superseded += superseded
        return True

    # snapshots

    def snapshot(self) -> str:
        """Upload a snapshot of the current state, which new replicas start from. Returns its key."""
        with self._lock:
            return self._snapshot()

    def _snapshot(self) -> str:
        changes, positions = self._local.snapshot()
        key = self._bucket.put_snapshot(self.replica, changes, positions)
        self._objects_since_snapshot = 0
        return key

    # history

    def history(self, table: str, pk: Any, *, full: bool = False) -> list[Change]:
        """
        Every recorded write of one row, oldest first. ``pk`` is the key value, or a tuple for a composite key.

        The local history starts where this replica started (a replica started from a snapshot does not hold what
        came before). ``full=True`` also reads every change object in the bucket, which is slow and costs requests.
        """
        history = {change.stamp: change for change in self._local.history(table, pk)}
        if full:
            key = self._local.key(table, pk)
            for replica in self._bucket.replicas():
                for object_key in self._bucket.changes_after(replica, 0):
                    for change in self._bucket.get_changes(object_key)[0]:
                        if change.table == table and change.key == key and change.stamp not in history:
                            history[change.stamp] = change
        return [history[stamp] for stamp in sorted(history)]

    def restore(self, table: str, pk: Any, stamp: Stamp) -> None:
        """Write the state a row had at ``stamp`` (from history()) back as a new local write, which then syncs."""
        self._local.restore(table, pk, stamp)

    def new_replica_id(self) -> str:
        """Give this database a new replica id. Needed once on a database file that was copied from another replica."""
        with self._lock:
            return self._local.new_replica_id()

    # background

    def start(self) -> None:
        """Start syncing on a background thread: soon after each local write, on each peer's notification, and every poll_s."""
        if self._worker is not None:
            raise RuntimeError("already started")
        self._worker = _Worker(self)
        self._worker.start()

    def stop(self) -> None:
        """Stop the background thread after its current cycle, and raise the exception that ended it, if one did."""
        worker, self._worker = self._worker, None
        if worker is not None:
            worker.stop()
            worker.raise_if_failed()

    def raise_if_failed(self) -> None:
        """Raise the exception that ended the background thread, if one did."""
        if self._worker is not None:
            self._worker.raise_if_failed()

    @property
    def failure(self) -> Exception | None:
        """The exception that ended the background thread, or None while it runs (or was never started)."""
        return None if self._worker is None else self._worker._failure

    def __enter__(self) -> Self:
        self.start()
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None) -> None:
        self.stop()


class _Worker(threading.Thread):
    """The background thread of a Sync."""

    def __init__(self, sync: Sync) -> None:
        super().__init__(name="dsqlite", daemon=True)
        self._sync = sync
        self._stop_event = threading.Event()
        self._wake = threading.Event()
        self._pub: Pub | None = None
        self._sub: Sub | None = None
        self._failure: Exception | None = None

    def run(self) -> None:
        try:
            while not self._stop_event.is_set():
                self._cycle()
                self._wait()
        except Exception as e:
            self._failure = e  # for the application's thread: Sync.stop() and Sync.raise_if_failed() raise it
            raise
        finally:
            for node in (self._pub, self._sub):
                if node is not None:
                    node.request_exit()

    def _cycle(self) -> None:
        try:
            self._sync.sync()
        except BotoCoreError as e:
            # Being offline is a normal state: local reads and writes carry on, and the next cycle tries again.
            log.warning(f"sync postponed, the bucket could not be reached: {e}")
            return
        if self._sync._notifications:
            self._notify()

    def _notify(self) -> None:
        """Start Pub/Sub once the bucket has been reached, and fail if either has."""
        sync = self._sync
        if self._pub is None or self._sub is None:
            self._pub = Pub(sync._channel, node_name=sync.replica, **sync._aws)
            self._sub = Sub(sync._channel, node_name=sync.replica, sub_callback=self._on_message, **sync._aws)
            self._pub.start()
            self._sub.start()
        self._pub.raise_if_failed()
        self._sub.raise_if_failed()

    def _on_message(self, message: dict[str, Any]) -> None:
        if message.get("replica") != self._sync.replica:
            self._wake.set()

    def publish(self, key: str) -> None:
        if self._pub is not None:
            self._pub.publish({"replica": self._sync.replica, "key": key})

    def _wait(self) -> None:
        """Wait for a peer's notification, a local change, or the poll interval."""
        deadline = time.monotonic() + self._sync._poll_s
        while not self._stop_event.is_set() and time.monotonic() < deadline:
            if self._wake.wait(min(self._sync._local_poll_s, max(0.0, deadline - time.monotonic()))):
                self._wake.clear()
                return
            if self._sync._local.has_unpushed():
                return

    def stop(self) -> None:
        self._stop_event.set()
        self._wake.set()
        self.join()
        if self._pub is not None:
            self._pub.join()  # sends what was published
        # The subscriber is a daemon thread in an SQS long poll of up to 20 seconds; it exits by itself.

    def raise_if_failed(self) -> None:
        if self._failure is not None:
            raise self._failure
