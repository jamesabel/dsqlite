"""Sync: the public class that ties a local database to a bucket."""

import logging
import sqlite3
import threading
import time
from collections.abc import Callable, Sequence
from types import TracebackType
from typing import Any, Self

from awsimple import Pub, Sub
from botocore.exceptions import BotoCoreError, ClientError
from msqlite import Database

from ._bucket import Bucket
from ._local import Local
from ._types import Change, Stamp, Stored, SyncEvent, SyncResult, SyncStatus, Trigger, Usage

log = logging.getLogger("dsqlite")

# The error codes with which AWS refuses a request for a reason that passes: throttling, and credentials that have
# expired (which are renewed outside this process). A status of 429 or of 500 and above is a passing refusal too.
_TRANSIENT_CODES = frozenset({"ExpiredToken", "ExpiredTokenException", "RequestExpired", "RequestLimitExceeded", "RequestTimeout", "SlowDown", "Throttling", "ThrottlingException"})


def _is_transient(error: ClientError) -> bool:
    """True if AWS refused a request for a reason that passes, so that the request is worth making again later."""
    status = int(error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0))
    return status == 429 or status >= 500 or error.response.get("Error", {}).get("Code") in _TRANSIENT_CODES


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
    :param poll_s: seconds between background pulls when no notification arrives. There is no default: each pull
        costs S3 requests, so how often is the application's decision. It can be changed at any time (``poll_s``).
    :param notifications: tell peers about each push, and listen for theirs, through awsimple Pub/Sub (SNS, SQS and
        DynamoDB) while the background thread runs. Without it, peers are found by polling alone.
    :param local_poll_s: seconds between background checks of the local database for changes to push
    :param snapshot_every: upload a snapshot after about this many change objects have been pushed or pulled (0 for
        never), unless another replica has uploaded one in the meantime: one replica's snapshot serves them all
    :param on_sync: called with a SyncEvent after each sync of the background thread that reached the bucket, whether
        it found a change or not (e.g. to keep a log). It is called on the background thread, so it should be quick;
        an exception it raises ends the thread like any other fault. Calls of sync() are not reported: they return
        their result.
    :param profile_name: the AWS profile to use (the default profile if not given)
    :param aws_access_key_id: AWS credentials, instead of a profile's
    :param aws_secret_access_key: AWS credentials, instead of a profile's
    :param region_name: the AWS region (the profile's if not given)
    """

    def __init__(
        self,
        db: Database,
        bucket: str,
        name: str,
        tables: Sequence[str],
        *,
        poll_s: float,
        notifications: bool = True,
        local_poll_s: float = 1.0,
        snapshot_every: int = 1000,
        on_sync: Callable[[SyncEvent], None] | None = None,
        profile_name: str | None = None,
        aws_access_key_id: str | None = None,
        aws_secret_access_key: str | None = None,
        region_name: str | None = None,
    ) -> None:
        aws = {"profile_name": profile_name, "aws_access_key_id": aws_access_key_id, "aws_secret_access_key": aws_secret_access_key, "region_name": region_name}
        self._aws: dict[str, Any] = {key: value for key, value in aws.items() if value is not None}
        self._local = Local(db, tables, target=f"s3://{bucket}/{name}")
        self._bucket = Bucket(bucket, name, self._aws)
        self._channel = f"dsqlite-{bucket}-{name}"
        self._notifications = notifications
        self.poll_s = poll_s
        self._local_poll_s = local_poll_s
        self._snapshot_every = snapshot_every
        self._on_sync = on_sync
        self._lock = threading.Lock()  # one sync cycle at a time
        self._worker: _Worker | None = None
        self._failure: Exception | None = None  # what ended the background thread that stop() has stopped, if a fault did

    @property
    def poll_s(self) -> float:
        """Seconds between background pulls when no notification arrives. Setting it takes effect in the wait in progress."""
        return self._poll_s

    @poll_s.setter
    def poll_s(self, seconds: float) -> None:
        if not seconds > 0:
            raise ValueError(f"poll_s must be greater than 0, got {seconds!r}")
        self._poll_s = seconds

    @property
    def replica(self) -> str:
        """This database's replica id."""
        return self._local.replica

    @property
    def usage(self) -> Usage:
        """What this Sync has used of S3 that AWS charges for, since it was created, by every thread."""
        return self._bucket.usage()

    def stored(self) -> Stored:
        """
        What the database holds in the bucket, from every replica: the number of objects and their size, which is
        what AWS charges storage for. It asks S3 (a listing request per 1000 objects, counted in ``usage``), so it
        raises if the bucket cannot be reached. It may be called on any thread.
        """
        return self._bucket.stored()

    # one cycle

    def sync(self) -> SyncResult:
        """Push local changes, then pull and apply the other replicas' changes. Raises if the bucket cannot be reached."""
        result = SyncResult()
        with self._lock:
            self._push(result)
            self._pull(result)
            if self._snapshot_every and self._local.objects_since_snapshot() >= self._snapshot_due():
                self._due_snapshot()
        return result

    def _push(self, result: SyncResult) -> None:
        """Upload the local changes that are not in the bucket yet, as one object per seq range."""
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
            if not changes:  # the range holds only changes of tables that are not synced any more
                self._local.finish_push(last, uploaded=False)
                continue
            key = self._bucket.put_changes(self.replica, first, last, changes)
            self._local.finish_push(last)
            result.pushed += len(changes)
            if self._worker is not None:
                self._worker.publish(key)

    def _pull(self, result: SyncResult) -> None:
        """Apply the other replicas' change objects that have not been applied here, after the newest snapshot on the first pull."""
        if not self._local.flag("bootstrapped"):
            snapshot = self._bucket.latest_snapshot()
            if snapshot is not None:
                changes, positions = snapshot
                positions.pop(self.replica, None)
                if not self._apply(changes, positions, result, "snapshot", objects=0):
                    result.held.append("snapshot")
                    return
            self._local.set_flag("bootstrapped")
        # A peer whose next object can not be applied yet is tried again after the others, for as long as that gets
        # anywhere: what one replica wrote can need what another wrote (a row that a constraint refers to).
        waiting = [peer for peer in self._bucket.replicas() if peer != self.replica]
        while waiting:
            pulled = [self._pull_peer(peer, result) for peer in waiting]
            held = [peer for peer, (_objects, complete) in zip(waiting, pulled, strict=True) if not complete]
            if not held or not any(objects for objects, _complete in pulled):
                result.held.extend(held)
                return
            waiting = held

    def _pull_peer(self, peer: str, result: SyncResult) -> tuple[int, bool]:
        """
        Apply a peer's change objects that have not been applied here, in order. Returns how many were applied, and
        False if one is held: nothing after it may be applied, so the rest wait with it.
        """
        applied = 0
        for key in self._bucket.changes_after(peer, self._local.peer_positions().get(peer, 0)):
            changes, last_seq = self._bucket.get_changes(key)
            if not self._apply(changes, {peer: last_seq}, result, peer, objects=1):
                return applied, False
            applied += 1
        return applied, True

    def _apply(self, changes: list[Change], positions: dict[str, int], result: SyncResult, source: str, objects: int) -> bool:
        """
        Apply the changes of one object from ``source`` (a peer's replica id, or "snapshot"), which counts as
        ``objects`` change objects towards the next snapshot. Returns False if they are held because writing them
        violates a constraint of the local database, in which case nothing of the object has been applied.

        That is not a fault of the syncing, and it must not end it: the object waits in the bucket and is tried again
        at each sync. It is applied once the local data allows it, e.g. when the row it refers to has arrived from
        another replica, or the application has made room for it.
        """
        try:
            applied, superseded = self._local.apply(changes, positions, objects)
        except sqlite3.IntegrityError as e:
            log.warning(f"changes from {source} wait, applying them violates a constraint of the local database: {e}")
            return False
        result.applied += applied
        result.superseded += superseded
        return True

    # snapshots

    def snapshot(self) -> str:
        """Upload a snapshot of the current state, which new replicas start from, and delete the snapshots but the newest two. Returns its key."""
        with self._lock:
            return self._snapshot()

    def _snapshot(self) -> str:
        """snapshot(), for a caller that holds the lock."""
        changes, positions = self._local.snapshot()
        key = self._bucket.put_snapshot(self.replica, changes, positions)
        self._local.snapshot_uploaded(key)
        self._bucket.delete_old_snapshots()  # this one has replaced them
        return key

    def _snapshot_due(self) -> int:
        """
        The number of change objects after which this replica's snapshot is due: snapshot_every, and up to a quarter
        more that differs by replica. Every replica counts the same objects, so without it all would find a
        snapshot due at the same object and each upload one.
        """
        return self._snapshot_every + int(self.replica[:8], 16) % max(1, self._snapshot_every // 4)

    def _due_snapshot(self) -> None:
        """A snapshot is due (for a caller that holds the lock): upload one, unless another replica has since this one started counting."""
        newest = self._bucket.newest_snapshot()
        if newest is not None and newest != self._local.snapshot_seen():
            self._local.snapshot_uploaded(newest)  # that one serves: count again from here
        else:
            self._snapshot()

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
        self._failure = None
        self._worker = _Worker(self)
        self._worker.start()

    def stop(self) -> None:
        """
        Stop the background thread after its current cycle. It does not raise: if a fault had ended the thread, that
        is still what ``failure`` returns and raise_if_failed() raises, until the next start(). (Leaving a ``with``
        block does raise it.)
        """
        worker, self._worker = self._worker, None
        if worker is not None:
            worker.stop()
            self._failure = worker._failure

    def wake(self) -> None:
        """
        Ask the background thread to sync now instead of at its next poll, e.g. because the user asked for it. It
        returns at once: the sync happens on the background thread, after the cycle it is in if it is in one. It does
        nothing if the background thread is not running.
        """
        if self._worker is not None:
            self._worker.wake("manual")

    def raise_if_failed(self) -> None:
        """Raise the exception that ended the background thread, if one did."""
        failure = self.failure
        if failure is not None:
            raise failure

    @property
    def failure(self) -> Exception | None:
        """The exception that ended the background thread, also after stop(). None if no fault ended it (or it was never started)."""
        return self._failure if self._worker is None else self._worker._failure

    @property
    def status(self) -> SyncStatus:
        """How the background syncing is doing, as of now (see SyncStatus). It reads the local database, and makes no request."""
        unpushed = self._local.has_unpushed()
        worker = self._worker
        if worker is None:
            return SyncStatus(unpushed=unpushed, problem=self._failure)
        return SyncStatus(
            running=worker.is_alive(),
            syncing=worker._syncing,
            last_synced=worker._last_synced,
            last_trigger=worker._last_trigger,
            unpushed=unpushed,
            problem=worker._failure or worker._postponed,
        )

    def __enter__(self) -> Self:
        self.start()
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None) -> None:
        self.stop()
        if exc_type is None:  # an exception of the block itself is not replaced
            self.raise_if_failed()


class _Worker(threading.Thread):
    """
    The background thread of a Sync: a sync cycle, then a wait for something to sync, until stopped.

    Being offline, or refused by AWS for a reason that passes (throttling, expired credentials), does not end it.
    Any other exception does, and is kept for Sync.stop() and Sync.raise_if_failed().
    """

    def __init__(self, sync: Sync) -> None:
        super().__init__(name="dsqlite", daemon=True)
        self._sync = sync
        self._stop_event = threading.Event()
        self._wake = threading.Event()
        self._pub: Pub | None = None
        self._sub: Sub | None = None
        self._failure: Exception | None = None
        self._unpublished: list[str] = []  # the keys pushed that the peers have not been told of, because the notifications had not started
        self._publishing = threading.Lock()  # guards it: the application's thread pushes too, if it calls Sync.sync()
        # for Sync.status
        self._syncing = False  # in a cycle
        self._last_synced: float | None = None  # when the last cycle that reached the bucket ended
        self._last_trigger: Trigger | None = None  # what made that cycle run
        self._trigger: Trigger = "start"  # what makes the next cycle run
        self._wake_trigger: Trigger = "manual"  # what set _wake
        self._postponed: Exception | None = None  # why the last cycle was postponed, if it was

    def run(self) -> None:
        """Sync and wait in turn until stop() is called or a fault ends the thread."""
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
        """One sync, and the notifications once the bucket has been reached. Then the application is told of the sync."""
        event: SyncEvent | None = None
        self._syncing = True
        try:
            result = self._sync.sync()
            event = SyncEvent(time.time(), self._trigger, result)  # the sync is done, whatever the notifications do
            if self._sync._notifications:
                self._notify()
                self._publish()  # what this cycle pushed before the notifications had started: the first push of a run
            self._last_synced, self._last_trigger, self._postponed = time.time(), self._trigger, None
        except BotoCoreError as e:
            # Being offline is a normal state: local reads and writes carry on, and the next cycle tries again.
            self._postponed = e
            log.warning(f"sync postponed, AWS could not be reached: {e}")
        except ClientError as e:
            if not _is_transient(e):
                raise
            # So is being refused for a reason that passes, e.g. throttling or credentials that are being renewed.
            self._postponed = e
            log.warning(f"sync postponed, AWS refused the request for now: {e}")
        finally:
            self._syncing = False
        # Outside the handlers above: what the application's function raises is its own fault, not AWS being away.
        if event is not None and self._sync._on_sync is not None:
            self._sync._on_sync(event)

    def _notify(self) -> None:
        """Start Pub/Sub once the bucket has been reached, and fail if either has."""
        sync = self._sync
        # Each is kept only once it has started, so that a start that fails (e.g. offline) is made again next cycle.
        if self._pub is None:
            pub = Pub(sync._channel, node_name=sync.replica, **sync._aws)
            pub.start()
            self._pub = pub
        if self._sub is None:
            sub = Sub(sync._channel, node_name=sync.replica, sub_callback=self._on_message, **sync._aws)
            sub.start()
            self._sub = sub
        self._pub.raise_if_failed()
        self._sub.raise_if_failed()

    def wake(self, trigger: Trigger) -> None:
        """End the wait for something to sync, because of this (called on any thread)."""
        self._wake_trigger = trigger
        self._wake.set()

    def _on_message(self, message: dict[str, Any]) -> None:
        """A notification has arrived (on the subscriber's thread): wake the thread if another replica sent it."""
        if message.get("replica") != self._sync.replica:
            self.wake("notification")

    def publish(self, key: str) -> None:
        """Tell the other replicas that this one has pushed the object ``key``: now, or once the notifications have started."""
        if self._sync._notifications:
            with self._publishing:
                self._unpublished.append(key)
            self._publish()

    def _publish(self) -> None:
        """Tell the other replicas of the pushes they have not been told of, if the notifications have started."""
        with self._publishing:
            if self._pub is not None:
                for key in self._unpublished:
                    self._pub.publish({"replica": self._sync.replica, "key": key})
                self._unpublished.clear()

    def _wait(self) -> None:
        """Wait for a peer's notification, the application's request, a local change, or the poll interval, and note which it was."""
        started = time.monotonic()
        self._trigger = "poll"  # unless something ends the wait before the interval has passed
        # The interval is read each time round: the application can change it (Sync.poll_s) during the wait.
        while not self._stop_event.is_set() and (left := started + self._sync.poll_s - time.monotonic()) > 0:
            if self._wake.wait(min(self._sync._local_poll_s, left)):
                self._wake.clear()
                self._trigger = self._wake_trigger
                return
            if self._sync._local.has_unpushed():
                self._trigger = "local"
                return

    def stop(self) -> None:
        """End the thread after its current cycle, and wait for it."""
        self._stop_event.set()
        self._wake.set()
        self.join()
        self._publish()  # a push made after the last cycle's, by the application's own sync()
        if self._pub is not None:
            self._pub.join()  # sends what was published
        # The subscriber is a daemon thread in an SQS long poll of up to 20 seconds; it exits by itself.
