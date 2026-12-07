"""
The background thread of a Sync (Sync.start()), and its notifications.

The thread is the only user of awsimple's Pub/Sub: it tells the other replicas of each push and is woken by
theirs. It is part of Sync, kept apart for its size: it reads what the Sync was created with (the names with an
underscore) and calls its sync().
"""

import logging
import threading
import time
from typing import TYPE_CHECKING, Any

from awsimple import Pub, Sub
from botocore.exceptions import BotoCoreError, ClientError

from ._aws import is_transient
from ._types import SyncEvent, Trigger

if TYPE_CHECKING:
    from ._sync import Sync

log = logging.getLogger("dsqlite")

# A replica asks for its own notification until one arrives (see Worker._hello()): at first after this many seconds,
# then after twice as long each time, and no more once the wait would be longer than the second number.
_HELLO_FIRST_S = 0.25
_HELLO_LAST_S = 60.0


class Worker(threading.Thread):
    """
    The background thread of a Sync: a sync cycle, then a wait for something to sync, until stopped.

    Being offline, or refused by AWS for a reason that passes (throttling, expired credentials), does not end it.
    Any other exception does, and is kept for Sync.stop() and Sync.raise_if_failed().

    What Sync.status reports is kept here: ``syncing``, ``last_synced``, ``last_trigger``, ``postponed`` and
    ``failure``.
    """

    def __init__(self, sync: "Sync") -> None:
        super().__init__(name="dsqlite", daemon=True)
        self._sync = sync
        self._stop_event = threading.Event()
        self._wake = threading.Event()
        self._pub: Pub | None = None
        self._sub: Sub | None = None
        self._unpublished: list[str] = []  # the keys pushed that the peers have not been told of, because the notifications had not started
        self._publishing = threading.Lock()  # guards it: the application's thread pushes too, if it calls Sync.sync()
        self._listening = False  # a notification of this replica's own has arrived: the peers' do too from here on
        self._hello_s = _HELLO_FIRST_S  # how long to wait for the notification asked for before asking again
        self._hello_at = 0.0  # when to ask again (time.monotonic())
        self._trigger: Trigger = "start"  # what makes the next cycle run
        self._wake_trigger: Trigger = "manual"  # what set _wake
        # for Sync.status, Sync.failure and Sync.stop()
        self.failure: Exception | None = None  # the fault that ended the thread, if one did
        self.syncing = False  # in a cycle
        self.last_synced: float | None = None  # when the last cycle that reached the bucket ended
        self.last_trigger: Trigger | None = None  # what made that cycle run
        self.postponed: Exception | None = None  # why the last cycle was postponed, if it was

    def run(self) -> None:
        """Sync and wait in turn until stop() is called or a fault ends the thread."""
        try:
            while not self._stop_event.is_set():
                self._cycle()
                self._wait()
        except Exception as e:
            self.failure = e  # for the application's thread: Sync.failure has it, and Sync.raise_if_failed() raises it
            raise
        finally:
            for node in (self._pub, self._sub):
                if node is not None:
                    node.request_exit()

    def _cycle(self) -> None:
        """One sync, and the notifications once the bucket has been reached. Then the application is told of the sync."""
        event: SyncEvent | None = None
        self.syncing = True
        try:
            result = self._sync.sync()
            event = SyncEvent(time.time(), self._trigger, result)  # the sync is done, whatever the notifications do
            if self._sync._notifications:
                self._notify()
                self._publish()  # what this cycle pushed before the notifications had started: the first push of a run
            self.last_synced, self.last_trigger, self.postponed = time.time(), self._trigger, None
        except BotoCoreError as e:
            # Being offline is a normal state: local reads and writes carry on, and the next cycle tries again.
            self._postpone(e, "AWS could not be reached")
        except ClientError as e:
            if not is_transient(e):
                raise
            # So is being refused for a reason that passes, e.g. throttling or credentials that are being renewed.
            self._postpone(e, "AWS refused the request for now")
        finally:
            self.syncing = False
        # Outside the handlers above: what the application's function raises is its own fault, not AWS being away.
        if event is not None and self._sync._on_sync is not None:
            self._sync._on_sync(event)

    def _postpone(self, error: Exception, why: str) -> None:
        """The cycle did not get done for a reason that passes: note it for the status, and warn. The next cycle tries again."""
        self.postponed = error
        log.warning(f"sync postponed, {why}: {error}")

    # waiting

    def wake(self, trigger: Trigger) -> None:
        """End the wait for something to sync, because of this (called on any thread)."""
        self._wake_trigger = trigger
        self._wake.set()

    def _wait(self) -> None:
        """Wait for a peer's notification, the application's request, a local change, or the poll interval, and note which it was."""
        started = time.monotonic()
        self._trigger = "poll"  # unless something ends the wait before the interval has passed
        # The interval is read each time round: the application can change it (Sync.poll_s) during the wait.
        while not self._stop_event.is_set() and (left := started + self._sync.poll_s - time.monotonic()) > 0:
            self._hello()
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

    # notifications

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

    def _on_message(self, message: dict[str, Any]) -> None:
        """
        A notification has arrived (on the subscriber's thread): wake the thread if another replica has pushed.

        The first of this replica's own says that its notifications arrive from here on, which wakes the thread too:
        what the peers pushed before that, they told a replica that was not listening yet (see _hello()).
        """
        if message.get("replica") != self._sync.replica:
            if "key" in message:  # a push, not a peer asking for its own notification
                self.wake("notification")
        elif not self._listening:
            self._listening = True
            self.wake("start")

    def _hello(self) -> None:
        """
        Publish a notification for this replica itself, until one has arrived.

        A subscriber only gets what is published after it has subscribed, which a replica does in its first run
        (awsimple's Sub, on a thread of its own), and nothing says when that is done. So what a peer pushed in the
        meantime would only be found at the next poll. A notification of its own that arrives is the proof that the
        peers' arrive too, and the sync it causes finds what they pushed before. One that does not arrive was
        published too early, so it is asked for again, less and less often, and after about two minutes no more:
        the polling finds the changes then, as it does without notifications.
        """
        if self._pub is None or self._sub is None or self._listening or self._hello_s > _HELLO_LAST_S or time.monotonic() < self._hello_at:
            return
        self._pub.publish({"replica": self._sync.replica})
        self._hello_at = time.monotonic() + self._hello_s
        self._hello_s *= 2
        if self._hello_s > _HELLO_LAST_S:
            log.warning("no notification of this replica's own has arrived, so those of its peers may not either: their changes are found by polling")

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
