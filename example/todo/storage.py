"""What the list holds in the bucket, measured in the background: the window must not wait for S3."""

import logging
import threading
import time

from awsimple import AWSimpleException
from botocore.exceptions import BotoCoreError, ClientError

from dsqlite import BucketNotFoundError, Stored, Sync

from .constants import APPLICATION_NAME

CHECK_S = 2.0  # seconds between looking whether this computer has transferred anything since the last measurement
MEASURE_S = 600.0  # seconds between measurements when it has not: other computers write to the bucket too

log = logging.getLogger(APPLICATION_NAME)


class StorageMeter(threading.Thread):
    """
    A thread that keeps ``stored`` up to date: what the list holds in the bucket, or None until the first
    measurement. It measures at the start, after each transfer of this computer's syncing (an upload adds to the
    bucket, and a download means another computer has added to it), and every MEASURE_S. A measurement is a bucket
    listing, which is an S3 request, so it does not measure more often than that.

    :param sync: the sync of the list, which is asked (Sync.stored())
    """

    def __init__(self, sync: Sync) -> None:
        super().__init__(name="todo storage meter", daemon=True)
        self._sync = sync
        self._stopping = threading.Event()
        self.stored: Stored | None = None

    def run(self) -> None:
        """Measure when there is a reason to, until stopped."""
        measured_transfers = -1  # the transfers at the last measurement: none yet
        due = time.monotonic()
        while not self._stopping.is_set():
            usage = self._sync.usage
            transfers = usage.uploads + usage.downloads
            if transfers != measured_transfers or time.monotonic() >= due:
                self.measure()
                measured_transfers, due = transfers, time.monotonic() + MEASURE_S
            self._stopping.wait(CHECK_S)

    def measure(self) -> None:
        """Ask S3 once. If it can not be asked (offline, or the bucket does not exist), what was measured before stays."""
        try:
            self.stored = self._sync.stored()
        except (BotoCoreError, ClientError, AWSimpleException, BucketNotFoundError) as e:
            log.info(f"the storage of the list was not measured: {e!r}")

    def stop(self) -> None:
        """End the thread and wait for it."""
        self._stopping.set()
        if self.is_alive():
            self.join()
