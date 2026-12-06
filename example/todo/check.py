"""The check of the local database against the bucket, made in the background: the window must not wait for S3."""

import logging
import threading

from awsimple import AWSimpleException
from botocore.exceptions import BotoCoreError, ClientError

from dsqlite import CheckResult, DSQLiteError, Sync

from .constants import APPLICATION_NAME

log = logging.getLogger(APPLICATION_NAME)


class DatabaseCheck(threading.Thread):
    """
    A thread that checks the list once (Sync.check()): the local database, and the bucket against it. If the bucket
    can not be asked (offline, or it does not exist), the local database is checked alone, and ``problem`` is why.

    :param sync: the sync of the list
    """

    def __init__(self, sync: Sync) -> None:
        super().__init__(name="todo database check", daemon=True)
        self._sync = sync
        self.result: CheckResult | None = None  # what the check found, once it is done
        self.problem: Exception | None = None  # why the bucket was not checked, if it was not

    def run(self) -> None:
        """Check, and keep what was found."""
        try:
            self.result = self._sync.check()
        except (BotoCoreError, ClientError, AWSimpleException, DSQLiteError) as e:
            log.info(f"the bucket was not checked: {e!r}")
            self.problem = e
            self.result = self._sync.check(bucket=False)  # no request is made


def check_text(result: CheckResult, problem: Exception | None = None) -> str:
    """What a check found, in words for the user."""
    lines = ["No inconsistencies were found."] if result.ok else [f"{len(result.issues)} inconsistencies were found:", *(f"• {issue}" for issue in result.issues)]
    lines.append("")
    if result.bucket:
        lines.append(f"Checked {result.rows} items on this computer against {result.changes} changes in {result.objects} objects of the bucket.")
    else:
        lines.append(f"Checked {result.rows} items on this computer. The bucket was not checked: {problem!r}")
    if result.unpushed or result.unpulled:
        lines.append(f"Not synced yet: {result.unpushed} changes of this computer to send, {result.unpulled} objects of other computers to receive.")
    return "\n".join(lines)


def check_summary(result: CheckResult, problem: Exception | None = None) -> str:
    """What a check found, in one line for the log."""
    summary = "No inconsistencies were found" if result.ok else f"{len(result.issues)} inconsistencies were found: {'; '.join(str(issue) for issue in result.issues)}"
    return summary if result.bucket else f"{summary} (the bucket was not checked: {problem!r})"
