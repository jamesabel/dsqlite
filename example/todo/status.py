"""The sync status line: how the syncing is doing, in words."""

from botocore.exceptions import BotoCoreError

from dsqlite import SyncStatus, Trigger

from .times import ago

WAITING = "changes waiting to be sent"

# What made the syncing sync (dsqlite's Trigger), as the status line says it.
TRIGGERS: dict[Trigger, str] = {
    "start": "at startup",
    "poll": "scheduled check",
    "notification": "a change on another computer",
    "local": "a change on this computer",
    "manual": "manual sync",
}


def last_sync(status: SyncStatus) -> str:
    """How long ago the last sync was and what it was for, e.g. "5 minutes ago (manual sync)". The status must have one."""
    trigger = f" ({TRIGGERS[status.last_trigger]})" if status.last_trigger is not None else ""
    return f"{ago(status.last_synced)}{trigger}"


def status_text(status: SyncStatus) -> str:
    """
    One line that says how the syncing is doing (dsqlite's ``Sync.status``): stopped and why, syncing now, how long
    ago it last synced and what for (a scheduled check, a change here or on another computer, or a manual sync), what
    postponed it, and whether this computer has changes that the others do not have yet.
    """
    if not status.running:
        text = "Syncing has stopped" if status.problem is None else f"Syncing has stopped: {status.problem!r}"
    elif status.syncing:
        text = "Syncing…"
    elif status.problem is not None:
        # The syncing carries on by itself: it tries again at each poll.
        retry = "Offline, will retry (AWS could not be reached)" if isinstance(status.problem, BotoCoreError) else "Will retry (AWS refused the request for now)"
        last = "not synced yet" if status.last_synced is None else f"last synced {last_sync(status)}"
        text = f"{retry}, {last}"
    elif status.last_synced is None:
        text = "Starting to sync…"
    else:
        text = f"Synced {last_sync(status)}"  # e.g. "Synced just now (manual sync)", "Synced 2 minutes ago (scheduled check)"
    return f"{text}, {WAITING}" if status.unpushed else text
