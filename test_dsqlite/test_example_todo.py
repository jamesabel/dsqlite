"""
Tests of the todo list example (the example/todo package).

The example's dependencies are in the "example" dependency group, which is not part of the default install, so these
tests are skipped unless it is installed (`uv sync --group example`).

Every test in this file is AI-generated (Claude Code); its private helpers and constants are covered by this note.
"""

import getpass
import logging
import os
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from awsimple import S3Access, S3BucketAlreadyExistsNotOwnedByYou
from botocore.exceptions import ClientError

from dsqlite import SchemaMismatchError, Stored, Sync, SyncEvent, SyncResult, SyncStatus, Trigger, Usage

from .helpers import client_error, make_database, offline_error, wait_for

platformdirs = pytest.importorskip("platformdirs")
pytest.importorskip("balsa")
humanize = pytest.importorskip("humanize")
pytest.importorskip("pref")
pytest.importorskip("PySide6")

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")  # no display is needed, and no window appears

from PySide6.QtCore import QPoint, Qt  # noqa: E402
from PySide6.QtGui import QColor, QIcon, QPalette  # noqa: E402
from PySide6.QtTest import QTest  # noqa: E402
from PySide6.QtWidgets import QApplication, QCheckBox, QDialog, QDialogButtonBox, QMessageBox, QPushButton  # noqa: E402

_REPOSITORY = Path(__file__).parent.parent
sys.path.insert(0, str(_REPOSITORY))  # the example is a package in the repository (example.todo), not an installed one

from example.todo.app import make_icon, make_tray  # noqa: E402
from example.todo.bucket import create_bucket  # noqa: E402
from example.todo.constants import APPLICATION_AUTHOR, APPLICATION_NAME, DEFAULT_POLL_S, MAX_POLL_S, MIN_POLL_S  # noqa: E402
from example.todo.dialogs import HistoryDialog, ItemDialog, PreferencesDialog  # noqa: E402
from example.todo.instance import INSTANCE_NAME, SingleInstance  # noqa: E402
from example.todo.logs import log_uncaught_exception  # noqa: E402
from example.todo.preferences import TodoPreferences, default_database_file, load_preferences  # noqa: E402
from example.todo.session import Session  # noqa: E402
from example.todo.status import status_text  # noqa: E402
from example.todo.store import TodoStore  # noqa: E402
from example.todo.sync_log import Entry, SyncLog  # noqa: E402
from example.todo.times import ago, day_and_time, exact, now  # noqa: E402
from example.todo.usage import STORAGE_PRICE, TIER1_REQUEST_PRICE, TIER2_REQUEST_PRICE, TRANSFER_OUT_PRICE, UsageRow, format_cost, usage_rows  # noqa: E402
from example.todo.window import TodoWindow  # noqa: E402

# What a process running this does must reach neither its stdout nor its stderr. Arguments: the repository, the log directory.
_QUIET_SCRIPT = """
import logging
import sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])

from example.todo.logs import init_logging

init_logging(Path(sys.argv[2]))

from PySide6.QtCore import qWarning

print("written to stdout")
print("written to stderr", file=sys.stderr)
logging.getLogger("somewhere").warning("a logged warning")
qWarning("a Qt warning")
"""


def _access_denied() -> ClientError:
    """AWS refusing to create a bucket."""
    return client_error("AccessDenied", 403, "CreateBucket")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.fixture(scope="module")
def application() -> QApplication:
    """The one QApplication of the process."""
    existing = QApplication.instance()
    return existing if isinstance(existing, QApplication) else QApplication([])


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.fixture
def preferences(tmp_path: Path) -> TodoPreferences:
    """Preferences, stored under tmp_path, that name a bucket which does not exist."""
    stored = load_preferences(tmp_path / "config")
    stored.bucket = f"dsqlite-test-{uuid.uuid4().hex}"
    stored.database_file = str(tmp_path / "todo.sqlite")
    return stored


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.fixture
def window(application: QApplication, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch, thread_failure_expected: None) -> Iterator[TodoWindow]:
    """The todo window, after its syncing has stopped because the bucket of the preferences does not exist."""
    # No test may open a real message box, which would wait for an answer for ever: unless a test says otherwise, the
    # offer to create the bucket is declined.
    monkeypatch.setattr(QMessageBox, "question", lambda parent, title, text: QMessageBox.StandardButton.No)
    todo_window = TodoWindow(preferences, QIcon())
    todo_window._timer.stop()  # the tests call refresh() themselves
    try:
        wait_for(lambda: todo_window._sync.failure is not None)
        # The syncing may have stopped before or after the window first refreshed itself, so the window may or may
        # not have asked about the bucket already (and been declined, above). Either way the test starts with a
        # failure that has not been shown, and its first refresh() asks.
        todo_window._failure_shown = False
        yield todo_window
    finally:
        todo_window.close_session()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_default_database_file_is_in_the_platform_data_directory() -> None:
    path = default_database_file("groceries")
    assert path == platformdirs.user_data_path(APPLICATION_NAME, APPLICATION_AUTHOR) / "groceries.sqlite"
    assert path.is_absolute()
    assert path.parent != Path.home() / ".dsqlite_todo"  # the location before platformdirs was used


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_store_adds_edits_finishes_and_deletes_items(tmp_path: Path) -> None:
    db = make_database(tmp_path)
    try:
        store = TodoStore(db)
        store.add("milk", "two litres", "ann")
        (item,) = store.items()
        assert (item.title, item.description, item.assignee, item.finished) == ("milk", "two litres", "ann", None)
        store.edit(item.id, "oat milk", "one litre", "bob")
        store.set_finished(item.id, True)
        (item,) = store.items()
        assert (item.title, item.description, item.assignee) == ("oat milk", "one litre", "bob")
        assert item.finished is not None
        store.set_finished(item.id, False)
        assert store.items()[0].finished is None
        store.delete(item.id)
        assert store.items() == []
    finally:
        db.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_times_are_stored_as_utc_and_shown_in_words() -> None:
    assert now().endswith("+00:00")
    assert ago(None) == day_and_time(None) == exact(None) == ""  # a time that is not there
    current = time.time()

    def stored(seconds_ago: float) -> str:
        return datetime.fromtimestamp(current - seconds_ago, UTC).isoformat(timespec="seconds")

    # as stored (text) and as seconds since the epoch alike
    assert ago(now()) == ago(current) == "just now"
    assert ago(current - 1) == ago(current - 59) == "just now"  # no count of seconds, which would change every second
    assert ago(current - 61) == "a minute ago"
    assert ago(stored(300)) == ago(current - 300) == "5 minutes ago"
    assert ago(stored(2 * 86400)) == "2 days ago"
    assert ago(current + 3600) == "just now"  # written by a computer whose clock is ahead: not "an hour from now"
    midday = datetime.now().replace(hour=12, minute=0, second=0, microsecond=0).timestamp()  # local time
    assert day_and_time(midday) == "today 12:00:00"
    assert day_and_time(midday - 86400) == "yesterday 12:00:00"
    assert day_and_time(datetime.fromtimestamp(midday, UTC).isoformat()) == "today 12:00:00"  # stored as UTC, shown as local
    assert exact(midday) == f"{datetime.now():%Y-%m-%d} 12:00:00"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_create_bucket_creates_the_bucket_and_accepts_one_that_already_exists(preferences: TodoPreferences) -> None:
    assert not S3Access(preferences.bucket).bucket_exists()
    assert create_bucket(preferences) is None
    assert S3Access(preferences.bucket).bucket_exists()
    assert create_bucket(preferences) is None  # e.g. another computer created it in the meantime


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize(
    ("failure", "said"),
    [
        (S3BucketAlreadyExistsNotOwnedByYou("taken"), "another AWS account"),  # the bucket already exists, and is someone else's
        (_access_denied(), "AccessDenied: AccessDenied"),
        (offline_error(), "Could not connect"),
        (RuntimeError("no region given"), "no region given"),
    ],
)
def test_create_bucket_says_why_the_bucket_was_not_created(preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch, failure: Exception, said: str) -> None:
    def fail(self: S3Access) -> bool:
        raise failure

    monkeypatch.setattr(S3Access, "create_bucket", fail)
    problem = create_bucket(preferences)
    assert problem is not None
    assert said in problem
    assert preferences.bucket in problem


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_window_creates_the_missing_bucket_when_the_user_agrees_and_syncs_again(window: TodoWindow, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch) -> None:
    questions: list[str] = []

    def agree(parent: Any, title: str, text: str) -> QMessageBox.StandardButton:
        questions.append(text)
        return QMessageBox.StandardButton.Yes

    monkeypatch.setattr(QMessageBox, "question", agree)
    window.refresh()
    assert len(questions) == 1
    assert preferences.bucket in questions[0]
    s3 = S3Access(preferences.bucket)
    assert s3.bucket_exists()
    window._store.add("milk", "", "")
    wait_for(lambda: len(s3.keys(f"{preferences.list_name}/changes/")) > 0)  # the new session has pushed the item
    assert window._sync.failure is None
    window.refresh()
    assert len(questions) == 1


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_window_leaves_the_bucket_missing_when_the_user_declines(window: TodoWindow, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch) -> None:
    questions: list[str] = []

    def decline(parent: Any, title: str, text: str) -> QMessageBox.StandardButton:
        questions.append(text)
        return QMessageBox.StandardButton.No

    monkeypatch.setattr(QMessageBox, "question", decline)
    window.refresh()
    window.refresh()
    assert len(questions) == 1  # asked once, not on every refresh
    assert not S3Access(preferences.bucket).bucket_exists()
    window._store.add("milk", "", "")  # the list still works locally
    window.refresh()
    assert [item.title for item in window._items] == ["milk"]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_window_shows_why_the_bucket_was_not_created(window: TodoWindow, monkeypatch: pytest.MonkeyPatch) -> None:
    shown: list[str] = []

    def fail(self: S3Access) -> bool:
        raise _access_denied()

    monkeypatch.setattr(S3Access, "create_bucket", fail)
    monkeypatch.setattr(QMessageBox, "question", lambda parent, title, text: QMessageBox.StandardButton.Yes)
    monkeypatch.setattr(QMessageBox, "warning", lambda parent, title, text: shown.append(text))
    window.refresh()
    assert len(shown) == 1
    assert "AccessDenied" in shown[0]
    assert window._sync.failure is not None  # syncing was not started again


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_an_uncaught_exception_is_logged_as_an_error(caplog: pytest.LogCaptureFixture) -> None:
    try:
        raise ZeroDivisionError("a fault")
    except ZeroDivisionError as e:
        log_uncaught_exception(type(e), e, e.__traceback__)
    records = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert [record.getMessage() for record in records] == ["ZeroDivisionError: a fault"]
    assert records[0].exc_info is not None
    caplog.clear()  # the error is what this test is for (see the no_error_logs fixture)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_logging_writes_to_the_log_file_and_nothing_to_stdout_or_stderr(tmp_path: Path) -> None:
    script = tmp_path / "quiet.py"
    script.write_text(_QUIET_SCRIPT)
    log_directory = tmp_path / "log"
    process = subprocess.run([sys.executable, str(script), str(_REPOSITORY), str(log_directory)], capture_output=True, text=True, timeout=120)
    assert process.returncode == 0
    assert process.stdout == ""
    assert process.stderr == ""
    logged = (log_directory / f"{APPLICATION_NAME}.log").read_text()
    for line in ("written to stdout", "written to stderr", "a logged warning", "Qt: a Qt warning"):
        assert line in logged


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_package_runs_as_a_module() -> None:
    # Importing __main__ under another name imports every module of the application without starting it.
    process = subprocess.run([sys.executable, "-c", "import example.todo.__main__"], cwd=_REPOSITORY, capture_output=True, text=True, timeout=120)
    assert (process.returncode, process.stdout, process.stderr) == (0, "", "")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_application_author_is_the_local_user() -> None:
    assert getpass.getuser() == APPLICATION_AUTHOR


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_poll_interval_is_a_preference_with_the_applications_own_default(window: TodoWindow, preferences: TodoPreferences) -> None:
    assert preferences.poll_s == DEFAULT_POLL_S == 60
    assert window._sync.poll_s == 60
    dialog = PreferencesDialog(window, preferences)
    assert (dialog.poll_interval.value(), dialog.poll_unit.currentText(), dialog.poll_s()) == (60, "seconds", 60)
    dialog.poll_interval.setValue(1)  # below what can be entered
    assert dialog.poll_interval.value() == MIN_POLL_S
    dialog.poll_interval.setValue(300)
    dialog.accept()
    assert preferences.poll_s == 300
    assert load_preferences(Path(preferences.config_dir)).poll_s == 300  # stored
    window._restart_session()
    assert window._sync.poll_s == 300
    wait_for(lambda: window._sync.failure is not None)  # the bucket still does not exist, which ends this session's syncing too


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_preferences_give_the_database_path_and_the_profile_name(preferences: TodoPreferences, tmp_path: Path) -> None:
    assert preferences.database_path() == tmp_path / "todo.sqlite"
    assert preferences.profile_name() is None
    preferences.database_file = ""
    preferences.list_name = "groceries"
    preferences.aws_profile = "work"
    assert preferences.database_path() == default_database_file("groceries")
    assert preferences.profile_name() == "work"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_sizes_and_costs_are_formatted_for_display() -> None:
    sizes = [UsageRow("", 0, size, 0.0).cells()[2] for size in (0, 999, 1500, 2_500_000, 3_000_000_000)]
    assert sizes == ["0 Bytes", "999 Bytes", "1.5 kB", "2.5 MB", "3.0 GB"]
    assert format_cost(0.0000054) == "$0.000005"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_usage_rows_give_the_number_size_and_cost_of_the_transfers() -> None:
    usage = Usage(uploads=2, uploaded_bytes=1500, downloads=1, downloaded_bytes=2**30, tier1_requests=5, tier2_requests=3)
    uploads, downloads, listings, upload_checks, total, storage = usage_rows(usage)
    assert (uploads.number, uploads.size, uploads.cost) == (2, 1500, pytest.approx(2 * TIER1_REQUEST_PRICE))
    assert (downloads.number, downloads.size, downloads.cost) == (1, 2**30, pytest.approx(TIER2_REQUEST_PRICE + 2**30 * TRANSFER_OUT_PRICE))
    assert (listings.name, listings.number, listings.size, listings.cost) == ("Bucket listings", 3, None, pytest.approx(3 * TIER1_REQUEST_PRICE))
    assert (upload_checks.name, upload_checks.number, upload_checks.size, upload_checks.cost) == ("Upload checks", 2, None, pytest.approx(2 * TIER2_REQUEST_PRICE))
    assert (total.number, total.size) == (8, 1500 + 2**30)
    assert total.cost == pytest.approx(5 * TIER1_REQUEST_PRICE + 3 * TIER2_REQUEST_PRICE + 2**30 * TRANSFER_OUT_PRICE)
    assert uploads.cells() == ("Uploads", "2", "1.5 kB", "$0.000010")
    assert listings.cells()[2] == ""
    assert storage.cells() == ("Storage, per month", "", "", "")  # not measured yet


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_usage_rows_give_the_monthly_cost_of_what_the_bucket_holds_apart_from_the_total() -> None:
    usage = Usage(uploads=1, uploaded_bytes=10, tier1_requests=1)
    without = usage_rows(usage)
    *rows, total, storage = usage_rows(usage, Stored(objects=3, size=2**30))
    assert (storage.number, storage.size, storage.cost) == (3, 2**30, pytest.approx(2**30 * STORAGE_PRICE))
    assert storage.cells() == ("Storage, per month", "3", "1.1 GB", "$0.023000")
    assert [*rows, total] == without[:-1]  # a monthly rate is not added to what the syncing has cost
    assert usage_rows(usage, Stored())[-1].cells()[1:] == ("0", "0 Bytes", "$0.000000")  # measured, and empty


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_window_shows_the_usage_of_every_session(window: TodoWindow, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch) -> None:
    before = window.usage()
    assert before.tier1_requests >= 1  # the listing that found no bucket was a request
    assert before.uploads == 0
    monkeypatch.setattr(QMessageBox, "question", lambda parent, title, text: QMessageBox.StandardButton.Yes)
    window.refresh()  # creates the bucket and starts a new session
    window._store.add("milk", "", "")
    wait_for(lambda: window.usage().uploads == 3)  # the schema, this replica's registration and the item
    usage = window.usage()
    assert usage.tier1_requests > before.tier1_requests  # the closed session's requests are still counted
    assert usage.uploaded_bytes > 0
    window.refresh()
    cells = window._usage_tab.cells()
    assert [row[0] for row in cells] == ["Uploads", "Downloads", "Bucket listings", "Upload checks", "Total", "Storage, per month"]
    assert cells[0][1:3] == ["3", humanize.naturalsize(usage.uploaded_bytes)]
    assert cells[4][3].startswith("$")
    # The bucket holds what was uploaded: the storage is measured in the background after the uploads.
    wait_for(lambda: window._session.storage.stored == Stored(objects=3, size=usage.uploaded_bytes))
    window.refresh()
    assert window._usage_tab.cells()[5][1:3] == ["3", humanize.naturalsize(usage.uploaded_bytes)]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_storage_is_not_known_while_the_bucket_can_not_be_asked(window: TodoWindow) -> None:
    meter = window._session.storage
    meter.measure()  # the bucket of the window fixture does not exist
    assert meter.stored is None
    window.refresh()
    assert window._usage_tab.cells()[5] == ["Storage, per month", "", "", ""]
    meter.stop()
    assert not meter.is_alive()
    meter.stop()  # stopping again is harmless


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_preferences_dialog_requires_a_bucket_and_a_list_name_and_stores_what_was_entered(application: QApplication, preferences: TodoPreferences) -> None:
    dialog = PreferencesDialog(None, preferences)
    ok = dialog.findChild(QDialogButtonBox).button(QDialogButtonBox.StandardButton.Ok)
    assert ok.isEnabled()
    dialog.bucket.setText(" ")
    assert not ok.isEnabled()
    dialog.bucket.setText(" another-bucket ")
    dialog.list_name.setText("a/b")
    assert not ok.isEnabled()
    dialog.list_name.setText("groceries")
    assert ok.isEnabled()
    assert dialog.database_file.placeholderText() == str(default_database_file("groceries"))
    dialog.aws_profile.setText("work")
    dialog.accept()
    assert (preferences.bucket, preferences.list_name, preferences.aws_profile) == ("another-bucket", "groceries", "work")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_item_dialog_requires_a_title(window: TodoWindow) -> None:
    dialog = ItemDialog(window)
    ok = dialog.findChild(QDialogButtonBox).button(QDialogButtonBox.StandardButton.Ok)
    assert dialog.windowTitle() == "Add item"
    assert not ok.isEnabled()
    dialog.title.setText(" milk ")
    dialog.assignee.setText("ann")
    assert ok.isEnabled()
    assert dialog.values() == ("milk", "", "ann")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_history_dialog_lists_the_writes_of_an_item_and_restores_one(window: TodoWindow) -> None:
    window._store.add("milk", "", "ann")
    (item,) = window._store.items()
    window._store.edit(item.id, "oat milk", "", "bob")
    assert ItemDialog(window, item).windowTitle() == "Edit item"
    dialog = HistoryDialog(window, window._sync, item.id, window._preferences)
    table = dialog._table
    assert [table.horizontalHeaderItem(column).text() for column in range(table.columnCount())] == list(HistoryDialog.HEADERS)
    assert [[table.item(row, column).text() for column in (1, 2, 3, 4)] for row in range(table.rowCount())] == [
        ["this computer", "written", "oat milk", "bob"],  # newest first
        ["this computer", "written", "milk", "ann"],
    ]
    table.selectRow(1)
    dialog._restore()
    assert window._store.items()[0].title == "milk"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_window_lists_the_items_and_the_buttons_act_on_the_selected_one(window: TodoWindow) -> None:
    window._store.add("milk", "two litres", "ann")
    window.refresh()
    assert [window._table.item(0, column).text() for column in (1, 2, 3)] == ["milk", "two litres", "ann"]
    assert window.selected() is None
    window._table.cellClicked.emit(0, 1)  # as a click in the row, which selects it
    window.toggle_finished()
    assert window._items[0].finished is not None
    assert window._table.item(0, 1).font().strikeOut()
    assert window.selected() == window._items[0]  # the selection is kept
    window.toggle_finished()
    assert window._items[0].finished is None
    window.delete()
    assert window._items == []


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_tray_menu_has_what_the_window_can_do(window: TodoWindow) -> None:
    quits: list[bool] = []
    tray = make_tray(make_icon(), window, lambda: quits.append(True))
    actions = {action.text(): action for action in tray.contextMenu().actions()}
    assert list(actions) == ["Show / hide", "Add item", "Preferences", "Quit"]
    actions["Quit"].trigger()
    assert quits == [True]
    assert not window.isVisible()
    actions["Show / hide"].trigger()
    assert window.isVisible()
    actions["Show / hide"].trigger()
    assert not window.isVisible()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_notifications_are_always_on_and_not_a_preference(window: TodoWindow, preferences: TodoPreferences) -> None:
    assert window._sync._notifications is True
    assert not hasattr(preferences, "notifications")
    assert PreferencesDialog(None, preferences).findChildren(QCheckBox) == []


def _highlighted(window: TodoWindow) -> list[bool]:
    """Whether each row of the items table is drawn as the selected one: every cell in the highlight colour, the empty last column included."""
    table = window._table
    highlight = table.palette().brush(QPalette.ColorRole.Highlight)
    rows = [[table.item(row, column).background() == highlight for column in range(table.columnCount())] for row in range(table.rowCount())]
    assert all(len(set(row)) == 1 for row in rows)  # a row is highlighted whole or not at all
    return [row[0] for row in rows]


def _checked(window: TodoWindow) -> list[bool]:
    """Whether the box of each row of the items table is checked."""
    return [window._table.item(row, 0).checkState() == Qt.CheckState.Checked for row in range(window._table.rowCount())]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_selected_item_is_the_one_whose_box_is_checked(window: TodoWindow) -> None:
    window._store.add("milk", "", "")
    window._store.add("eggs", "", "")
    window.refresh()
    # The two were added in the same second: they are listed by their time, to the second, and then by their id, so
    # they are named by where they are listed.
    first, second = window._items
    assert window.selected() is None
    assert _checked(window) == [False, False]
    window._table.item(1, 0).setCheckState(Qt.CheckState.Checked)  # as the user checking the box
    assert window.selected() == second
    assert _checked(window) == [False, True]
    assert _highlighted(window) == [False, True]  # the row is highlighted too
    window._table.item(0, 0).setCheckState(Qt.CheckState.Checked)  # checking another box moves the selection
    assert window.selected() == first
    assert _checked(window) == [True, False]
    window._table.cellClicked.emit(1, 2)  # as a click anywhere else in a row
    assert window.selected() == second
    assert _checked(window) == [False, True]
    window._table.setCurrentCell(0, 2)  # as moving with the keyboard
    assert window.selected() == first
    window._table.item(0, 0).setCheckState(Qt.CheckState.Unchecked)  # unchecking selects nothing
    assert window.selected() is None
    assert _checked(window) == [False, False]
    assert _highlighted(window) == [False, False]
    window.delete()  # nothing is selected, so nothing is deleted
    assert len(window._items) == 2
    window._table.item(1, 0).setCheckState(Qt.CheckState.Checked)
    window._store.add("bread", "", "")
    window.refresh()
    assert window.selected() == second  # kept when the table is filled again
    window.delete()
    assert window.selected() is None
    assert sorted(item.title for item in window._items) == sorted([first.title, "bread"])  # the selected one is gone


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_an_empty_last_column_takes_the_width_that_is_left(window: TodoWindow) -> None:
    table = window._table
    headers = [table.horizontalHeaderItem(column).text() for column in range(table.columnCount())]
    assert headers == ["", "Title", "Description", "Assignee", "Created", "Modified", "Finished", ""]
    assert table.horizontalHeader().stretchLastSection()
    window._store.add("milk", "", "")
    window.refresh()
    assert table.item(0, table.columnCount() - 1).text() == ""  # an empty cell, which a highlight of the row covers
    assert table.columnWidth(0) < table.columnWidth(6)  # the box column is only as wide as the box
    usage_table = window._usage_tab._table
    usage_headers = [usage_table.horizontalHeaderItem(column).text() for column in range(usage_table.columnCount())]
    assert usage_headers == ["", "Number", "Size", "Estimated cost", ""]  # the usage table has one as well
    assert usage_table.horizontalHeader().stretchLastSection()
    assert all(len(row) == 4 for row in window._usage_tab.cells())
    assert not HistoryDialog(window, window._sync, "no item", window._preferences)._table.horizontalHeader().stretchLastSection()  # a table that asks for none has none


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_buttons_that_act_on_the_selected_item_are_enabled_only_when_one_is_selected(window: TodoWindow) -> None:
    def enabled() -> dict[str, bool]:
        return {button.text(): button.isEnabled() for button in window.findChildren(QPushButton)}

    window.refresh()
    # Sync is disabled as well: the syncing of the window fixture has stopped, so there is nothing to ask of it.
    nothing_selected = {"Add": True, "Edit": False, "Finish / reopen": False, "Delete": False, "History": False, "Sync": False, "DB check": True, "Clear": True, "Preferences": True}
    assert enabled() == nothing_selected  # an empty list
    window._store.add("milk", "", "")
    window.refresh()
    assert enabled() == nothing_selected  # an item, not selected
    window._table.item(0, 0).setCheckState(Qt.CheckState.Checked)
    assert enabled() == {**dict.fromkeys(nothing_selected, True), "Sync": False}
    window._table.item(0, 0).setCheckState(Qt.CheckState.Unchecked)
    assert enabled() == nothing_selected
    window._table.item(0, 0).setCheckState(Qt.CheckState.Checked)
    window.delete()  # the selected item is gone, so nothing is selected
    assert enabled() == nothing_selected


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_items_table_has_no_lines_between_its_cells(window: TodoWindow) -> None:
    assert not window._table.showGrid()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_selected_row_is_drawn_as_one_band_in_every_table(window: TodoWindow) -> None:
    # The Windows 11 style otherwise draws a vertical bar in each cell of a selected row. What is drawn can only be
    # seen on that platform, so this checks that each table has the style that replaces it.
    tables = [window._table, window._usage_tab._table, HistoryDialog(window, window._sync, "no item", window._preferences)._table]
    for table in tables:
        assert "QTableView::item:selected" in table.styleSheet()
        assert "palette(highlight)" in table.styleSheet()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_window_is_restored_to_where_it_was(window: TodoWindow, preferences: TodoPreferences) -> None:
    usage_table = window._usage_tab._table
    assert (preferences.window_geometry, preferences.items_columns, preferences.usage_columns, preferences.window_tab) == ("", "", "", 0)  # nothing kept yet
    window.setGeometry(140, 160, 520, 333)  # within the screen, where Qt keeps a restored window
    window._tabs.setCurrentIndex(1)
    window._table.setColumnWidth(1, 211)
    window._table.setColumnWidth(6, 157)
    usage_table.setColumnWidth(3, 187)
    window.close()  # hides the window to the system tray, and keeps where it was
    assert not window.isVisible()
    stored = load_preferences(Path(preferences.config_dir))
    assert stored.window_tab == 1
    assert stored.items_columns.startswith("8:") and stored.usage_columns.startswith("5:")
    first_columns = stored.items_columns

    again = TodoWindow(stored, QIcon())  # as the next run of the application
    again._timer.stop()
    try:
        wait_for(lambda: again._sync.failure is not None)
        assert (again.geometry().width(), again.geometry().height()) == (520, 333)
        assert (again.geometry().x(), again.geometry().y()) == (140, 160)
        assert again._tabs.currentIndex() == 1
        assert (again._table.columnWidth(1), again._table.columnWidth(6)) == (211, 157)
        assert again._usage_tab._table.columnWidth(3) == 187
        assert again._table.horizontalHeader().stretchLastSection()  # the empty last column still takes what is left
        again._store.add("milk", "", "")
        again.refresh()
        assert again._table.columnWidth(1) == 211  # filling the table keeps the widths
        again._table.setColumnWidth(1, 99)
    finally:
        again.close_session()  # quitting keeps it too
    assert load_preferences(Path(preferences.config_dir)).items_columns != first_columns


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_history_dialog_is_restored_to_where_it_was(window: TodoWindow, preferences: TodoPreferences) -> None:
    window._store.add("milk", "", "ann")
    (item,) = window._store.items()
    dialog = HistoryDialog(window, window._sync, item.id, preferences)
    dialog.setGeometry(120, 130, 640, 280)
    dialog._table.setColumnWidth(3, 173)
    dialog.reject()  # closed without restoring a state
    again = HistoryDialog(window, window._sync, item.id, preferences)
    assert (again.geometry().x(), again.geometry().y(), again.geometry().width(), again.geometry().height()) == (120, 130, 640, 280)
    assert again._table.columnWidth(3) == 173
    again._table.selectRow(0)
    again._restore()  # closed by restoring a state: kept as well
    assert preferences.history_geometry and preferences.history_columns


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_column_widths_saved_of_another_number_of_columns_are_not_restored(window: TodoWindow, preferences: TodoPreferences) -> None:
    before = [window._table.columnWidth(column) for column in range(window._table.columnCount())]
    kept = window._usage_tab.saved_columns()  # of a table with five columns
    preferences.items_columns = kept
    window._restore_layout()
    assert [window._table.columnWidth(column) for column in range(window._table.columnCount())] == before


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_poll_interval_is_entered_in_seconds_minutes_or_hours(application: QApplication, preferences: TodoPreferences) -> None:
    dialog = PreferencesDialog(None, preferences)
    assert [dialog.poll_unit.itemText(index) for index in range(dialog.poll_unit.count())] == ["seconds", "minutes", "hours"]
    dialog.poll_interval.setValue(90)
    dialog.poll_unit.setCurrentText("minutes")  # the number is kept: 90 minutes
    assert (dialog.poll_interval.value(), dialog.poll_s()) == (90, 90 * 60)
    dialog.poll_unit.setCurrentText("hours")  # 90 hours is more than can be entered
    assert (dialog.poll_interval.value(), dialog.poll_s()) == (24, MAX_POLL_S)
    dialog.poll_interval.setValue(0)
    assert dialog.poll_interval.value() == 1  # at least one of a unit longer than the shortest interval
    dialog.poll_interval.setValue(2)
    dialog.accept()
    assert (preferences.poll_s, preferences.poll_unit) == (2 * 60 * 60, "hours")
    again = PreferencesDialog(None, load_preferences(Path(preferences.config_dir)))
    assert (again.poll_interval.value(), again.poll_unit.currentText()) == (2, "hours")  # shown in the unit it was entered in
    preferences.poll_s = 90  # not a whole number of the stored unit, as an older version could have left it
    in_seconds = PreferencesDialog(None, preferences)
    assert (in_seconds.poll_interval.value(), in_seconds.poll_unit.currentText()) == (90, "seconds")
    preferences.poll_unit = "fortnights"  # not a unit
    unknown_unit = PreferencesDialog(None, preferences)
    assert (unknown_unit.poll_s(), unknown_unit.poll_unit.currentText()) == (90, "seconds")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_sync_button_syncs_now_and_is_disabled_while_syncing_has_stopped(window: TodoWindow, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch) -> None:
    window.refresh()
    assert not window._sync_button.isEnabled()  # the bucket does not exist, so syncing has stopped
    monkeypatch.setattr(QMessageBox, "question", lambda parent, title, text: QMessageBox.StandardButton.Yes)
    preferences.poll_s = MAX_POLL_S  # so that only the button can make the next sync happen during the test
    window._failure_shown = False
    window.refresh()  # creates the bucket and starts a new session
    assert window._sync_button.isEnabled()
    wait_for(lambda: window.usage().tier1_requests > 0)
    other_db = make_database(Path(preferences.database_file).parent, name="other")
    TodoStore(other_db).add("from another computer", "", "")
    Sync(other_db, preferences.bucket, preferences.list_name, ["todo"], poll_s=60).sync()
    window._sync_button.click()
    wait_for(lambda: [item.title for item in window._store.items()] == ["from another computer"])


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_second_instance_finds_the_first_which_is_told_of_it(application: QApplication) -> None:
    name = f"dsqlite-test-{uuid.uuid4().hex}"  # not the application's, which may be running on this computer
    assert APPLICATION_NAME in INSTANCE_NAME and APPLICATION_AUTHOR in INSTANCE_NAME  # one per application and user
    first = SingleInstance(name)
    activations: list[bool] = []
    first.activated.connect(lambda: activations.append(True))
    assert first.is_first
    for expected in (1, 2):
        second = SingleInstance(name)
        assert not second.is_first
        wait_for(lambda: application.processEvents() or len(activations) == expected)  # noqa: B023
    first.close()
    again = SingleInstance(name)  # the first has ended, so the next start is the first again
    assert again.is_first
    again.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_show_in_front_shows_a_hidden_or_minimized_window(window: TodoWindow) -> None:
    assert not window.isVisible()
    window.show_in_front()
    assert window.isVisible()
    window.showMinimized()
    assert window.isMinimized()
    window.show_in_front()
    assert window.isVisible() and not window.isMinimized()
    window.close()
    assert not window.isVisible()
    window.show_in_front()  # as when the application is started again while its window is hidden in the system tray
    assert window.isVisible()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_status_text_says_how_the_syncing_is_doing() -> None:

    at = time.time() - 120
    assert status_text(SyncStatus()) == "Syncing has stopped"
    assert status_text(SyncStatus(problem=ZeroDivisionError("a fault"))) == "Syncing has stopped: ZeroDivisionError('a fault')"
    assert status_text(SyncStatus(running=True)) == "Starting to sync…"
    assert status_text(SyncStatus(running=True, syncing=True, last_synced=at)) == "Syncing…"
    assert status_text(SyncStatus(running=True, last_synced=at)) == "Synced 2 minutes ago"
    assert status_text(SyncStatus(running=True, last_synced=at, unpushed=True)) == "Synced 2 minutes ago, changes waiting to be sent"
    assert status_text(SyncStatus(running=True, problem=offline_error())) == "Offline, will retry (AWS could not be reached), not synced yet"
    assert status_text(SyncStatus(running=True, last_synced=at, problem=offline_error())) == "Offline, will retry (AWS could not be reached), last synced 2 minutes ago"
    assert status_text(SyncStatus(running=True, last_synced=at, problem=client_error("SlowDown", 503))) == "Will retry (AWS refused the request for now), last synced 2 minutes ago"
    assert status_text(SyncStatus(unpushed=True)) == "Syncing has stopped, changes waiting to be sent"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_window_has_a_sync_status_line(window: TodoWindow, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch) -> None:
    window.refresh()
    assert window._sync_status.text().startswith("Syncing has stopped: ")  # the bucket of the window fixture does not exist
    assert "BucketNotFound" in window._sync_status.text()
    assert window._location.text() == f"s3://{preferences.bucket}/{preferences.list_name}, this computer is replica {window._sync.replica[:8]}"
    window._store.add("milk", "", "")
    window.refresh()
    assert window._sync_status.text().endswith(", changes waiting to be sent")
    monkeypatch.setattr(QMessageBox, "question", lambda parent, title, text: QMessageBox.StandardButton.Yes)
    window._failure_shown = False
    window.refresh()  # creates the bucket and starts a new session

    def synced() -> bool:
        window.refresh()
        return window._sync_status.text().startswith("Synced ") and "waiting" not in window._sync_status.text()

    wait_for(synced)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_usage_table_shows_the_names_of_its_rows_in_full_unless_the_user_set_the_widths(window: TodoWindow, preferences: TodoPreferences, application: QApplication) -> None:
    table = window._usage_tab._table
    window._tabs.setCurrentIndex(1)
    window.show()
    application.processEvents()
    assert table.columnWidth(0) >= table.fontMetrics().horizontalAdvance("Storage, per month")
    table.setColumnWidth(0, 31)
    window._tabs.setCurrentIndex(0)
    window._tabs.setCurrentIndex(1)  # shown again: fitted only the first time
    application.processEvents()
    assert table.columnWidth(0) == 31
    window.close()  # keeps the widths

    again = TodoWindow(load_preferences(Path(preferences.config_dir)), QIcon())
    again._timer.stop()
    try:
        wait_for(lambda: again._sync.failure is not None)
        again.show()
        application.processEvents()
        assert again._usage_tab._table.columnWidth(0) == 31  # the user's width, not fitted again
    finally:
        again.close_session()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_list_shows_how_long_ago_and_keeps_up_with_the_time(window: TodoWindow, monkeypatch: pytest.MonkeyPatch) -> None:
    window._store.add("milk", "", "")
    window.refresh()
    (item,) = window._items
    created, modified, finished = (window._table.item(0, column) for column in (4, 5, 6))
    assert (created.text(), modified.text(), finished.text()) == ("just now", "just now", "")
    assert created.toolTip() == exact(item.created) and len(created.toolTip()) == len("2026-12-05 12:00:00")  # the date and time themselves
    assert finished.toolTip() == ""
    window._table.item(0, 0).setCheckState(Qt.CheckState.Checked)
    # Ten minutes later nothing has been written, and the list says so.
    real_now = datetime.now
    later = type("Later", (datetime,), {"now": classmethod(lambda cls, tz=None: real_now(tz) + timedelta(minutes=10))})
    monkeypatch.setattr("example.todo.times.datetime", later)

    window.refresh()
    assert [window._table.item(0, column).text() for column in (4, 5, 6)] == ["10 minutes ago", "10 minutes ago", ""]
    assert window.selected() == item  # the selection is kept when the texts change


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_history_shows_the_day_and_time_of_each_write(window: TodoWindow, preferences: TodoPreferences) -> None:
    window._store.add("milk", "", "ann")
    (item,) = window._store.items()
    window._store.set_finished(item.id, True)
    dialog = HistoryDialog(window, window._sync, item.id, preferences)
    whens = [dialog._table.item(row, 0).text() for row in range(2)]
    assert all(when.startswith("today ") and len(when) == len("today 12:00:00") for when in whens)
    assert dialog._table.item(0, 5).text().startswith("today ")  # when it was finished
    assert dialog._table.item(1, 5).text() == ""


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_status_line_does_not_change_every_second_after_a_sync() -> None:
    synced = time.time()
    texts = {status_text(SyncStatus(running=True, last_synced=synced - seconds)) for seconds in range(0, 60, 7)}
    assert texts == {"Synced just now"}  # one text for the whole first minute
    assert status_text(SyncStatus(running=True, last_synced=synced - 3600)) == "Synced an hour ago"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize(
    ("trigger", "what_for"),
    [("start", "at startup"), ("poll", "scheduled check"), ("notification", "a change on another computer"), ("local", "a change on this computer"), ("manual", "manual sync")],
)
def test_the_status_line_says_how_long_ago_the_last_sync_was_and_what_it_was_for(trigger: Trigger, what_for: str) -> None:
    synced = time.time() - 300
    assert status_text(SyncStatus(running=True, last_synced=synced, last_trigger=trigger)) == f"Synced 5 minutes ago ({what_for})"
    assert status_text(SyncStatus(running=True, last_synced=time.time(), last_trigger=trigger)) == f"Synced just now ({what_for})"
    offline = status_text(SyncStatus(running=True, last_synced=synced, last_trigger=trigger, problem=offline_error()))
    assert offline == f"Offline, will retry (AWS could not be reached), last synced 5 minutes ago ({what_for})"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_manual_sync_shows_in_the_status_line(window: TodoWindow, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(QMessageBox, "question", lambda parent, title, text: QMessageBox.StandardButton.Yes)
    preferences.poll_s = MAX_POLL_S  # so that only the button makes a sync happen
    window.refresh()  # creates the bucket and starts a new session

    def line() -> str:
        window.refresh()
        return str(window._sync_status.text())

    wait_for(lambda: line() == "Synced just now (at startup)")
    window._sync_button.click()
    wait_for(lambda: line() == "Synced just now (manual sync)")


def _click(window: TodoWindow, application: QApplication, row: int, column: int) -> None:
    """A real mouse click in a cell of the items table: on its box in the first column, in its middle otherwise."""
    table = window._table
    rect = table.visualItemRect(table.item(row, column))
    point = QPoint(rect.left() + 12, rect.center().y()) if column == 0 else rect.center()
    QTest.mouseClick(table.viewport(), Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier, point)
    application.processEvents()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_clicking_the_boxes_and_rows_with_the_mouse_selects_and_clears_and_only_the_selected_row_is_highlighted(window: TodoWindow, application: QApplication) -> None:
    window._store.add("milk", "", "")
    window._store.add("eggs", "", "")
    window.refresh()
    window.show()
    application.processEvents()
    first, second = window._items  # named by where they are listed (see the test above)
    steps = [
        ((0, 0), first, [True, False]),  # check the box of the first
        ((0, 0), None, [False, False]),  # uncheck it: nothing is selected, and no row is highlighted
        ((1, 0), second, [False, True]),
        ((0, 0), first, [True, False]),  # the box of the other row
        ((0, 0), None, [False, False]),
        ((1, 1), second, [False, True]),  # a click in a row, not on its box
        ((1, 0), None, [False, False]),  # and its box unchecks it
        ((1, 2), second, [False, True]),  # the same row again, after it was cleared
    ]
    for (row, column), selected, marks in steps:
        _click(window, application, row, column)
        assert window.selected() == selected
        assert _checked(window) == _highlighted(window) == marks
        assert window._table.selectedIndexes() == []  # the table's own selection is never used
    window._table.item(1, 0).setCheckState(Qt.CheckState.Unchecked)
    window._store.set_finished(first.id, True)
    window.refresh()
    assert window._items[0].id == second.id and window._items[1].id == first.id  # a finished item is listed last
    assert window._table.item(1, 1).foreground().color() == QColor("gray")  # finished and not selected: gray
    _click(window, application, 1, 0)
    assert _highlighted(window) == [False, True]
    assert window._table.item(1, 1).foreground() == window._table.palette().brush(QPalette.ColorRole.HighlightedText)
    _click(window, application, 1, 0)
    assert window._table.item(1, 1).foreground().color() == QColor("gray")  # gray again once cleared


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_sync_log_keeps_only_the_syncs_that_moved_data_newest_first(tmp_path: Path) -> None:
    sync_log = SyncLog(make_database(tmp_path))
    sync_log.record(SyncEvent(100.0, "poll", SyncResult()))  # found no change
    sync_log.record(SyncEvent(101.0, "poll", SyncResult(held=["a peer"])))  # nor did this one move any
    assert sync_log.entries() == []
    sync_log.record(SyncEvent(102.0, "local", SyncResult(pushed=2)))
    sync_log.record(SyncEvent(103.0, "notification", SyncResult(applied=1, superseded=3)))
    sync_log.record(SyncEvent(104.0, "manual", SyncResult(superseded=1)))
    assert sync_log.entries() == [Entry(104.0, "manual", 0, 0, 1), Entry(103.0, "notification", 0, 1, 3), Entry(102.0, "local", 2, 0, 0)]
    assert SyncLog(sync_log._db).entries() == sync_log.entries()  # it is in the database: the next run has it
    assert Entry(103.0, "notification", 0, 1, 3).cells() == (day_and_time(103.0), "a change on another computer", "0", "1", "3", "")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_sync_log_drops_its_oldest_entries(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("example.todo.sync_log.KEEP", 3)
    sync_log = SyncLog(make_database(tmp_path))
    for number in range(5):
        sync_log.record(SyncEvent(float(number), "local", SyncResult(pushed=number + 1)))
    assert [entry.sent for entry in sync_log.entries()] == [5, 4, 3]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_sync_log_tab_lists_the_syncs_that_sent_or_received_changes(window: TodoWindow, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    log_tab = window._log_tab
    assert window._tabs.tabText(window._tabs.indexOf(log_tab)) == "Sync log"

    def logged() -> list[list[str]]:
        window.refresh()
        return [row[1:] for row in log_tab.cells()]  # without the time

    assert logged() == []  # the bucket of the window fixture does not exist: nothing has synced
    window._store.add("milk", "", "")
    monkeypatch.setattr(QMessageBox, "question", lambda parent, title, text: QMessageBox.StandardButton.Yes)
    window._failure_shown = False
    window.refresh()  # creates the bucket and starts a new session, whose first sync sends the item
    wait_for(lambda: logged() == [["at startup", "1", "0", "0", ""]])
    assert log_tab.cells()[0][0].startswith("today ")
    assert log_tab._table.item(0, 0).toolTip() == exact(window._session.log.entries()[0].synced)

    other = TodoStore(make_database(tmp_path, name="other"))  # another computer adds two items
    other.add("eggs", "", "")
    other.add("bread", "", "")
    Sync(other._db, preferences.bucket, preferences.list_name, ["todo"], poll_s=60).sync()
    window.sync_now()
    wait_for(lambda: len(logged()) == 2)
    assert logged() == [["manual sync", "0", "2", "0", ""], ["at startup", "1", "0", "0", ""]]  # newest first
    window.sync_now()  # a sync that finds no change
    wait_for(lambda: window._sync.status.last_synced is not None and window._sync.status.last_synced > window._session.log.entries()[0].synced)
    assert len(logged()) == 2  # is not listed
    window._restart_session()  # as the next run of the application: the log is still there
    assert len(logged()) == 2


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_widths_of_the_sync_log_columns_are_kept(window: TodoWindow, preferences: TodoPreferences) -> None:
    table = window._log_tab._table
    assert preferences.log_columns == ""
    table.setColumnWidth(1, 201)
    window.save_layout()
    assert preferences.log_columns.startswith("7:")
    table.setColumnWidth(1, 50)
    window._restore_layout()
    assert table.columnWidth(1) == 201
    assert table.horizontalHeader().stretchLastSection()  # an empty last column takes the width that is left


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_sync_log_shows_its_headers_and_texts_in_full_unless_the_user_set_the_widths(window: TodoWindow, preferences: TodoPreferences, application: QApplication) -> None:
    table = window._log_tab._table
    window._session.log.record(SyncEvent(time.time(), "local", SyncResult(pushed=1)))
    window.refresh()
    window._tabs.setCurrentWidget(window._log_tab)
    window.show()
    application.processEvents()
    header = table.horizontalHeader()
    assert all(table.columnWidth(column) >= header.sectionSizeHint(column) for column in range(5))
    assert table.columnWidth(1) >= table.fontMetrics().horizontalAdvance("a change on another computer")  # the longest reason
    assert table.rowCount() == 1  # the row that was measured is gone
    table.setColumnWidth(1, 61)
    window.save_layout()
    again = TodoWindow(preferences, QIcon())  # as the next run of the application
    again._timer.stop()
    try:
        wait_for(lambda: again._sync.failure is not None)
        again._tabs.setCurrentWidget(again._log_tab)
        again.show()
        application.processEvents()
        assert again._log_tab._table.columnWidth(1) == 61  # the user's width is kept
    finally:
        again.close_session()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_new_poll_interval_is_given_to_the_running_sync_and_other_preferences_start_a_new_session(window: TodoWindow, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch) -> None:
    entered: dict[str, Any] = {}

    def enter(dialog: PreferencesDialog) -> QDialog.DialogCode:
        """As the user entering these in the dialog, and OK."""
        if "poll" in entered:
            dialog.poll_interval.setValue(entered["poll"])
        if "list" in entered:
            dialog.list_name.setText(entered["list"])
        dialog.accept()
        return QDialog.DialogCode.Accepted

    monkeypatch.setattr(PreferencesDialog, "exec", enter)
    stopped = window._session  # the bucket of the window fixture does not exist, so its syncing has stopped
    window.preferences()
    assert window._session is not stopped  # OK in the preferences makes syncing that has stopped try again
    wait_for(lambda: window._sync.failure is not None)  # which stops again: there is still no bucket
    S3Access(preferences.bucket).create_bucket()
    window.preferences()
    session = window._session
    wait_for(lambda: window._sync.status.last_synced is not None)  # syncing now

    entered["poll"] = 300
    window.preferences()
    assert window._session is session  # the same session and Sync
    assert (preferences.poll_s, window._sync.poll_s) == (300, 300)
    assert window._sync.failure is None and window._sync.status.running

    entered["list"] = "another"
    window.preferences()
    assert window._session is not session  # another list is another session
    assert window._sync.poll_s == 300


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_a_database_file_that_is_given_another_list_starts_over_and_keeps_its_items(window: TodoWindow, preferences: TodoPreferences, caplog: pytest.LogCaptureFixture) -> None:
    S3Access(preferences.bucket).create_bucket()
    window._store.add("milk", "", "")
    window._restart_session()
    wait_for(lambda: len(S3Access(preferences.bucket).keys(f"{preferences.list_name}/changes/")) == 1)
    replica = window._sync.replica
    preferences.list_name = "another"  # the same database file (the preferences fixture names one), another list
    window._restart_session()
    assert "starting over" in caplog.text
    assert window._sync.replica != replica  # a new replica
    window.refresh()
    assert [item.title for item in window._items] == ["milk"]  # the items are still there
    wait_for(lambda: len(S3Access(preferences.bucket).keys("another/changes/")) == 1)  # and are sent to the new list
    assert window._sync.failure is None
    dialog = HistoryDialog(window, window._sync, window._items[0].id, preferences)
    assert dialog._table.item(0, 0).text() == "before syncing"  # when it was written is not known any more


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_db_check_checks_the_database_and_the_bucket_in_the_background_and_shows_what_it_found(window: TodoWindow, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch) -> None:
    shown: list[tuple[str, str]] = []
    monkeypatch.setattr(QMessageBox, "information", lambda parent, title, text: shown.append(("information", text)))
    monkeypatch.setattr(QMessageBox, "warning", lambda parent, title, text: shown.append(("warning", text)))

    def check() -> tuple[str, str]:
        """As the user pressing DB check: what is shown once the check is done."""
        window.check_database()
        assert not window._check_button.isEnabled()  # one check at a time
        window.check_database()
        assert window._check is not None
        window._check.join()
        window.refresh()
        assert window._check is None and window._check_button.isEnabled()
        return shown[-1]

    window._store.add("milk", "", "")
    kind, text = check()  # the bucket of the window fixture does not exist: the database is checked alone
    assert kind == "information" and text.startswith("No inconsistencies were found.")
    assert "Checked 1 items on this computer. The bucket was not checked: BucketNotFoundError" in text
    assert "Not synced yet: 1 changes of this computer to send" in text

    s3 = S3Access(preferences.bucket)
    s3.create_bucket()
    window._restart_session()
    wait_for(lambda: len(s3.keys(f"{preferences.list_name}/changes/")) == 1)
    wait_for(lambda: not window._sync.status.unpushed)
    assert check() == ("information", "No inconsistencies were found.\n\nChecked 1 items on this computer against 1 changes in 1 objects of the bucket.")

    s3.delete_object(s3.keys(f"{preferences.list_name}/changes/")[0])  # the bucket loses what this computer sent
    kind, text = check()
    assert kind == "warning" and text.startswith("1 inconsistencies were found:\n• bucket: changes that this replica has pushed are not in the bucket")
    assert len(shown) == 3
    window.refresh()
    assert len(shown) == 3  # shown once
    # Each check is in the log tab with what it found, newest first.
    checks = [row[1:] for row in window._log_tab.cells() if row[1] == "DB check"]
    assert [row[1:4] for row in checks] == [["", "", ""]] * 3
    assert checks[0][4].startswith("1 inconsistencies were found: bucket: changes that this replica has pushed are not in the bucket")
    assert checks[1][4] == "No inconsistencies were found"
    assert checks[2][4].startswith("No inconsistencies were found (the bucket was not checked: BucketNotFoundError")
    assert window._log_tab._table.item(0, 5).toolTip() == checks[0][4]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_clear_deletes_the_entire_list_on_every_computer_and_in_the_bucket(window: TodoWindow, preferences: TodoPreferences, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    shown: list[str] = []
    monkeypatch.setattr(QMessageBox, "information", lambda parent, title, text: shown.append(text))
    monkeypatch.setattr(QMessageBox, "warning", lambda parent, title, text: shown.append(text))
    answers = [QMessageBox.StandardButton.Yes]
    monkeypatch.setattr(QMessageBox, "question", lambda parent, title, text: answers[0] if "Delete the entire list?" in text else QMessageBox.StandardButton.No)
    window._store.add("milk", "", "")
    window.clear()  # the bucket of the window fixture does not exist
    assert len(shown) == 1 and shown[0].startswith("The list was not cleared.") and len(window._store.items()) == 1

    s3 = S3Access(preferences.bucket)
    s3.create_bucket()
    window._restart_session()
    window._store.add("eggs", "", "")
    name = preferences.list_name
    there = load_preferences(tmp_path / "another computer")  # the same list, in another database file
    there.bucket, there.list_name, there.database_file = preferences.bucket, name, str(tmp_path / "another.sqlite")
    other = Session(there)
    try:
        wait_for(lambda: len(other.store.items()) == 2)
        answers[0] = QMessageBox.StandardButton.No
        window.clear()
        assert len(window._store.items()) == 2  # the user was not sure
        answers[0] = QMessageBox.StandardButton.Yes
        usage = window.usage()
        window.clear()
        assert window._items == [] and window._session.version == 2
        # Everything that was synced of the list is gone from the bucket, and the list is version 2 there.
        assert s3.keys(f"{name}/") == [f"{name}/schemas/0000000002.json.gz"]
        assert window._sync.failure is None
        assert window.usage().tier1_requests > usage.tier1_requests  # the requests of the Sync that was replaced are still counted

        # The other computer learns of it at its next sync, and clears its list too.
        other.sync.wake()
        wait_for(lambda: other.sync.failure is not None)
        assert isinstance(other.sync.failure, SchemaMismatchError)
        assert other.follow() is True
        assert other.store.items() == [] and other.version == 2
        other.store.add("bread", "", "")  # and the list is in use again
        # A computer that has only just started listening again may miss the notification of a push, and would then
        # find it at its next poll, a minute away: here and below, it is asked to look.
        wait_for(lambda: not other.sync.status.unpushed)
        window._sync.wake()
        wait_for(lambda: [item.title for item in window._store.items()] == ["bread"])
        assert other.follow() is False  # nothing to follow

        # And the other way round: the window is told that its list was cleared elsewhere.
        other.clear()
        window.sync_now()
        wait_for(lambda: window._sync.failure is not None)
        window.refresh()
        assert shown[-1].startswith("The list was cleared on another computer")
        assert window._items == [] and window._session.version == 3
        assert window._sync.failure is None
        window._store.add("tea", "", "")
        wait_for(lambda: not window._sync.status.unpushed)
        other.sync.wake()
        wait_for(lambda: [item.title for item in other.store.items()] == ["tea"])
        # The log tab has each clearing with how it went, newest first: the log is the computer's own, and is not cleared.
        window.refresh()
        cleared = [(row[1], row[5]) for row in window._log_tab.cells() if row[5]]
        assert cleared[0] == ("the list was cleared on another computer", "Every item was deleted on this computer too")
        assert cleared[1] == ("the list was cleared here", "Every item was deleted, on this computer and in the bucket")
        assert cleared[2][0] == "the list was cleared here" and cleared[2][1].startswith("The list was not cleared: BucketNotFoundError")
        assert len(cleared) == 3
    finally:
        other.close()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_sync_log_of_an_earlier_version_of_the_application_gets_its_result_column(tmp_path: Path) -> None:
    db = make_database(
        tmp_path,
        "CREATE TABLE sync_log (id INTEGER PRIMARY KEY AUTOINCREMENT, synced REAL NOT NULL, reason TEXT NOT NULL, sent INTEGER NOT NULL, received INTEGER NOT NULL, outdated INTEGER NOT NULL)",
    )
    with db.write() as tx:
        tx.execute("INSERT INTO sync_log (synced, reason, sent, received, outdated) VALUES (100.0, 'local', 1, 0, 0)")
    sync_log = SyncLog(db)
    sync_log.note("check", "No inconsistencies were found")
    newest, oldest = sync_log.entries()
    assert oldest == Entry(100.0, "local", 1, 0, 0)
    assert (newest.reason, newest.note) == ("check", "No inconsistencies were found")
    assert newest.cells()[1:] == ("DB check", "", "", "", "No inconsistencies were found")
