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
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from awsimple import BucketNotFound, S3Access, S3BucketAlreadyExistsNotOwnedByYou
from botocore.exceptions import ClientError

from dsqlite import Stored, Sync, Usage

from .helpers import client_error, make_database, offline_error, wait_for

platformdirs = pytest.importorskip("platformdirs")
pytest.importorskip("balsa")
pytest.importorskip("pref")
pytest.importorskip("PySide6")

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")  # no display is needed, and no window appears

from PySide6.QtCore import Qt  # noqa: E402
from PySide6.QtGui import QIcon  # noqa: E402
from PySide6.QtWidgets import QApplication, QCheckBox, QDialogButtonBox, QMessageBox, QPushButton  # noqa: E402

_REPOSITORY = Path(__file__).parent.parent
sys.path.insert(0, str(_REPOSITORY))  # the example is a package in the repository (example.todo), not an installed one

from example.todo.app import make_icon, make_tray  # noqa: E402
from example.todo.bucket import bucket_is_missing, create_bucket  # noqa: E402
from example.todo.constants import APPLICATION_AUTHOR, APPLICATION_NAME, DEFAULT_POLL_S, MAX_POLL_S, MIN_POLL_S  # noqa: E402
from example.todo.dialogs import HistoryDialog, ItemDialog, PreferencesDialog  # noqa: E402
from example.todo.instance import INSTANCE_NAME, SingleInstance  # noqa: E402
from example.todo.logs import log_uncaught_exception  # noqa: E402
from example.todo.preferences import TodoPreferences, default_database_file, load_preferences  # noqa: E402
from example.todo.store import TodoStore  # noqa: E402
from example.todo.times import local_time, now  # noqa: E402
from example.todo.usage import STORAGE_PRICE, TIER1_REQUEST_PRICE, TIER2_REQUEST_PRICE, TRANSFER_OUT_PRICE, format_cost, format_size, usage_rows  # noqa: E402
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
def test_times_are_stored_as_utc_and_shown_as_local_time() -> None:
    assert now().endswith("+00:00")
    assert local_time(None) == ""
    assert len(local_time(now())) == len("2026-12-05 12:00")


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.mark.parametrize("unpushed_change", [False, True])
def test_bucket_is_missing_recognizes_a_sync_that_found_no_bucket(tmp_path: Path, unpushed_change: bool) -> None:
    # With nothing to push the sync first lists the bucket, otherwise it first writes to it: the two fail differently.
    db = make_database(tmp_path, "CREATE TABLE item (id TEXT PRIMARY KEY)")
    try:
        sync = Sync(db, f"dsqlite-test-{uuid.uuid4().hex}", "list", ["item"], notifications=False)
        if unpushed_change:
            with db.write() as tx:
                tx.execute("INSERT INTO item VALUES ('a')")
        with pytest.raises((ClientError, BucketNotFound)) as raised:
            sync.sync()
    finally:
        db.close()
    assert bucket_is_missing(raised.value)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_bucket_is_missing_is_false_for_other_failures() -> None:
    assert not bucket_is_missing(_access_denied())
    assert not bucket_is_missing(ZeroDivisionError())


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
def test_the_poll_interval_is_a_preference_that_defaults_to_dsqlites_default(window: TodoWindow, preferences: TodoPreferences) -> None:
    assert preferences.poll_s == DEFAULT_POLL_S == 60
    assert window._sync._poll_s == 60
    dialog = PreferencesDialog(window, preferences)
    assert (dialog.poll_interval.value(), dialog.poll_unit.currentText(), dialog.poll_s()) == (60, "seconds", 60)
    dialog.poll_interval.setValue(1)  # below what can be entered
    assert dialog.poll_interval.value() == MIN_POLL_S
    dialog.poll_interval.setValue(300)
    dialog.accept()
    assert preferences.poll_s == 300
    assert load_preferences(Path(preferences.config_dir)).poll_s == 300  # stored
    window._restart_session()
    assert window._sync._poll_s == 300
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
    assert [format_size(size) for size in (0, 999, 1500, 2_500_000, 3_000_000_000)] == ["0 B", "999 B", "1.5 kB", "2.5 MB", "3.0 GB"]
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
    assert usage_rows(usage, Stored())[-1].cells()[1:] == ("0", "0 B", "$0.000000")  # measured, and empty


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_window_shows_the_usage_of_every_session(window: TodoWindow, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch) -> None:
    before = window.usage()
    assert before.tier1_requests >= 1  # the listing that found no bucket was a request
    assert before.uploads == 0
    monkeypatch.setattr(QMessageBox, "question", lambda parent, title, text: QMessageBox.StandardButton.Yes)
    window.refresh()  # creates the bucket and starts a new session
    window._store.add("milk", "", "")
    wait_for(lambda: window.usage().uploads == 2)  # this replica's registration and the item
    usage = window.usage()
    assert usage.tier1_requests > before.tier1_requests  # the closed session's requests are still counted
    assert usage.uploaded_bytes > 0
    window.refresh()
    cells = window._usage_tab.cells()
    assert [row[0] for row in cells] == ["Uploads", "Downloads", "Bucket listings", "Upload checks", "Total", "Storage, per month"]
    assert cells[0][1:3] == ["2", format_size(usage.uploaded_bytes)]
    assert cells[4][3].startswith("$")
    # The bucket holds what was uploaded: the storage is measured in the background after the uploads.
    wait_for(lambda: window._session.storage.stored == Stored(objects=2, size=usage.uploaded_bytes))
    window.refresh()
    assert window._usage_tab.cells()[5][1:3] == ["2", format_size(usage.uploaded_bytes)]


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
    window._table.selectRow(0)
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


def _checked(window: TodoWindow) -> list[bool]:
    """Whether the box of each row of the items table is checked."""
    return [window._table.item(row, 0).checkState() == Qt.CheckState.Checked for row in range(window._table.rowCount())]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_the_selected_item_is_the_one_whose_box_is_checked(window: TodoWindow) -> None:
    window._store.add("milk", "", "")
    window._store.add("eggs", "", "")
    window.refresh()
    milk, eggs = window._items
    assert window.selected() is None
    assert _checked(window) == [False, False]
    window._table.item(1, 0).setCheckState(Qt.CheckState.Checked)  # as the user checking the box
    assert window.selected() == eggs
    assert _checked(window) == [False, True]
    assert [index.row() for index in window._table.selectionModel().selectedRows()] == [1]  # the row is highlighted too
    window._table.item(0, 0).setCheckState(Qt.CheckState.Checked)  # checking another box moves the selection
    assert window.selected() == milk
    assert _checked(window) == [True, False]
    window._table.cellClicked.emit(1, 2)  # as a click anywhere else in a row
    assert window.selected() == eggs
    assert _checked(window) == [False, True]
    window._table.setCurrentCell(0, 2)  # as moving with the keyboard
    assert window.selected() == milk
    window._table.item(0, 0).setCheckState(Qt.CheckState.Unchecked)  # unchecking selects nothing
    assert window.selected() is None
    assert _checked(window) == [False, False]
    assert window._table.selectionModel().selectedRows() == []
    window.delete()  # nothing is selected, so nothing is deleted
    assert len(window._items) == 2
    window._table.item(1, 0).setCheckState(Qt.CheckState.Checked)
    window._store.add("bread", "", "")
    window.refresh()
    assert window.selected() == eggs  # kept when the table is filled again
    window.delete()
    assert window.selected() is None
    assert [item.title for item in window._items] == ["milk", "bread"]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_an_empty_last_column_takes_the_width_that_is_left(window: TodoWindow) -> None:
    table = window._table
    headers = [table.horizontalHeaderItem(column).text() for column in range(table.columnCount())]
    assert headers == ["", "Title", "Description", "Assignee", "Created", "Modified", "Finished", ""]
    assert table.horizontalHeader().stretchLastSection()
    window._store.add("milk", "", "")
    window.refresh()
    assert table.item(0, table.columnCount() - 1) is None  # nothing is ever in it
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
    nothing_selected = {"Add": True, "Edit": False, "Finish / reopen": False, "Delete": False, "History": False, "Sync": False, "Preferences": True}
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
    Sync(other_db, preferences.bucket, preferences.list_name, ["todo"]).sync()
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
