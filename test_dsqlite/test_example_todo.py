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
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from awsimple import BucketNotFound, S3Access, S3BucketAlreadyExistsNotOwnedByYou
from botocore.exceptions import ClientError, EndpointConnectionError
from msqlite import Database

from dsqlite import Sync, Usage

platformdirs = pytest.importorskip("platformdirs")
pytest.importorskip("balsa")
pytest.importorskip("pref")
pytest.importorskip("PySide6")

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")  # no display is needed, and no window appears

from PySide6.QtGui import QIcon  # noqa: E402
from PySide6.QtWidgets import QApplication, QCheckBox, QDialogButtonBox, QMessageBox  # noqa: E402

_REPOSITORY = Path(__file__).parent.parent
sys.path.insert(0, str(_REPOSITORY))  # the example is a package in the repository (example.todo), not an installed one

from example.todo.app import make_icon, make_tray  # noqa: E402
from example.todo.bucket import bucket_is_missing, create_bucket  # noqa: E402
from example.todo.constants import APPLICATION_AUTHOR, APPLICATION_NAME, POLL_S  # noqa: E402
from example.todo.dialogs import HistoryDialog, ItemDialog, PreferencesDialog  # noqa: E402
from example.todo.logs import log_uncaught_exception  # noqa: E402
from example.todo.preferences import TodoPreferences, default_database_file, load_preferences  # noqa: E402
from example.todo.store import TodoStore  # noqa: E402
from example.todo.times import local_time, now  # noqa: E402
from example.todo.usage import TIER1_REQUEST_PRICE, TIER2_REQUEST_PRICE, TRANSFER_OUT_PRICE, format_cost, format_size, usage_rows  # noqa: E402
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


def _wait_for(condition: Callable[[], bool], timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


def _access_denied() -> ClientError:
    return ClientError({"Error": {"Code": "AccessDenied", "Message": "Access Denied"}}, "CreateBucket")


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
def window(application: QApplication, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch) -> Iterator[TodoWindow]:
    """The todo window, after its syncing has stopped because the bucket of the preferences does not exist."""
    monkeypatch.setattr("threading.excepthook", lambda args: None)  # the missing bucket is expected to end the sync thread
    # No test may open a real message box, which would wait for an answer for ever: unless a test says otherwise, the
    # offer to create the bucket is declined.
    monkeypatch.setattr(QMessageBox, "question", lambda parent, title, text: QMessageBox.StandardButton.No)
    todo_window = TodoWindow(preferences, QIcon())
    todo_window._timer.stop()  # the tests call refresh() themselves
    try:
        _wait_for(lambda: todo_window._sync.failure is not None)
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
    db = Database(tmp_path / "db.sqlite")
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
    db = Database(tmp_path / "db.sqlite")
    try:
        with db.write() as tx:
            tx.execute("CREATE TABLE item (id TEXT PRIMARY KEY)")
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
        (_access_denied(), "AccessDenied: Access Denied"),
        (EndpointConnectionError(endpoint_url="https://s3.amazonaws.com"), "Could not connect"),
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
    _wait_for(lambda: len(s3.keys(f"{preferences.list_name}/changes/")) > 0)  # the new session has pushed the item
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
def test_the_poll_interval_is_dsqlites_default() -> None:
    assert POLL_S == 60.0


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
    uploads, downloads, other, total = usage_rows(usage)
    assert (uploads.number, uploads.size, uploads.cost) == (2, 1500, pytest.approx(2 * TIER1_REQUEST_PRICE))
    assert (downloads.number, downloads.size, downloads.cost) == (1, 2**30, pytest.approx(TIER2_REQUEST_PRICE + 2**30 * TRANSFER_OUT_PRICE))
    assert (other.number, other.size, other.cost) == (5, None, pytest.approx(3 * TIER1_REQUEST_PRICE + 2 * TIER2_REQUEST_PRICE))
    assert (total.number, total.size) == (8, 1500 + 2**30)
    assert total.cost == pytest.approx(5 * TIER1_REQUEST_PRICE + 3 * TIER2_REQUEST_PRICE + 2**30 * TRANSFER_OUT_PRICE)
    assert uploads.cells() == ("Uploads", "2", "1.5 kB", "$0.000010")
    assert other.cells()[2] == ""


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_window_shows_the_usage_of_every_session(window: TodoWindow, preferences: TodoPreferences, monkeypatch: pytest.MonkeyPatch) -> None:
    before = window.usage()
    assert before.tier1_requests >= 1  # the listing that found no bucket was a request
    assert before.uploads == 0
    monkeypatch.setattr(QMessageBox, "question", lambda parent, title, text: QMessageBox.StandardButton.Yes)
    window.refresh()  # creates the bucket and starts a new session
    window._store.add("milk", "", "")
    _wait_for(lambda: window.usage().uploads == 2)  # this replica's registration and the item
    usage = window.usage()
    assert usage.tier1_requests > before.tier1_requests  # the closed session's requests are still counted
    assert usage.uploaded_bytes > 0
    window.refresh()
    cells = window._usage_tab.cells()
    assert [row[0] for row in cells] == ["Uploads", "Downloads", "Other requests", "Total"]
    assert cells[0][1:3] == ["2", format_size(usage.uploaded_bytes)]
    assert cells[3][3].startswith("$")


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
    dialog = HistoryDialog(window, window._sync, item.id)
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
    assert [window._table.item(0, column).text() for column in (0, 1, 2)] == ["milk", "two litres", "ann"]
    assert window.selected() is None
    window._table.selectRow(0)
    window.toggle_finished()
    assert window._items[0].finished is not None
    assert window._table.item(0, 0).font().strikeOut()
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
