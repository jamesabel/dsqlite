"""
A distributed "todo" list: a system tray application whose items are shared by every computer that runs it against
the same S3 bucket.

The list is an ordinary local SQLite table. dsqlite syncs it in the background, so the application only ever reads
and writes the local database, and it works offline. Run it on each computer and give each the same bucket and list name in its preferences:

    uv run --group example python example/todo.py

The preferences (asked for on the first run, then under Preferences) are kept with the pref library.
"""

import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from attr import attrib, attrs
from ismain import is_main
from msqlite import Database
from pref import Pref
from PySide6.QtCore import QPointF, Qt, QTimer
from PySide6.QtGui import QAction, QCloseEvent, QColor, QIcon, QPainter, QPen, QPixmap
from PySide6.QtWidgets import (
    QAbstractItemView,
    QApplication,
    QCheckBox,
    QDialog,
    QDialogButtonBox,
    QFileDialog,
    QFormLayout,
    QHBoxLayout,
    QLineEdit,
    QMainWindow,
    QMenu,
    QMessageBox,
    QPlainTextEdit,
    QPushButton,
    QSystemTrayIcon,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from dsqlite import Change, Sync, uuid7

APPLICATION_NAME = "dsqlite_todo"
APPLICATION_AUTHOR = "abel"
TABLE = "todo"
POLL_S = 10.0  # seconds between looking for other computers' changes when no notification arrives

# The id is a version 7 UUID, not an auto-increment integer, so items created on different computers never collide.
SCHEMA = """
CREATE TABLE IF NOT EXISTS todo (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    assignee TEXT NOT NULL,
    created TEXT NOT NULL,   -- UTC, ISO 8601
    modified TEXT NOT NULL,
    finished TEXT            -- NULL until the item is finished
)
"""

HEADERS = ("Title", "Description", "Assignee", "Created", "Modified", "Finished")


@dataclass(frozen=True)
class Item:
    id: str
    title: str
    description: str
    assignee: str
    created: str
    modified: str
    finished: str | None


def now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def local_time(timestamp: str | None) -> str:
    """A stored UTC timestamp as local time for display."""
    return "" if timestamp is None else datetime.fromisoformat(timestamp).astimezone().strftime("%Y-%m-%d %H:%M")


class TodoStore:
    """The todo table. Plain msqlite: nothing here knows that the table is synced."""

    def __init__(self, db: Database) -> None:
        self._db = db
        with db.write() as tx:
            tx.execute(SCHEMA)

    def items(self) -> list[Item]:
        with self._db.read() as tx:
            rows = tx.execute("SELECT id, title, description, assignee, created, modified, finished FROM todo ORDER BY finished IS NOT NULL, created, id").fetchall()
        return [Item(*row) for row in rows]

    def add(self, title: str, description: str, assignee: str) -> None:
        with self._db.write() as tx:
            tx.execute("INSERT INTO todo VALUES (?, ?, ?, ?, ?, ?, NULL)", (str(uuid7()), title, description, assignee, now(), now()))

    def edit(self, item_id: str, title: str, description: str, assignee: str) -> None:
        with self._db.write() as tx:
            tx.execute("UPDATE todo SET title = ?, description = ?, assignee = ?, modified = ? WHERE id = ?", (title, description, assignee, now(), item_id))

    def set_finished(self, item_id: str, finished: bool) -> None:
        with self._db.write() as tx:
            tx.execute("UPDATE todo SET finished = ?, modified = ? WHERE id = ?", (now() if finished else None, now(), item_id))

    def delete(self, item_id: str) -> None:
        with self._db.write() as tx:
            tx.execute("DELETE FROM todo WHERE id = ?", (item_id,))


@attrs
class TodoPreferences(Pref):
    """The application's preferences. pref keeps them in a SQLite file in the per-user configuration directory."""

    bucket = attrib(default="", type=str)  # an existing S3 bucket, the same on every computer
    list_name = attrib(default="todo", type=str)  # the name of the list in the bucket, so one bucket can hold several lists
    database_file = attrib(default="", type=str)  # the local database; empty for default_database_file()
    aws_profile = attrib(default="", type=str)  # empty for the default credentials
    notifications = attrib(default=True, type=bool, converter=bool)  # False to use S3 only and find other computers' changes by polling


def load_preferences(config_dir: Path | None = None) -> TodoPreferences:
    """The stored preferences. ``config_dir`` replaces the per-user configuration directory (used for testing)."""
    return TodoPreferences(APPLICATION_NAME, APPLICATION_AUTHOR, config_dir=config_dir)


def default_database_file(list_name: str) -> Path:
    return Path.home() / ".dsqlite_todo" / f"{list_name}.sqlite"


class Session:
    """The local database and its sync, opened from the preferences."""

    def __init__(self, preferences: TodoPreferences) -> None:
        path = Path(preferences.database_file) if preferences.database_file else default_database_file(preferences.list_name)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = Database(path)
        self.store = TodoStore(self.db)
        # Everything dsqlite needs: which table to sync, and where. The poll interval covers running without notifications.
        self.sync = Sync(self.db, preferences.bucket, preferences.list_name, [TABLE], notifications=preferences.notifications, poll_s=POLL_S, profile_name=preferences.aws_profile or None)
        self.sync.start()  # push local changes and pull the other computers' from now on, in the background

    def close(self) -> None:
        try:
            if self.sync.failure is None:  # a failure has ended the background thread already, and the window has shown it
                self.sync.stop()
        finally:
            self.db.close()


class PreferencesDialog(QDialog):
    """Edit the preferences. Accepting the dialog stores them."""

    def __init__(self, parent: QWidget | None, preferences: TodoPreferences) -> None:
        super().__init__(parent)
        self.setWindowTitle("Todo preferences")
        self._preferences = preferences
        self.bucket = QLineEdit(preferences.bucket)
        self.list_name = QLineEdit(preferences.list_name)
        self.database_file = QLineEdit(preferences.database_file)
        self.aws_profile = QLineEdit(preferences.aws_profile)
        self.aws_profile.setPlaceholderText("default credentials")
        self.notifications = QCheckBox("Notify other computers of changes (uses SNS, SQS and DynamoDB as well as S3)")
        self.notifications.setChecked(preferences.notifications)
        browse = QPushButton("Browse")
        browse.clicked.connect(self._browse)
        database_row = QHBoxLayout()
        database_row.addWidget(self.database_file)
        database_row.addWidget(browse)
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)
        self._ok = buttons.button(QDialogButtonBox.StandardButton.Ok)
        for field in (self.bucket, self.list_name):
            field.textChanged.connect(self._changed)
        self._changed()
        layout = QFormLayout(self)
        layout.addRow("S3 bucket", self.bucket)
        layout.addRow("List name", self.list_name)
        layout.addRow("Database file", database_row)
        layout.addRow("AWS profile", self.aws_profile)
        layout.addRow(self.notifications)
        layout.addRow(buttons)
        self.setMinimumWidth(560)

    def _changed(self) -> None:
        list_name = self.list_name.text().strip()
        self._ok.setEnabled(bool(self.bucket.text().strip()) and bool(list_name) and "/" not in list_name)
        self.database_file.setPlaceholderText(str(default_database_file(list_name or "todo")))

    def _browse(self) -> None:
        path, _selected_filter = QFileDialog.getSaveFileName(self, "Database file", self.database_file.text(), "SQLite (*.sqlite)", options=QFileDialog.Option.DontConfirmOverwrite)
        if path:
            self.database_file.setText(path)

    def accept(self) -> None:
        # Each assignment is written to the preferences database by pref.
        self._preferences.bucket = self.bucket.text().strip()
        self._preferences.list_name = self.list_name.text().strip()
        self._preferences.database_file = self.database_file.text().strip()
        self._preferences.aws_profile = self.aws_profile.text().strip()
        self._preferences.notifications = self.notifications.isChecked()
        super().accept()


class ItemDialog(QDialog):
    """Add or edit an item."""

    def __init__(self, parent: QWidget, item: Item | None = None) -> None:
        super().__init__(parent)
        self.setWindowTitle("Edit item" if item else "Add item")
        self.title = QLineEdit(item.title if item else "")
        self.description = QPlainTextEdit(item.description if item else "")
        self.assignee = QLineEdit(item.assignee if item else "")
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)
        self._ok = buttons.button(QDialogButtonBox.StandardButton.Ok)
        self.title.textChanged.connect(self._title_changed)
        self._title_changed()
        layout = QFormLayout(self)
        layout.addRow("Title", self.title)
        layout.addRow("Description", self.description)
        layout.addRow("Assignee", self.assignee)
        layout.addRow(buttons)

    def _title_changed(self) -> None:
        self._ok.setEnabled(bool(self.title.text().strip()))

    def values(self) -> tuple[str, str, str]:
        return self.title.text().strip(), self.description.toPlainText().strip(), self.assignee.text().strip()


class HistoryDialog(QDialog):
    """Every recorded write of one item, from any computer, with the option to bring one back."""

    def __init__(self, parent: QWidget, sync: Sync, item_id: str) -> None:
        super().__init__(parent)
        self.setWindowTitle("History")
        self.resize(760, 320)
        self._sync = sync
        self._item_id = item_id
        self._changes: list[Change] = list(reversed(sync.history(TABLE, item_id)))  # newest first
        headers = ("When", "Written by", "Change", "Title", "Assignee", "Finished")
        self._table = QTableWidget(len(self._changes), len(headers))
        self._table.setHorizontalHeaderLabels(headers)
        self._table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self._table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
        self._table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        for row, change in enumerate(self._changes):
            when = datetime.fromtimestamp(change.stamp.wall_ms / 1000).strftime("%Y-%m-%d %H:%M:%S")
            writer = "this computer" if change.stamp.replica == sync.replica else change.stamp.replica[:8]
            state = change.row or {}
            cells = (when, writer, "deleted" if change.row is None else "written", state.get("title", ""), state.get("assignee", ""), local_time(state.get("finished")))
            for column, text in enumerate(cells):
                self._table.setItem(row, column, QTableWidgetItem(text))
        self._table.resizeColumnsToContents()
        restore = QPushButton("Restore selected state")
        restore.clicked.connect(self._restore)
        layout = QVBoxLayout(self)
        layout.addWidget(self._table)
        layout.addWidget(restore)

    def _restore(self) -> None:
        row = self._table.currentRow()
        if row >= 0:
            # An ordinary local write of the old state, so it syncs to the other computers like any other.
            self._sync.restore(TABLE, self._item_id, self._changes[row].stamp)
            self.accept()


class TodoWindow(QMainWindow):
    def __init__(self, preferences: TodoPreferences, icon: QIcon) -> None:
        super().__init__()
        self._preferences = preferences
        self._session = Session(preferences)
        self._items: list[Item] = []
        self._failure_shown = False
        self.setWindowTitle("Todo")
        self.setWindowIcon(icon)
        self.resize(900, 420)

        self._table = QTableWidget(0, len(HEADERS))
        self._table.setHorizontalHeaderLabels(HEADERS)
        self._table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self._table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
        self._table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self._table.horizontalHeader().setStretchLastSection(True)
        self._table.doubleClicked.connect(self.edit)

        buttons = QHBoxLayout()
        for label, action in (
            ("Add", self.add),
            ("Edit", self.edit),
            ("Finish / reopen", self.toggle_finished),
            ("Delete", self.delete),
            ("History", self.history),
            ("Preferences", self.preferences),
        ):
            button = QPushButton(label)
            button.clicked.connect(action)
            buttons.addWidget(button)
        buttons.addStretch()

        central = QWidget()
        layout = QVBoxLayout(central)
        layout.addLayout(buttons)
        layout.addWidget(self._table)
        self.setCentralWidget(central)

        # Other computers' changes arrive in the local table by themselves, so showing them is just rereading it.
        self._timer = QTimer(self)
        self._timer.timeout.connect(self.refresh)
        self._timer.start(1000)
        self.refresh()

    @property
    def _store(self) -> TodoStore:
        return self._session.store

    @property
    def _sync(self) -> Sync:
        return self._session.sync

    def preferences(self) -> None:
        """Edit the preferences, then reopen the database and restart syncing with them."""
        if PreferencesDialog(self, self._preferences).exec() == QDialog.DialogCode.Accepted:
            self._session.close()
            self._session = Session(self._preferences)
            self._failure_shown = False
            self.refresh()

    def close_session(self) -> None:
        self._timer.stop()
        self._session.close()

    def refresh(self) -> None:
        self.statusBar().showMessage(f"s3://{self._preferences.bucket}/{self._preferences.list_name}, this computer is replica {self._sync.replica[:8]}")
        if self._sync.failure is not None and not self._failure_shown:
            self._failure_shown = True
            QMessageBox.critical(self, "Todo", f"Syncing has stopped. Local changes are still saved.\n\n{self._sync.failure!r}")
        items = self._store.items()
        if items == self._items:
            return
        selected = self.selected()
        self._items = items
        self._table.setRowCount(len(items))
        for row, item in enumerate(items):
            cells = (item.title, item.description, item.assignee, local_time(item.created), local_time(item.modified), local_time(item.finished))
            for column, text in enumerate(cells):
                cell = QTableWidgetItem(text)
                if item.finished is not None:
                    font = cell.font()
                    font.setStrikeOut(column == 0)
                    cell.setFont(font)
                    cell.setForeground(QColor("gray"))
                self._table.setItem(row, column, cell)
            if selected is not None and item.id == selected.id:
                self._table.selectRow(row)

    def selected(self) -> Item | None:
        row = self._table.currentRow()
        return self._items[row] if 0 <= row < len(self._items) else None

    def add(self) -> None:
        dialog = ItemDialog(self)
        if dialog.exec() == QDialog.DialogCode.Accepted:
            self._store.add(*dialog.values())
            self.refresh()

    def edit(self) -> None:
        item = self.selected()
        if item is not None:
            dialog = ItemDialog(self, item)
            if dialog.exec() == QDialog.DialogCode.Accepted:
                self._store.edit(item.id, *dialog.values())
                self.refresh()

    def toggle_finished(self) -> None:
        item = self.selected()
        if item is not None:
            self._store.set_finished(item.id, item.finished is None)
            self.refresh()

    def delete(self) -> None:
        item = self.selected()
        if item is not None:
            self._store.delete(item.id)
            self.refresh()

    def history(self) -> None:
        item = self.selected()
        if item is not None:
            HistoryDialog(self, self._sync, item.id).exec()
            self.refresh()

    def toggle_visible(self) -> None:
        if self.isVisible():
            self.hide()
        else:
            self.show()
            self.raise_()
            self.activateWindow()

    def closeEvent(self, event: QCloseEvent) -> None:
        """Closing the window keeps the application in the system tray; Quit is in the tray menu."""
        event.ignore()
        self.hide()


def make_icon() -> QIcon:
    """A check mark, drawn here so the example needs no image file."""
    pixmap = QPixmap(64, 64)
    pixmap.fill(Qt.GlobalColor.transparent)
    painter = QPainter(pixmap)
    painter.setRenderHint(QPainter.RenderHint.Antialiasing)
    painter.setBrush(QColor("#2e7d32"))
    painter.setPen(Qt.PenStyle.NoPen)
    painter.drawRoundedRect(4, 4, 56, 56, 12, 12)
    painter.setPen(QPen(QColor("white"), 7, Qt.PenStyle.SolidLine, Qt.PenCapStyle.RoundCap, Qt.PenJoinStyle.RoundJoin))
    painter.drawPolyline([QPointF(17, 33), QPointF(28, 44), QPointF(47, 21)])
    painter.end()
    return QIcon(pixmap)


def main() -> int:
    app = QApplication(sys.argv[:1])
    app.setQuitOnLastWindowClosed(False)  # the application lives in the system tray

    preferences = load_preferences()
    if not preferences.bucket and PreferencesDialog(None, preferences).exec() != QDialog.DialogCode.Accepted:
        return 0  # first run, and no bucket was given

    icon = make_icon()
    window = TodoWindow(preferences, icon)
    try:
        tray = QSystemTrayIcon(icon)
        tray.setToolTip("Todo")
        menu = QMenu()
        for label, action in (("Show / hide", window.toggle_visible), ("Add item", window.add), ("Preferences", window.preferences), ("Quit", app.quit)):
            menu_action = QAction(label, menu)
            menu_action.triggered.connect(action)
            menu.addAction(menu_action)
        tray.setContextMenu(menu)
        tray.activated.connect(lambda reason: window.toggle_visible() if reason == QSystemTrayIcon.ActivationReason.Trigger else None)
        tray.show()
        window.show()
        return app.exec()
    finally:
        window.close_session()


if is_main():
    sys.exit(main())
