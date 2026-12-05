"""The dialogs: preferences, one item, and the history of an item."""

from datetime import datetime

from PySide6.QtWidgets import QCheckBox, QDialog, QFileDialog, QHBoxLayout, QLineEdit, QPlainTextEdit, QPushButton, QVBoxLayout, QWidget

from dsqlite import Change, Sync

from .constants import APPLICATION_TITLE, TABLE
from .preferences import TodoPreferences, default_database_file
from .store import Item
from .times import local_time
from .widgets import FormDialog, read_only_table, set_row


class PreferencesDialog(FormDialog):
    """Edit the preferences. Accepting the dialog stores them."""

    def __init__(self, parent: QWidget | None, preferences: TodoPreferences) -> None:
        super().__init__(parent, f"{APPLICATION_TITLE} preferences")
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
        for field in (self.bucket, self.list_name):
            field.textChanged.connect(self._changed)
        self._changed()
        self.form.addRow("S3 bucket", self.bucket)
        self.form.addRow("List name", self.list_name)
        self.form.addRow("Database file", database_row)
        self.form.addRow("AWS profile", self.aws_profile)
        self.form.addRow(self.notifications)
        self.add_buttons()
        self.setMinimumWidth(560)

    def _changed(self) -> None:
        """The bucket or the list name was edited: they are required, and the list name gives the default database file."""
        list_name = self.list_name.text().strip()
        self.set_acceptable(bool(self.bucket.text().strip()) and bool(list_name) and "/" not in list_name)
        self.database_file.setPlaceholderText(str(default_database_file(list_name or "todo")))

    def _browse(self) -> None:
        """Choose the database file, which may be a new one."""
        path, _selected_filter = QFileDialog.getSaveFileName(self, "Database file", self.database_file.text(), "SQLite (*.sqlite)", options=QFileDialog.Option.DontConfirmOverwrite)
        if path:
            self.database_file.setText(path)

    def accept(self) -> None:
        """Store the preferences: each assignment is written to the preferences database by pref."""
        self._preferences.bucket = self.bucket.text().strip()
        self._preferences.list_name = self.list_name.text().strip()
        self._preferences.database_file = self.database_file.text().strip()
        self._preferences.aws_profile = self.aws_profile.text().strip()
        self._preferences.notifications = self.notifications.isChecked()
        super().accept()


class ItemDialog(FormDialog):
    """Add an item, or edit the one given."""

    def __init__(self, parent: QWidget, item: Item | None = None) -> None:
        super().__init__(parent, "Edit item" if item else "Add item")
        self.title = QLineEdit(item.title if item else "")
        self.description = QPlainTextEdit(item.description if item else "")
        self.assignee = QLineEdit(item.assignee if item else "")
        self.title.textChanged.connect(self._title_changed)
        self._title_changed()
        self.form.addRow("Title", self.title)
        self.form.addRow("Description", self.description)
        self.form.addRow("Assignee", self.assignee)
        self.add_buttons()

    def _title_changed(self) -> None:
        """An item needs a title."""
        self.set_acceptable(bool(self.title.text().strip()))

    def values(self) -> tuple[str, str, str]:
        """The title, description and assignee as entered."""
        return self.title.text().strip(), self.description.toPlainText().strip(), self.assignee.text().strip()


class HistoryDialog(QDialog):
    """Every recorded write of one item, from any computer, with the option to bring one back."""

    HEADERS = ("When", "Written by", "Change", "Title", "Assignee", "Finished")

    def __init__(self, parent: QWidget, sync: Sync, item_id: str) -> None:
        super().__init__(parent)
        self.setWindowTitle("History")
        self.resize(760, 320)
        self._sync = sync
        self._item_id = item_id
        self._changes: list[Change] = list(reversed(sync.history(TABLE, item_id)))  # newest first
        self._table = read_only_table(self.HEADERS, len(self._changes))
        for row, change in enumerate(self._changes):
            set_row(self._table, row, self._cells(change))
        self._table.resizeColumnsToContents()
        restore = QPushButton("Restore selected state")
        restore.clicked.connect(self._restore)
        layout = QVBoxLayout(self)
        layout.addWidget(self._table)
        layout.addWidget(restore)

    def _cells(self, change: Change) -> tuple[str, ...]:
        """One write as a row of the table."""
        when = datetime.fromtimestamp(change.stamp.wall_ms / 1000).strftime("%Y-%m-%d %H:%M:%S")
        writer = "this computer" if change.stamp.replica == self._sync.replica else change.stamp.replica[:8]
        state = change.row or {}
        return when, writer, "deleted" if change.row is None else "written", state.get("title", ""), state.get("assignee", ""), local_time(state.get("finished"))

    def _restore(self) -> None:
        """Bring the selected state back, and close."""
        row = self._table.currentRow()
        if row >= 0:
            # An ordinary local write of the old state, so it syncs to the other computers like any other.
            self._sync.restore(TABLE, self._item_id, self._changes[row].stamp)
            self.accept()
