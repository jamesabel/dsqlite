"""The dialogs: preferences, one item, and the history of an item."""

from PySide6.QtWidgets import QComboBox, QDialog, QFileDialog, QHBoxLayout, QLineEdit, QPlainTextEdit, QPushButton, QSpinBox, QVBoxLayout, QWidget

from dsqlite import Change, Sync

from .constants import APPLICATION_TITLE, MAX_POLL_S, MIN_POLL_S, POLL_UNITS, TABLE
from .preferences import TodoPreferences, default_database_file
from .store import Item
from .times import day_and_time
from .widgets import FormDialog, read_only_table, restore_columns, restore_geometry, saved_columns, saved_geometry, set_row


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
        # The poll interval is a number and its unit. It is shown in the unit it was entered in.
        unit = preferences.poll_unit if preferences.poll_unit in POLL_UNITS and preferences.poll_s % POLL_UNITS[preferences.poll_unit] == 0 else "seconds"
        self.poll_interval = QSpinBox()
        self.poll_interval.setToolTip("How often to look for other computers' changes when no notification arrives. Each look costs S3 requests.")
        self.poll_unit = QComboBox()
        self.poll_unit.addItems(list(POLL_UNITS))
        self.poll_unit.setCurrentText(unit)
        self._unit_changed(unit)
        self.poll_interval.setValue(preferences.poll_s // POLL_UNITS[unit])
        self.poll_unit.currentTextChanged.connect(self._unit_changed)
        poll_row = QHBoxLayout()
        poll_row.addWidget(self.poll_interval)
        poll_row.addWidget(self.poll_unit)
        poll_row.addStretch()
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
        self.form.addRow("Poll interval", poll_row)
        self.add_buttons()
        self.setMinimumWidth(560)

    def _changed(self) -> None:
        """The bucket or the list name was edited: they are required, and the list name gives the default database file."""
        list_name = self.list_name.text().strip()
        self.set_acceptable(bool(self.bucket.text().strip()) and bool(list_name) and "/" not in list_name)
        self.database_file.setPlaceholderText(str(default_database_file(list_name or "todo")))

    def _unit_changed(self, unit: str) -> None:
        """The unit of the poll interval was chosen: the number keeps its value, within what can be entered in that unit."""
        seconds = POLL_UNITS[unit]
        self.poll_interval.setRange(max(1, -(-MIN_POLL_S // seconds)), MAX_POLL_S // seconds)  # the shortest is rounded up to a whole unit

    def poll_s(self) -> int:
        """The poll interval that is entered, in seconds."""
        return self.poll_interval.value() * POLL_UNITS[self.poll_unit.currentText()]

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
        self._preferences.poll_s = self.poll_s()
        self._preferences.poll_unit = self.poll_unit.currentText()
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
    """
    Every recorded write of one item, from any computer, with the option to bring one back.

    :param parent: the window the dialog belongs to
    :param sync: the sync that has the history
    :param item_id: the id of the item
    :param preferences: where the dialog's position, size and column widths are kept between uses
    """

    HEADERS = ("When", "Written by", "Change", "Title", "Assignee", "Finished")

    def __init__(self, parent: QWidget, sync: Sync, item_id: str, preferences: TodoPreferences) -> None:
        super().__init__(parent)
        self.setWindowTitle("History")
        self.resize(760, 320)
        self._preferences = preferences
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
        restore_geometry(self, preferences.history_geometry)
        restore_columns(self._table, preferences.history_columns)

    def done(self, result: int) -> None:
        """The dialog is closing, however it was closed: keep where it is and how wide its columns are for the next time."""
        self._preferences.history_geometry = saved_geometry(self)
        self._preferences.history_columns = saved_columns(self._table)
        super().done(result)

    def _cells(self, change: Change) -> tuple[str, ...]:
        """One write as a row of the table."""
        # An item that was in the table before its writes were recorded (after starting over) has no time of writing.
        when = day_and_time(change.stamp.wall_ms / 1000) if change.stamp.wall_ms else "before syncing"
        writer = "this computer" if change.stamp.replica == self._sync.replica else change.stamp.replica[:8]
        state = change.row or {}
        return when, writer, "deleted" if change.row is None else "written", state.get("title", ""), state.get("assignee", ""), day_and_time(state.get("finished"))

    def _restore(self) -> None:
        """Bring the selected state back, and close."""
        row = self._table.currentRow()
        if row >= 0:
            # An ordinary local write of the old state, so it syncs to the other computers like any other.
            self._sync.restore(TABLE, self._item_id, self._changes[row].stamp)
            self.accept()
