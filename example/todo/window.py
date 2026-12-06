"""The main window: the list of items and what can be done with them, the AWS usage of the syncing, and the log of its syncs."""

import logging

from awsimple import AWSimpleException
from botocore.exceptions import BotoCoreError, ClientError
from PySide6.QtCore import Qt, QTimer
from PySide6.QtGui import QBrush, QCloseEvent, QColor, QIcon, QPalette
from PySide6.QtWidgets import QAbstractItemView, QDialog, QHBoxLayout, QLabel, QMainWindow, QMessageBox, QPushButton, QTableWidgetItem, QTabWidget, QVBoxLayout, QWidget

from dsqlite import BucketNotFoundError, DSQLiteError, SchemaMismatchError, Sync, Usage

from .bucket import create_bucket
from .check import DatabaseCheck, check_summary, check_text
from .constants import APPLICATION_NAME, APPLICATION_TITLE, SYNC_STOPPED
from .dialogs import HistoryDialog, ItemDialog, PreferencesDialog
from .log_tab import SyncLogTab
from .preferences import TodoPreferences
from .session import Session
from .status import status_text
from .store import Item, TodoStore
from .times import ago, exact
from .usage_tab import UsageTab
from .widgets import read_only_table, restore_columns, restore_geometry, saved_columns, saved_geometry, set_row

# The first column holds the check box of the selected item.
HEADERS = ("", "Title", "Description", "Assignee", "Created", "Modified", "Finished")
CHECK_COLUMN = 0
TITLE_COLUMN = 1
TIME_COLUMNS = (4, 5, 6)  # created, modified and finished
REFRESH_MS = 1000  # between rereading the local table, which is how other computers' changes get shown

log = logging.getLogger(APPLICATION_NAME)


class TodoWindow(QMainWindow):
    """
    The main window, with three tabs: the items, with a button for each thing that can be done with them, the AWS
    usage, and the log of the syncs that moved data. It owns the Session, and replaces it when the preferences change or the bucket has been created.

    :param preferences: the stored preferences, which the window also edits
    :param icon: the window's icon
    """

    def __init__(self, preferences: TodoPreferences, icon: QIcon) -> None:
        super().__init__()
        self._preferences = preferences
        self._session = Session(preferences)
        self._items: list[Item] = []
        self._shown: list[tuple[str, ...]] = []  # the texts of the table's rows, as last filled
        self._selected_id: str | None = None  # the id of the selected item, whose box is checked
        self._failure_shown = False
        self._check: DatabaseCheck | None = None  # the check of the database that is being made, if one is
        self._usage_of_closed_sessions = Usage()
        self.setWindowTitle(APPLICATION_TITLE)
        self.setWindowIcon(icon)
        self.resize(900, 420)

        self._table = read_only_table(HEADERS, spacer=True)  # "Finished" is then no wider than the other columns
        # The window draws the highlight of the selected item's row itself (see _paint_row()). The table's own
        # selection would highlight whichever row was clicked last, also the row whose box was just unchecked.
        self._table.setSelectionMode(QAbstractItemView.SelectionMode.NoSelection)
        self._table.setShowGrid(False)  # no lines between the cells, which stand out as bars across the highlight of the selected row
        self._selection_buttons: list[QPushButton] = []  # the buttons that act on the selected item
        self._table.doubleClicked.connect(self.edit)
        self._table.itemChanged.connect(self._box_changed)
        self._table.currentCellChanged.connect(self._row_entered)
        self._table.cellClicked.connect(self._cell_clicked)
        self._usage_tab = UsageTab()
        self._log_tab = SyncLogTab()
        self._tabs = QTabWidget()
        self._tabs.addTab(self._items_tab(), "Items")
        self._tabs.addTab(self._usage_tab, "AWS usage")
        self._tabs.addTab(self._log_tab, "Sync log")
        self.setCentralWidget(self._tabs)
        self._restore_layout()

        # The status bar: how the syncing is doing on the left, and what is synced with on the right.
        self._sync_status = QLabel()
        self._location = QLabel()
        self.statusBar().addWidget(self._sync_status, 1)
        self.statusBar().addPermanentWidget(self._location)
        self._select(None)  # nothing is selected at the start, also in an empty list, which refresh() does not fill

        # Other computers' changes arrive in the local table by themselves, so showing them is just rereading it.
        self._timer = QTimer(self)
        self._timer.timeout.connect(self.refresh)
        self._timer.start(REFRESH_MS)
        self.refresh()

    def _items_tab(self) -> QWidget:
        """The tab of the items: a row of buttons above the table. The buttons that act on the selected item are noted (see _select())."""
        buttons = QHBoxLayout()
        for label, action, needs_selection in (
            ("Add", self.add, False),
            ("Edit", self.edit, True),
            ("Finish / reopen", self.toggle_finished, True),
            ("Delete", self.delete, True),
            ("History", self.history, True),
            ("Sync", self.sync_now, False),
            ("DB check", self.check_database, False),
            ("Clear", self.clear, False),
            ("Preferences", self.preferences, False),
        ):
            button = QPushButton(label)
            button.clicked.connect(action)
            buttons.addWidget(button)
            if needs_selection:
                self._selection_buttons.append(button)
            if action == self.sync_now:
                button.setToolTip("Sync with the other computers now, instead of at the next poll")
                self._sync_button = button
            if action == self.check_database:
                button.setToolTip("Check that this computer's database and the bucket are consistent")
                self._check_button = button
            if action == self.clear:
                button.setToolTip("Delete the entire list, on every computer")
        buttons.addStretch()
        tab = QWidget()
        layout = QVBoxLayout(tab)
        layout.addLayout(buttons)
        layout.addWidget(self._table)
        return tab

    @property
    def _store(self) -> TodoStore:
        """The todo table of the current session."""
        return self._session.store

    @property
    def _sync(self) -> Sync:
        """The sync of the current session."""
        return self._session.sync

    # the session

    def preferences(self) -> None:
        """
        Edit the preferences. A new poll interval is given to the syncing as it runs; anything else (another bucket,
        list, database file or AWS profile) reopens the database and restarts syncing, and so does syncing that has
        stopped, which is how the user makes it try again.
        """
        before = self._preferences.session_settings()
        if PreferencesDialog(self, self._preferences).exec() == QDialog.DialogCode.Accepted:
            if self._preferences.session_settings() != before or self._sync.failure is not None:
                self._restart_session()
            else:
                self._sync.poll_s = self._preferences.poll_s

    def _restart_session(self) -> None:
        """Close the session and open one from the preferences as they are now."""
        self._drop_check()
        self._usage_of_closed_sessions += self._session.usage
        self._session.close()
        self._session = Session(self._preferences)
        self._failure_shown = False
        self.refresh()

    def close_session(self) -> None:
        """Stop refreshing and syncing, and close the database: the application is ending."""
        self.save_layout()
        self._timer.stop()
        self._drop_check()
        self._session.close()

    def usage(self) -> Usage:
        """What the syncing has used of S3 since the application was started."""
        return self._usage_of_closed_sessions + self._session.usage

    def _offer_to_create_bucket(self) -> None:
        """Syncing has stopped because the bucket does not exist: create it if the user wants that, and start syncing again."""
        bucket = self._preferences.bucket
        log.warning(f'S3 bucket "{bucket}" was not found')
        question = f'The S3 bucket "{bucket}" was not found, so syncing has stopped. Local changes are still saved.\n\nCreate the bucket now?'
        if QMessageBox.question(self, APPLICATION_TITLE, question) != QMessageBox.StandardButton.Yes:
            return  # syncing stays stopped until the preferences name a bucket that exists
        problem = create_bucket(self._preferences)
        if problem is None:
            self._restart_session()
        else:
            QMessageBox.warning(self, APPLICATION_TITLE, f"{problem}\n\n{SYNC_STOPPED}")

    def _show_failure(self) -> bool:
        """
        Tell the user, once, that syncing has stopped, if it has. Returns True if that started a new session, which
        has refreshed the window.
        """
        failure = self._sync.failure
        if failure is None or self._failure_shown:
            return False
        self._failure_shown = True
        if isinstance(failure, BucketNotFoundError):
            self._offer_to_create_bucket()
            return self._sync.failure is None
        if isinstance(failure, SchemaMismatchError):
            return self._follow()
        log.warning(f"syncing has stopped: {failure!r}")
        QMessageBox.critical(self, APPLICATION_TITLE, f"{SYNC_STOPPED}\n\n{failure!r}")
        return False

    def _follow(self) -> bool:
        """
        Syncing has stopped because the bucket has another version of the list than this computer: the list was
        cleared, on another computer or on this one (see Session.follow()). Returns True if syncing was started again.
        """
        self._drop_check()
        try:
            cleared = self._session.follow()
        except (BotoCoreError, ClientError, AWSimpleException, DSQLiteError) as e:
            log.warning(f"syncing has stopped: {e!r}")
            QMessageBox.critical(self, APPLICATION_TITLE, f"{SYNC_STOPPED}\n\n{e!r}")
            return False
        self._failure_shown = False
        if cleared:
            log.warning("the list was cleared on another computer")
            self._session.log.note("cleared", "Every item was deleted on this computer too")
            QMessageBox.information(self, APPLICATION_TITLE, "The list was cleared on another computer, so it has been cleared on this one too.")
        self.refresh()
        return True

    # the check of the database

    def check_database(self) -> None:
        """Check that the local database and the bucket are consistent. The check is made in the background, and refresh() shows what it found."""
        if self._check is None:
            self._check = DatabaseCheck(self._sync)
            self._check.start()
            self._check_button.setEnabled(False)

    def _show_check(self) -> None:
        """Tell the user what the check of the database found, if one has just been made."""
        check = self._check
        if check is not None and not check.is_alive() and check.result is not None:
            self._check = None
            self._check_button.setEnabled(True)
            self._session.log.note("check", check_summary(check.result, check.problem))
            show = QMessageBox.information if check.result.ok else QMessageBox.warning
            show(self, APPLICATION_TITLE, check_text(check.result, check.problem))

    def _drop_check(self) -> None:
        """Wait for a check that is being made, and forget it: the sync that it checks is about to be replaced."""
        if self._check is not None:
            self._check.join()
            self._check = None
            self._check_button.setEnabled(True)

    # the list

    def refresh(self) -> None:
        """Show the local table, the usage and the sync log as they are now, what a check found, and a failure of the syncing if there is a new one."""
        if self._show_failure():
            return
        self._show_check()
        self._location.setText(f"s3://{self._preferences.bucket}/{self._preferences.list_name}, this computer is replica {self._sync.replica[:8]}")
        self._sync_status.setText(status_text(self._sync.status))
        self._sync_button.setEnabled(self._sync.failure is None)  # there is nothing to ask of syncing that has stopped
        self._usage_tab.show_usage(self.usage(), self._session.storage.stored)
        self._log_tab.show_entries(self._session.log.entries())
        items = self._store.items()
        # The times are shown as how long ago they were, so the texts change with time as well as with the items.
        shown = [("", item.title, item.description, item.assignee, ago(item.created), ago(item.modified), ago(item.finished)) for item in items]
        if items == self._items and shown == self._shown:
            return
        self._items, self._shown = items, shown
        self._table.blockSignals(True)  # filling the table is not the user selecting
        try:
            self._table.setRowCount(len(items))
            for row, (item, texts) in enumerate(zip(items, shown, strict=True)):
                cells = set_row(self._table, row, (*texts, ""))  # the last is the cell of the empty last column, so that a highlight spans the row
                for column, when in zip(TIME_COLUMNS, (item.created, item.modified, item.finished), strict=True):
                    cells[column].setToolTip(exact(when))  # the date and time themselves
                cells[CHECK_COLUMN].setFlags(cells[CHECK_COLUMN].flags() | Qt.ItemFlag.ItemIsUserCheckable)
                if item.finished is not None:  # the title is struck out (and the row is gray, see _paint_row())
                    font = cells[TITLE_COLUMN].font()
                    font.setStrikeOut(True)
                    cells[TITLE_COLUMN].setFont(font)
        finally:
            self._table.blockSignals(False)
        self._table.resizeColumnToContents(CHECK_COLUMN)
        self._select(self._selected_id if any(item.id == self._selected_id for item in items) else None)  # the selection is kept if the item is still there

    # the selection

    def selected(self) -> Item | None:
        """The selected item, if one is: the one whose box is checked."""
        return next((item for item in self._items if item.id == self._selected_id), None)

    def _select(self, item_id: str | None) -> None:
        """
        Make this the selected item (None for no item): its box is the one that is checked, and its row is
        highlighted. The buttons that act on the selected item are enabled only if there is one.
        """
        self._selected_id = item_id
        for button in self._selection_buttons:
            button.setEnabled(item_id is not None)
        self._table.blockSignals(True)  # the changes made here are not the user's
        try:
            for row, item in enumerate(self._items):
                is_selected = item.id == item_id
                self._table.item(row, CHECK_COLUMN).setCheckState(Qt.CheckState.Checked if is_selected else Qt.CheckState.Unchecked)
                self._paint_row(row, item, is_selected)
        finally:
            self._table.blockSignals(False)

    def _paint_row(self, row: int, item: Item, is_selected: bool) -> None:
        """Give a row its colours: highlighted if its item is the selected one, else plain, or gray if the item is finished."""
        palette = self._table.palette()
        if is_selected:
            background, foreground = palette.brush(QPalette.ColorRole.Highlight), palette.brush(QPalette.ColorRole.HighlightedText)
        else:
            background, foreground = QBrush(), QBrush(QColor("gray")) if item.finished is not None else QBrush()  # an empty brush is the table's own colour
        for column in range(self._table.columnCount()):
            cell = self._table.item(row, column)
            cell.setBackground(background)
            cell.setForeground(foreground)

    def _box_changed(self, cell: QTableWidgetItem) -> None:
        """The user checked a box, which selects its item, or unchecked the box of the selected item, which selects none."""
        if cell.column() == CHECK_COLUMN:
            self._select(self._items[cell.row()].id if cell.checkState() == Qt.CheckState.Checked else None)

    def _row_entered(self, row: int, column: int, previous_row: int, previous_column: int) -> None:
        """The user moved to another row, by the keyboard or the mouse: its item is selected."""
        if row != previous_row and 0 <= row < len(self._items):
            self._select(self._items[row].id)

    def _cell_clicked(self, row: int, column: int) -> None:
        """The user clicked in a row, which selects its item. A click in the box column is left to the box (see _box_changed())."""
        if column != CHECK_COLUMN:
            self._select(self._items[row].id)

    # what the buttons do

    def add(self) -> None:
        """Ask for a new item and add it."""
        dialog = ItemDialog(self)
        if dialog.exec() == QDialog.DialogCode.Accepted:
            self._store.add(*dialog.values())
            self.refresh()

    def edit(self) -> None:
        """Edit the selected item."""
        item = self.selected()
        if item is not None:
            dialog = ItemDialog(self, item)
            if dialog.exec() == QDialog.DialogCode.Accepted:
                self._store.edit(item.id, *dialog.values())
                self.refresh()

    def toggle_finished(self) -> None:
        """Finish the selected item, or reopen it if it is finished."""
        item = self.selected()
        if item is not None:
            self._store.set_finished(item.id, item.finished is None)
            self.refresh()

    def delete(self) -> None:
        """Delete the selected item."""
        item = self.selected()
        if item is not None:
            self._store.delete(item.id)
            self.refresh()

    def clear(self) -> None:
        """Delete the entire list, on every computer, if the user is sure."""
        question = "Delete the entire list?\n\nEvery item is deleted, on every computer, with its history. This can not be undone."
        if QMessageBox.question(self, APPLICATION_TITLE, question) != QMessageBox.StandardButton.Yes:
            return
        self._drop_check()
        try:
            self._session.clear()
            self._session.log.note("clear", "Every item was deleted, on this computer and in the bucket")
        except (BotoCoreError, ClientError, AWSimpleException, DSQLiteError) as e:
            log.warning(f"the list was not cleared: {e!r}")
            self._session.log.note("clear", f"The list was not cleared: {e!r}")
            QMessageBox.warning(self, APPLICATION_TITLE, f"The list was not cleared.\n\n{e!r}")
        self._failure_shown = False
        self.refresh()

    def sync_now(self) -> None:
        """Sync now, instead of at the next poll. The syncing itself stays in the background, so the window does not wait for it."""
        self._sync.wake()

    def history(self) -> None:
        """Show the history of the selected item, from which an earlier state can be restored."""
        item = self.selected()
        if item is not None:
            HistoryDialog(self, self._sync, item.id, self._preferences).exec()
            self.refresh()

    # where things are

    def save_layout(self) -> None:
        """Keep where the window is, which tab is shown and how wide the columns are, in the preferences."""
        self._preferences.window_geometry = saved_geometry(self)
        self._preferences.window_tab = self._tabs.currentIndex()
        self._preferences.items_columns = saved_columns(self._table)
        self._preferences.usage_columns = self._usage_tab.saved_columns()
        self._preferences.log_columns = self._log_tab.saved_columns()

    def _restore_layout(self) -> None:
        """Put everything where save_layout() last found it. The first time there is nothing to restore, and it stays as built."""
        restore_geometry(self, self._preferences.window_geometry)
        self._tabs.setCurrentIndex(self._preferences.window_tab)
        restore_columns(self._table, self._preferences.items_columns)
        self._usage_tab.restore_columns(self._preferences.usage_columns)
        self._log_tab.restore_columns(self._preferences.log_columns)

    # showing and hiding

    def toggle_visible(self) -> None:
        """Hide the window if it is shown, else show it in front."""
        if self.isVisible():
            self.save_layout()
            self.hide()
        else:
            self.show_in_front()

    def show_in_front(self) -> None:
        """Show the window, restored if it is minimized, in front of the other windows."""
        self.setWindowState(self.windowState() & ~Qt.WindowState.WindowMinimized)
        self.show()
        self.raise_()
        self.activateWindow()

    def closeEvent(self, event: QCloseEvent) -> None:
        """Closing the window keeps the application in the system tray; Quit is in the tray menu."""
        event.ignore()
        self.save_layout()
        self.hide()
