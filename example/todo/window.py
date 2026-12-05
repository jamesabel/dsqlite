"""The main window: the list of items and what can be done with them, and the AWS usage of the syncing."""

import logging

from PySide6.QtCore import QTimer
from PySide6.QtGui import QCloseEvent, QColor, QIcon
from PySide6.QtWidgets import QDialog, QHBoxLayout, QMainWindow, QMessageBox, QPushButton, QTabWidget, QVBoxLayout, QWidget

from dsqlite import Sync, Usage

from .bucket import bucket_is_missing, create_bucket
from .constants import APPLICATION_NAME, APPLICATION_TITLE, SYNC_STOPPED
from .dialogs import HistoryDialog, ItemDialog, PreferencesDialog
from .preferences import TodoPreferences
from .session import Session
from .store import Item, TodoStore
from .times import local_time
from .usage_tab import UsageTab
from .widgets import read_only_table, set_row

HEADERS = ("Title", "Description", "Assignee", "Created", "Modified", "Finished")
REFRESH_MS = 1000  # between rereading the local table, which is how other computers' changes get shown

log = logging.getLogger(APPLICATION_NAME)


class TodoWindow(QMainWindow):
    """
    The main window, with two tabs: the items, with a button for each thing that can be done with them, and the AWS
    usage. It owns the Session, and replaces it when the preferences change or the bucket has been created.

    :param preferences: the stored preferences, which the window also edits
    :param icon: the window's icon
    """

    def __init__(self, preferences: TodoPreferences, icon: QIcon) -> None:
        super().__init__()
        self._preferences = preferences
        self._session = Session(preferences)
        self._items: list[Item] = []
        self._failure_shown = False
        self._usage_of_closed_sessions = Usage()
        self.setWindowTitle(APPLICATION_TITLE)
        self.setWindowIcon(icon)
        self.resize(900, 420)

        self._table = read_only_table(HEADERS)
        self._table.horizontalHeader().setStretchLastSection(True)
        self._table.doubleClicked.connect(self.edit)
        self._usage_tab = UsageTab()
        tabs = QTabWidget()
        tabs.addTab(self._items_tab(), "Items")
        tabs.addTab(self._usage_tab, "AWS usage")
        self.setCentralWidget(tabs)

        # Other computers' changes arrive in the local table by themselves, so showing them is just rereading it.
        self._timer = QTimer(self)
        self._timer.timeout.connect(self.refresh)
        self._timer.start(REFRESH_MS)
        self.refresh()

    def _items_tab(self) -> QWidget:
        """The tab of the items: a row of buttons above the table."""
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
        """Edit the preferences, then reopen the database and restart syncing with them."""
        if PreferencesDialog(self, self._preferences).exec() == QDialog.DialogCode.Accepted:
            self._restart_session()

    def _restart_session(self) -> None:
        """Close the session and open one from the preferences as they are now."""
        self._usage_of_closed_sessions += self._sync.usage
        self._session.close()
        self._session = Session(self._preferences)
        self._failure_shown = False
        self.refresh()

    def close_session(self) -> None:
        """Stop refreshing and syncing, and close the database: the application is ending."""
        self._timer.stop()
        self._session.close()

    def usage(self) -> Usage:
        """What the syncing has used of S3 since the application was started."""
        return self._usage_of_closed_sessions + self._sync.usage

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
        if bucket_is_missing(failure):
            self._offer_to_create_bucket()
            return self._sync.failure is None
        log.warning(f"syncing has stopped: {failure!r}")
        QMessageBox.critical(self, APPLICATION_TITLE, f"{SYNC_STOPPED}\n\n{failure!r}")
        return False

    # the list

    def refresh(self) -> None:
        """Show the local table and the usage as they are now, and a failure of the syncing if there is a new one."""
        self.statusBar().showMessage(f"s3://{self._preferences.bucket}/{self._preferences.list_name}, this computer is replica {self._sync.replica[:8]}")
        if self._show_failure():
            return
        self._usage_tab.show_usage(self.usage())
        items = self._store.items()
        if items == self._items:
            return
        selected = self.selected()
        self._items = items
        self._table.setRowCount(len(items))
        for row, item in enumerate(items):
            cells = set_row(self._table, row, (item.title, item.description, item.assignee, local_time(item.created), local_time(item.modified), local_time(item.finished)))
            if item.finished is not None:  # gray, with the title struck out
                for column, cell in enumerate(cells):
                    font = cell.font()
                    font.setStrikeOut(column == 0)
                    cell.setFont(font)
                    cell.setForeground(QColor("gray"))
            if selected is not None and item.id == selected.id:
                self._table.selectRow(row)

    def selected(self) -> Item | None:
        """The selected item, if one is."""
        row = self._table.currentRow()
        return self._items[row] if 0 <= row < len(self._items) else None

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

    def history(self) -> None:
        """Show the history of the selected item, from which an earlier state can be restored."""
        item = self.selected()
        if item is not None:
            HistoryDialog(self, self._sync, item.id).exec()
            self.refresh()

    # showing and hiding

    def toggle_visible(self) -> None:
        """Hide the window if it is shown, else show it in front."""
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
