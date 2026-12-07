"""What the window and the dialogs have in common: a read-only table, a tab that is one, a form dialog, and saving and restoring where things are."""

from collections.abc import Sequence

from PySide6.QtCore import QByteArray
from PySide6.QtGui import QShowEvent
from PySide6.QtWidgets import QAbstractItemView, QDialog, QDialogButtonBox, QFormLayout, QLabel, QTableWidget, QTableWidgetItem, QVBoxLayout, QWidget

# How a selected row is drawn: one band in the highlight colour. Without it the Windows 11 style draws a short
# vertical bar at the left of every cell of the row, which reads as a mark on each cell and not as one selected row.
SELECTED_ROW_STYLE = "QTableView::item:selected { background-color: palette(highlight); color: palette(highlighted-text); }"


def read_only_table(headers: Sequence[str], rows: int = 0, spacer: bool = False) -> QTableWidget:
    """
    A table with these column headers, whose rows are selected whole and one at a time, and can not be edited.

    :param headers: the header of each column
    :param rows: the number of rows to start with
    :param spacer: add an empty last column that takes the width that is left, so that the last of the columns given is no wider than it needs to be
    """
    if spacer:
        headers = [*headers, ""]
    table = QTableWidget(rows, len(headers))
    table.setHorizontalHeaderLabels(headers)
    table.horizontalHeader().setStretchLastSection(spacer)
    table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
    table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
    table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
    table.setStyleSheet(SELECTED_ROW_STYLE)
    return table


def set_row(table: QTableWidget, row: int, texts: Sequence[str]) -> list[QTableWidgetItem]:
    """Put a text in each cell of a row. Returns the cells, for a caller that styles them."""
    cells = [QTableWidgetItem(text) for text in texts]
    for column, cell in enumerate(cells):
        table.setItem(row, column, cell)
    return cells


def table_texts(table: QTableWidget, columns: int) -> list[list[str]]:
    """The texts of the first ``columns`` columns of a table, row by row."""
    return [[table.item(row, column).text() for column in range(columns)] for row in range(table.rowCount())]


class TableTab(QWidget):
    """
    A tab that is a read-only table above a note on what the table lists. The table has an empty last column that
    takes the width that is left. A subclass fills the table, and says in fit_columns() how wide its columns are
    until the user changes them.

    :param headers: the header of each column
    :param note: what the table lists, in words for the user
    :param rows: the number of rows to start with
    """

    def __init__(self, headers: Sequence[str], note: str, rows: int = 0) -> None:
        super().__init__()
        self._columns = len(headers)  # without the empty last column
        self._table = read_only_table(headers, rows, spacer=True)
        label = QLabel(note)
        label.setWordWrap(True)
        layout = QVBoxLayout(self)
        layout.addWidget(self._table)
        layout.addWidget(label)
        self._fit = True  # fit the columns when the tab is first shown, unless the user's widths are restored

    def showEvent(self, event: QShowEvent) -> None:
        """The tab is shown: the first time, fit the columns, whose texts only now have their final font."""
        super().showEvent(event)
        if self._fit:
            self._fit = False
            self.fit_columns()

    def fit_columns(self) -> None:
        """Give the columns the widths they have until the user changes them. A subclass says how."""
        raise NotImplementedError

    def saved_columns(self) -> str:
        """The widths of the table's columns, to keep in the preferences."""
        return saved_columns(self._table)

    def restore_columns(self, saved: str) -> None:
        """Give the table's columns the widths that were saved, if any were: the user's widths are then kept as they are."""
        restore_columns(self._table, saved)
        self._fit = self._fit and not saved

    def cells(self) -> list[list[str]]:
        """The texts of the table, row by row, without the empty last column."""
        return table_texts(self._table, self._columns)


class FormDialog(QDialog):
    """
    A dialog that is a form with OK and Cancel buttons. A subclass adds its rows to ``form``, then calls
    add_buttons(), and keeps OK enabled only while the form can be accepted with set_acceptable().
    """

    def __init__(self, parent: QWidget | None, title: str) -> None:
        super().__init__(parent)
        self.setWindowTitle(title)
        self.form = QFormLayout(self)
        self._buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        self._buttons.accepted.connect(self.accept)
        self._buttons.rejected.connect(self.reject)

    def add_buttons(self) -> None:
        """Add the OK and Cancel buttons as the last row of the form."""
        self.form.addRow(self._buttons)

    def set_acceptable(self, acceptable: bool) -> None:
        """Enable OK only if what the form holds can be accepted."""
        self._buttons.button(QDialogButtonBox.StandardButton.Ok).setEnabled(acceptable)


# Where the user has put things, as text that can be kept in the preferences: Qt's own saved state, in hex.


def _to_text(state: QByteArray) -> str:
    """A saved state as text."""
    return bytes(state.toHex().data()).decode()


def _from_text(text: str) -> QByteArray:
    """The saved state of a text (the reverse of _to_text())."""
    return QByteArray.fromHex(text.encode())


def saved_geometry(widget: QWidget) -> str:
    """The position and size of a window or dialog, maximized or not, to restore with restore_geometry()."""
    return _to_text(widget.saveGeometry())


def restore_geometry(widget: QWidget, saved: str) -> None:
    """Put a window or dialog where it was when saved_geometry() gave this. An empty text (nothing saved yet) leaves it as it is."""
    if saved:
        widget.restoreGeometry(_from_text(saved))


def saved_columns(table: QTableWidget) -> str:
    """The widths and order of a table's columns, to restore with restore_columns(). It starts with the number of columns."""
    return f"{table.columnCount()}:{_to_text(table.horizontalHeader().saveState())}"


def restore_columns(table: QTableWidget, saved: str) -> None:
    """
    Give a table's columns the widths and order they had when saved_columns() gave this. Nothing saved yet, or saved
    of a table with another number of columns (an earlier version of the application), leaves them as they are.
    """
    count, _separator, state = saved.partition(":")
    if state and count == str(table.columnCount()):
        table.horizontalHeader().restoreState(_from_text(state))
