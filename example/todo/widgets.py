"""What the window and the dialogs have in common: a read-only table and a form dialog."""

from collections.abc import Sequence

from PySide6.QtWidgets import QAbstractItemView, QDialog, QDialogButtonBox, QFormLayout, QTableWidget, QTableWidgetItem, QWidget


def read_only_table(headers: Sequence[str], rows: int = 0) -> QTableWidget:
    """A table with these column headers, whose rows are selected whole and one at a time, and can not be edited."""
    table = QTableWidget(rows, len(headers))
    table.setHorizontalHeaderLabels(headers)
    table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
    table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
    table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
    return table


def set_row(table: QTableWidget, row: int, texts: Sequence[str]) -> list[QTableWidgetItem]:
    """Put a text in each cell of a row. Returns the cells, for a caller that styles them."""
    cells = [QTableWidgetItem(text) for text in texts]
    for column, cell in enumerate(cells):
        table.setItem(row, column, cell)
    return cells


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
