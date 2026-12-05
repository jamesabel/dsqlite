"""The "AWS usage" tab: what the syncing has done and what the bucket holds, with their size and estimated cost."""

from PySide6.QtGui import QShowEvent
from PySide6.QtWidgets import QLabel, QVBoxLayout, QWidget

from dsqlite import Stored, Usage

from .usage import HEADERS, usage_rows
from .widgets import read_only_table, restore_columns, saved_columns, set_row

NOTE = (
    "What this computer's syncing has used of S3 since the application was started, and what the list holds in the bucket from every "
    "computer, which costs the storage price each month. The costs are estimates from the list prices of S3 Standard in us-east-1: they "
    "leave out the free tier and the notifications (SNS, SQS and DynamoDB). The AWS bill is what counts."
)


class UsageTab(QWidget):
    """A table of the usage (see usage_rows()), with a note on what the numbers are."""

    def __init__(self) -> None:
        super().__init__()
        self._shown: tuple[Usage, Stored | None] | None = None
        self._table = read_only_table(HEADERS, len(usage_rows(Usage())), spacer=True)
        note = QLabel(NOTE)
        note.setWordWrap(True)
        layout = QVBoxLayout(self)
        layout.addWidget(self._table)
        layout.addWidget(note)
        self._fit_names = True  # make the first column as wide as the names of the rows, unless the user's widths are restored
        self.show_usage(Usage())

    def showEvent(self, event: QShowEvent) -> None:
        """The tab is shown: the first time, fit the first column to the names of the rows, which only now have their final font."""
        super().showEvent(event)
        if self._fit_names:
            self._fit_names = False
            self._table.resizeColumnToContents(0)

    def saved_columns(self) -> str:
        """The widths of the table's columns, to keep in the preferences."""
        return saved_columns(self._table)

    def restore_columns(self, saved: str) -> None:
        """Give the table's columns the widths that were saved, if any were: the user's widths are then kept as they are."""
        restore_columns(self._table, saved)
        self._fit_names = self._fit_names and not saved

    def show_usage(self, usage: Usage, stored: Stored | None = None) -> None:
        """Show this usage and what the bucket holds (None if not measured yet), if they are not what is shown already."""
        if (usage, stored) == self._shown:
            return
        self._shown = (usage, stored)
        for row, usage_row in enumerate(usage_rows(usage, stored)):
            set_row(self._table, row, usage_row.cells())

    def cells(self) -> list[list[str]]:
        """The texts of the table, row by row, without the empty last column."""
        return [[self._table.item(row, column).text() for column in range(len(HEADERS))] for row in range(self._table.rowCount())]
