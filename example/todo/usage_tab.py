"""The "AWS usage" tab: the transfers of the syncing, their size and their estimated cost."""

from PySide6.QtWidgets import QLabel, QVBoxLayout, QWidget

from dsqlite import Usage

from .usage import HEADERS, usage_rows
from .widgets import read_only_table, set_row

NOTE = (
    "What this computer's syncing has used of S3 since the application was started. The cost is an estimate from the list prices "
    "of S3 Standard in us-east-1: it leaves out storage, the free tier and the notifications (SNS, SQS and DynamoDB). The AWS bill is what counts."
)


class UsageTab(QWidget):
    """A table of the usage (see usage_rows()), with a note on what the numbers are."""

    def __init__(self) -> None:
        super().__init__()
        self._shown: Usage | None = None
        self._table = read_only_table(HEADERS, len(usage_rows(Usage())))
        self._table.horizontalHeader().setStretchLastSection(True)
        note = QLabel(NOTE)
        note.setWordWrap(True)
        layout = QVBoxLayout(self)
        layout.addWidget(self._table)
        layout.addWidget(note)
        self.show_usage(Usage())

    def show_usage(self, usage: Usage) -> None:
        """Show this usage, if it is not what is shown already."""
        if usage == self._shown:
            return
        self._shown = usage
        for row, usage_row in enumerate(usage_rows(usage)):
            set_row(self._table, row, usage_row.cells())

    def cells(self) -> list[list[str]]:
        """The texts of the table, row by row."""
        return [[self._table.item(row, column).text() for column in range(self._table.columnCount())] for row in range(self._table.rowCount())]
