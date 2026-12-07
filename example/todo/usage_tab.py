"""The "AWS usage" tab: what the syncing has done and what the bucket holds, with their size and estimated cost."""

from dsqlite import Stored, Usage

from .usage import HEADERS, usage_rows
from .widgets import TableTab, set_row

NOTE = (
    "What this computer's syncing has used of S3 since the application was started, and what the list holds in the bucket from every "
    "computer, which costs the storage price each month. The costs are estimates from the list prices of S3 Standard in us-east-1: they "
    "leave out the free tier and the notifications (SNS, SQS and DynamoDB). The AWS bill is what counts."
)


class UsageTab(TableTab):
    """A table of the usage (see usage_rows()), with a note on what the numbers are."""

    def __init__(self) -> None:
        super().__init__(HEADERS, NOTE, rows=len(usage_rows(Usage())))
        self._shown: tuple[Usage, Stored | None] | None = None
        self.show_usage(Usage())

    def fit_columns(self) -> None:
        """Make the first column as wide as the names of the rows."""
        self._table.resizeColumnToContents(0)

    def show_usage(self, usage: Usage, stored: Stored | None = None) -> None:
        """Show this usage and what the bucket holds (None if not measured yet), if they are not what is shown already."""
        if (usage, stored) == self._shown:
            return
        self._shown = (usage, stored)
        for row, usage_row in enumerate(usage_rows(usage, stored)):
            set_row(self._table, row, usage_row.cells())
