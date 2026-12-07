"""The "Sync log" tab: the syncs of this computer that moved data, and its checks and clearings of the list, newest first."""

from collections.abc import Sequence

from .status import TRIGGERS
from .sync_log import EVENTS, HEADERS, Entry
from .times import exact
from .widgets import TableTab, set_row

NOTE = (
    "The syncs of this computer that sent or received changes of items: a sync that found nothing to send or receive is not listed. "
    '"Received but outdated" counts changes from other computers that were not applied, because this computer had a newer change of the same item. '
    "A check of the database (DB check) and a clearing of the list (Clear) are listed with their result."
)

# The widest text each column can hold, which the columns are fitted to (the numbers are narrower than their headers).
WIDEST = ("yesterday 00:00:00", max((*TRIGGERS.values(), *EVENTS.values()), key=len), "", "", "", "No inconsistencies were found")


class SyncLogTab(TableTab):
    """A table of what is logged (see SyncLog), with a note on what is listed."""

    def __init__(self) -> None:
        super().__init__(HEADERS, NOTE)
        self._shown: list[tuple[str, ...]] = []  # the texts of the table's rows, as last filled

    def fit_columns(self) -> None:
        """Make each column as wide as its header and its widest text."""
        sample = self._table.rowCount()  # a row of the widest texts, for as long as it takes to measure it
        self._table.insertRow(sample)
        set_row(self._table, sample, (*WIDEST, ""))
        self._table.resizeColumnsToContents()
        self._table.removeRow(sample)

    def show_entries(self, entries: Sequence[Entry]) -> None:
        """Show these syncs, if they are not what is shown already (the day of a time reads differently the next day)."""
        shown = [entry.cells() for entry in entries]
        if shown == self._shown:
            return
        self._shown = shown
        self._table.setRowCount(len(entries))
        for row, (entry, texts) in enumerate(zip(entries, shown, strict=True)):
            cells = set_row(self._table, row, (*texts, ""))  # the last is the cell of the empty last column
            cells[0].setToolTip(exact(entry.synced))  # the date and time themselves
            cells[len(HEADERS) - 1].setToolTip(entry.note)  # the whole result, which can be longer than the column is wide
