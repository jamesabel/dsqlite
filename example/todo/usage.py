"""
What the syncing has used of AWS, and an estimate of what that costs.

dsqlite counts the S3 requests and bytes (``Sync.usage``) and what the bucket holds (``Sync.stored()``); it has no
prices. The prices here are list prices of S3 Standard in us-east-1, in US dollars, as they were when this was
written: check them against AWS's price list. They differ by region and change, the free tier is not in them, and
the notifications (SNS, SQS and DynamoDB) are not counted, so the result is an estimate and not a bill.
"""

from dataclasses import dataclass

from dsqlite import Stored, Usage

TIER1_REQUEST_PRICE = 0.005 / 1000  # dollars per PUT or LIST request
TIER2_REQUEST_PRICE = 0.0004 / 1000  # dollars per GET or HEAD request
TRANSFER_OUT_PRICE = 0.09 / 2**30  # dollars per byte sent from S3 to the internet
STORAGE_PRICE = 0.023 / 2**30  # dollars per byte kept for a month

HEADERS = ("", "Number", "Size", "Estimated cost")
STORAGE_ROW = "Storage, per month"


@dataclass(frozen=True)
class UsageRow:
    """
    One row of the usage table: a kind of use, how many there were, their size in bytes and the estimated cost in
    dollars. A value is None if the row has none, or if it is not known yet.
    """

    name: str
    number: int | None
    size: int | None
    cost: float | None

    def cells(self) -> tuple[str, str, str, str]:
        """The row as the texts of the table's columns (see HEADERS). A value that is None is an empty cell."""
        return (
            self.name,
            "" if self.number is None else f"{self.number:,}",
            "" if self.size is None else format_size(self.size),
            "" if self.cost is None else format_cost(self.cost),
        )


def format_size(size: int) -> str:
    """A number of bytes for display, e.g. "1.5 kB"."""
    if size < 1000:
        return f"{size} B"
    value, unit = size / 1000, "kB"
    for larger_unit in ("MB", "GB"):
        if value < 1000:
            break
        value, unit = value / 1000, larger_unit
    return f"{value:.1f} {unit}"


def format_cost(dollars: float) -> str:
    """An amount for display. The amounts are small, so it has six decimals."""
    return f"${dollars:.6f}"


def usage_rows(usage: Usage, stored: Stored | None = None) -> list[UsageRow]:
    """
    The rows of the table. First what the syncing has done, each with its cost: the uploads, the downloads, the
    bucket listings (looking for other computers' changes), the upload checks (reading back what an upload wrote),
    and their total. Then the storage: what the bucket holds and what keeping it costs per month, which is a rate and
    so not part of the total. ``stored`` is None while it has not been measured, which leaves that row empty.
    """
    listings = usage.tier1_requests - usage.uploads  # every tier 1 request that is not an upload lists the bucket
    upload_checks = usage.tier2_requests - usage.downloads  # every tier 2 request that is not a download checks an upload
    rows = [
        UsageRow("Uploads", usage.uploads, usage.uploaded_bytes, usage.uploads * TIER1_REQUEST_PRICE),  # sending data to S3 is free, the request is not
        UsageRow("Downloads", usage.downloads, usage.downloaded_bytes, usage.downloads * TIER2_REQUEST_PRICE + usage.downloaded_bytes * TRANSFER_OUT_PRICE),
        UsageRow("Bucket listings", listings, None, listings * TIER1_REQUEST_PRICE),
        UsageRow("Upload checks", upload_checks, None, upload_checks * TIER2_REQUEST_PRICE),
    ]
    total = UsageRow("Total", sum(row.number or 0 for row in rows), sum(row.size or 0 for row in rows), sum(row.cost or 0.0 for row in rows))
    storage = UsageRow(STORAGE_ROW, None, None, None) if stored is None else UsageRow(STORAGE_ROW, stored.objects, stored.size, stored.size * STORAGE_PRICE)
    return [*rows, total, storage]
