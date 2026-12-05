"""
What the syncing has used of AWS, and an estimate of what that costs.

dsqlite counts the S3 requests and bytes (``Sync.usage``); it has no prices. The prices here are list prices of
S3 Standard in us-east-1, in US dollars, as they were when this was written: check them against AWS's price list.
They differ by region and change, the free tier and the storage of the objects are not in them, and the
notifications (SNS, SQS and DynamoDB) are not counted, so the result is an estimate of the cost of the syncing
itself and not a bill.
"""

from dataclasses import dataclass

from dsqlite import Usage

TIER1_REQUEST_PRICE = 0.005 / 1000  # dollars per PUT or LIST request
TIER2_REQUEST_PRICE = 0.0004 / 1000  # dollars per GET or HEAD request
TRANSFER_OUT_PRICE = 0.09 / 2**30  # dollars per byte sent from S3 to the internet

HEADERS = ("", "Number", "Size", "Estimated cost")


@dataclass(frozen=True)
class UsageRow:
    """One row of the usage table: a kind of use, how many there were, their size in bytes (None if it has none) and the estimated cost in dollars."""

    name: str
    number: int
    size: int | None
    cost: float

    def cells(self) -> tuple[str, str, str, str]:
        """The row as the texts of the table's columns (see HEADERS)."""
        return self.name, f"{self.number:,}", "" if self.size is None else format_size(self.size), format_cost(self.cost)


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


def usage_rows(usage: Usage) -> list[UsageRow]:
    """The usage as the rows of the table: uploads, downloads, the other requests, and the total."""
    other_tier1 = usage.tier1_requests - usage.uploads  # the bucket listings
    other_tier2 = usage.tier2_requests - usage.downloads  # the checks of what was written
    rows = [
        UsageRow("Uploads", usage.uploads, usage.uploaded_bytes, usage.uploads * TIER1_REQUEST_PRICE),  # sending data to S3 is free, the request is not
        UsageRow("Downloads", usage.downloads, usage.downloaded_bytes, usage.downloads * TIER2_REQUEST_PRICE + usage.downloaded_bytes * TRANSFER_OUT_PRICE),
        UsageRow("Other requests", other_tier1 + other_tier2, None, other_tier1 * TIER1_REQUEST_PRICE + other_tier2 * TIER2_REQUEST_PRICE),
    ]
    total = UsageRow("Total", sum(row.number for row in rows), sum(row.size or 0 for row in rows), sum(row.cost for row in rows))
    return [*rows, total]
