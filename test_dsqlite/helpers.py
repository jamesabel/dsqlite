"""
What the test modules share: making databases, reading them, waiting, and the errors AWS answers with.

Everything here is AI-authored (Claude Code).
"""

import time
from collections.abc import Callable
from pathlib import Path

from botocore.exceptions import ClientError, EndpointConnectionError
from msqlite import Database

# The table that most tests sync.
FILES_SCHEMA = "CREATE TABLE files (path TEXT PRIMARY KEY, size INTEGER, note TEXT)"

# For a Sync whose background thread a test waits for: it looks for something to do this often, in seconds.
FAST = {"poll_s": 0.1, "local_poll_s": 0.05}
# For one whose background thread must sync only when the test makes it: its poll interval is far longer than a test,
# so a local write, a notification or wake() is what delivers a change in time.
WOKEN = {"poll_s": 3600.0, "local_poll_s": 0.05}

_databases: list[Database] = []  # those made by make_database() in the current test


def make_database(directory: Path, *statements: str, name: str = "a") -> Database:
    """
    A new database ``<name>.sqlite`` in a directory, after running the statements (its schema, usually) in one
    transaction. It is closed when the test ends (see the close_databases fixture), also if the test fails.
    """
    db = Database(directory / f"{name}.sqlite")
    _databases.append(db)
    execute(db, *statements)
    return db


def close_databases() -> None:
    """Close the databases that make_database() made."""
    while _databases:
        _databases.pop().close()


def execute(db: Database, *statements: str) -> None:
    """Run the statements in one transaction."""
    with db.write() as tx:
        for statement in statements:
            tx.execute(statement)


def rows(db: Database, table: str = "files", order_by: str = "path") -> list[tuple[object, ...]]:
    """Every row of a table, in the order of a column."""
    with db.read() as tx:
        return [tuple(row) for row in tx.execute(f"SELECT * FROM {table} ORDER BY {order_by}").fetchall()]


def trigger_tables(db: Database) -> dict[str, str]:
    """The table of each trigger in the database, by trigger name."""
    with db.read() as tx:
        return {str(row[0]): str(row[1]) for row in tx.execute("SELECT name, tbl_name FROM sqlite_master WHERE type = 'trigger'").fetchall()}


def wait_for(condition: Callable[[], bool], timeout_s: float = 30.0) -> None:
    """Wait until a condition holds, and fail the test if it does not in time."""
    deadline = time.monotonic() + timeout_s
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


def offline_error() -> EndpointConnectionError:
    """What botocore raises when AWS can not be reached."""
    return EndpointConnectionError(endpoint_url="https://s3.amazonaws.com")


def client_error(code: str, status: int, operation: str = "ListObjectsV2") -> ClientError:
    """What botocore raises when AWS refuses a request, with the error code and HTTP status of the refusal."""
    return ClientError({"Error": {"Code": code, "Message": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, operation)
