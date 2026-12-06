"""The todo table. Plain msqlite: nothing here knows that the table is synced."""

from dataclasses import dataclass

from msqlite import Database

from dsqlite import uuid7

from .times import now

# The id is a version 7 UUID, not an auto-increment integer, so items created on different computers never collide.
SCHEMA = """
CREATE TABLE IF NOT EXISTS todo (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    assignee TEXT NOT NULL,
    created TEXT NOT NULL,   -- UTC, ISO 8601
    modified TEXT NOT NULL,
    finished TEXT            -- NULL until the item is finished
)
"""


@dataclass(frozen=True)
class Item:
    """One row of the todo table. The times are UTC, ISO 8601."""

    id: str
    title: str
    description: str
    assignee: str
    created: str
    modified: str
    finished: str | None


class TodoStore:
    """The items of the todo table."""

    def __init__(self, db: Database) -> None:
        """Create the table in the database if it is not there yet."""
        self._db = db
        with db.write() as tx:
            tx.execute(SCHEMA)

    def items(self) -> list[Item]:
        """Every item: the unfinished ones first, each group oldest first."""
        with self._db.read() as tx:
            rows = tx.execute("SELECT id, title, description, assignee, created, modified, finished FROM todo ORDER BY finished IS NOT NULL, created, id").fetchall()
        return [Item(*row) for row in rows]

    def add(self, title: str, description: str, assignee: str) -> None:
        """Add an unfinished item."""
        created = now()
        with self._db.write() as tx:
            tx.execute("INSERT INTO todo VALUES (?, ?, ?, ?, ?, ?, NULL)", (str(uuid7()), title, description, assignee, created, created))

    def edit(self, item_id: str, title: str, description: str, assignee: str) -> None:
        """Replace the text of an item."""
        with self._db.write() as tx:
            tx.execute("UPDATE todo SET title = ?, description = ?, assignee = ?, modified = ? WHERE id = ?", (title, description, assignee, now(), item_id))

    def set_finished(self, item_id: str, finished: bool) -> None:
        """Mark an item as finished now, or as not finished."""
        modified = now()
        with self._db.write() as tx:
            tx.execute("UPDATE todo SET finished = ?, modified = ? WHERE id = ?", (modified if finished else None, modified, item_id))

    def clear(self) -> None:
        """Delete every item."""
        with self._db.write() as tx:
            tx.execute("DELETE FROM todo")

    def delete(self, item_id: str) -> None:
        """Delete an item."""
        with self._db.write() as tx:
            tx.execute("DELETE FROM todo WHERE id = ?", (item_id,))
