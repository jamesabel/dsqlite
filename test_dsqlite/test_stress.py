"""
A stress test of the syncing: several nodes that write, sync, restart, crash, join late and clear the database at
random, and whose databases must end up as an oracle says. All tests here are AI-authored (Claude Code), with their
helpers.

It is part of a local test run and is skipped in CI (where the environment variable ``CI`` is set, as GitHub Actions
does): it takes about a minute, and a run is not the same twice. Its tests have the marker ``stress``::

    uv run pytest -m stress          # it alone
    uv run pytest -m "not stress"    # everything else

AWS is mocked with moto like in every other test. The environment sets how it runs:

- ``DSQLITE_STRESS_S``: how long each of the two tests keeps its nodes busy, in seconds (default 30).
- ``DSQLITE_STRESS_SEED``: the seed of the random operations (default: a new one each run, which a failure names).
  The test that takes the nodes in turn does the same operations for the same seed; the one with threads does not,
  since their timing is not the seed's.
- ``DSQLITE_STRESS_NODES``: how many nodes there are at the start (default 5).

What must hold in the end, and at times during the run: every node has the same rows; they are the rows the oracle
expects (of the writes made since the database was last cleared, the one with the greatest stamp of each row); and
``Sync.check()`` finds every node's database and the bucket consistent.
"""

import contextlib
import itertools
import os
import random
import threading
import time
from pathlib import Path

import pytest

from dsqlite import NewerSchemaError, Stamp, Sync, start_over

from .helpers import make_database

DURATION_S = float(os.environ.get("DSQLITE_STRESS_S", "30"))
SEED = int(os.environ.get("DSQLITE_STRESS_SEED", random.SystemRandom().randrange(1_000_000)))
NODES = int(os.environ.get("DSQLITE_STRESS_NODES", "5"))

SCHEMA = "CREATE TABLE files (path TEXT PRIMARY KEY, size INTEGER, note TEXT)"
KEYS = 12  # few, so that the nodes write the same rows
SETTLE_S = 120.0  # how long the nodes may take to agree once they have stopped writing

type Row = tuple[object, ...]

# Every test of this module: marked, and not run in CI.
pytestmark = [pytest.mark.stress, pytest.mark.skipif(bool(os.environ.get("CI")), reason="the stress test is run locally, not in CI")]


class Crash(Exception):
    """A node's process ends in the middle of a push: after the upload, before it is recorded."""


class Node:
    """One database file with its Sync, and a log of what was written to it. ``background``: its Sync runs its thread."""

    def __init__(self, directory: Path, bucket: str, name: str, background: bool = False) -> None:
        self.name, self.bucket, self.background = name, bucket, background
        self.db = make_database(directory, SCHEMA, name=name)
        self.version = 1  # the schema version, which counts the clears: one more for each
        self.writes: list[tuple[int, str, Stamp, Row | None]] = []  # each write: the version it was made under, key, stamp, row
        self.new = True  # new to the bucket: it has not synced since it was made or started over
        self.sync = self._new_sync()
        self._start()

    def _new_sync(self) -> Sync:
        """
        The Sync of the next run of the node's application. A snapshot is due often, so that some nodes start from one.

        Nodes that are taken in turn keep no change object that a snapshot includes (``keep_changes_s=0``), so every
        snapshot deletes them and every sync looks for a snapshot to start from again. Nodes with threads keep them
        for the default time: the time is what lets a node finish reading what another is about to delete.
        """
        polls = {"poll_s": 2.0, "local_poll_s": 0.05} if self.background else {"poll_s": 60.0, "keep_changes_s": 0.0}
        return Sync(self.db, self.bucket, "db", ["files"], schema_version=self.version, snapshot_every=20, **polls)

    def _start(self) -> None:
        if self.background:
            self.sync.start()

    def stop(self) -> None:
        if self.background:
            self.sync.stop()

    def rows(self) -> list[Row]:
        with self.db.read() as tx:
            return [tuple(row) for row in tx.execute("SELECT * FROM files ORDER BY path").fetchall()]

    def write(self, generator: random.Random) -> None:
        """
        One transaction that writes one to three rows (an insert or update, a REPLACE, or a delete each), read back,
        and logged with the stamp that dsqlite gave each write.
        """
        wrote: dict[str, Row | None] = {}
        with self.db.write() as tx:
            for number in generator.sample(range(KEYS), generator.randrange(1, 4)):
                key, kind = f"k{number}", generator.randrange(8)
                row = (key, generator.randrange(1000), self.name)
                if kind < 2:
                    tx.execute("DELETE FROM files WHERE path = ?", (key,))
                elif kind < 4:
                    tx.execute("INSERT OR REPLACE INTO files VALUES (?, ?, ?)", row)
                else:
                    tx.execute("INSERT INTO files VALUES (?, ?, ?) ON CONFLICT (path) DO UPDATE SET size = excluded.size, note = excluded.note", row)
                wrote[key] = None if kind < 2 else row
        if not self.background:  # with the thread, a peer's newer write may have been applied since
            with self.db.read() as tx:
                for key, row in wrote.items():
                    found = tx.execute("SELECT * FROM files WHERE path = ?", (key,)).fetchone()
                    assert (None if found is None else tuple(found)) == row, f"{self.name} does not read what it wrote to {key}"
        for key in wrote:
            local = [change for change in self.sync.history("files", key) if change.origin == "local"]
            if local:  # none: a delete of a row that was not there is no write
                row = local[-1].row
                self.writes.append((self.version, key, local[-1].stamp, None if row is None else (row["path"], row["size"], row["note"])))

    def restart(self) -> None:
        """The node's application ends and runs again."""
        self.stop()
        self.sync = self._new_sync()
        self._start()

    def crash_in_push(self) -> None:
        """Sync with a push that ends after its upload, and run again: the next push must repeat it and lose nothing."""

        def crash(*args: object, **kwargs: object) -> None:
            raise Crash

        self.sync._local.finish_push = crash  # type: ignore[method-assign]
        with contextlib.suppress(Crash):
            self.do_sync()
        self.restart()

    def _replace(self, version: int) -> None:
        """Throw the node's rows away and start over as a version, as an application's clear or schema change does. The Sync is not started."""
        self.stop()
        with self.db.write() as tx:
            tx.execute("DELETE FROM files")
        start_over(self.db)
        self.new = True
        self.version = version
        self.sync = self._new_sync()

    def _join(self) -> None:
        """Make the node's version the bucket's, or go on to the one that another node has made meanwhile, and start."""
        while True:
            try:
                self.sync.change_schema()
                break
            except NewerSchemaError as e:
                self._replace(e.version)
        self._start()

    def clear(self) -> None:
        """Clear the database on every node: the next schema version, with the same schema (as the todo example's Clear)."""
        self._replace(self.version + 1)
        self._join()

    def follow(self, newer: NewerSchemaError) -> None:
        """Another node has cleared the database: clear it here too."""
        self._replace(newer.version)
        self._join()

    def do_sync(self) -> int:
        """Sync on the calling thread, following a clear. Returns how much there was to do."""
        try:
            result = self.sync.sync()
        except NewerSchemaError as e:
            self.follow(e)
            result = self.sync.sync()
        if self.new:
            self.new = False
            self._written_again()
        return result.pushed + result.applied + result.superseded + len(result.held)

    def _written_again(self) -> None:
        """
        After the first sync of a node that is new to the bucket: what it wrote before, and the bucket did not know,
        counts as written at that sync if the others may have forgotten a delete of the row (which, with
        ``keep_changes_s=0``, is at once). dsqlite has recorded that as a second write of the same row, which is
        the stamp that the log gets.
        """
        logged = {stamp for version, _key, stamp, _row in self.writes if version == self.version}
        again: dict[Stamp, Stamp] = {}
        for key in {key for version, key, _stamp, _row in self.writes if version == self.version}:
            local = [change for change in self.sync.history("files", key) if change.origin == "local"]
            for before, after in itertools.pairwise(local):
                if before.stamp in logged and after.stamp not in logged and (before.op, before.row) == (after.op, after.row):
                    again[before.stamp] = after.stamp
        self.writes = [(version, key, again.get(stamp, stamp) if version == self.version else stamp, row) for version, key, stamp, row in self.writes]

    def follow_if_told(self) -> None:
        """If the background thread has ended because of a clear on another node, follow it. Any other fault is the test's failure."""
        failure = self.sync.failure
        if isinstance(failure, NewerSchemaError):
            self.follow(failure)
        elif failure is not None:
            raise failure


def expected(nodes: list[Node]) -> list[Row]:
    """The oracle: of the writes made under the newest version (since the last clear), the one with the greatest stamp of each row."""
    newest = max(node.version for node in nodes)
    winners: dict[str, tuple[Stamp, Row | None]] = {}
    for node in nodes:
        for version, key, stamp, row in node.writes:
            if version == newest and (key not in winners or stamp > winners[key][0]):
                winners[key] = (stamp, row)
    return sorted(row for _stamp, row in winners.values() if row is not None)


def settle(nodes: list[Node]) -> None:
    """Sync the nodes in turn until none has anything left to do."""
    for _round in range(20):
        if not sum(node.do_sync() for node in nodes):
            return
    raise AssertionError("the nodes did not settle")


def histories(nodes: list[Node], state: list[Row], want: list[Row]) -> str:
    """For a failure: every node's history of the rows that are not as expected, and what the node logged that it wrote to them."""
    lines = []
    for key in sorted({str(row[0]) for row in set(state) ^ set(want)}):
        for node in nodes:
            lines.append(f"{key} on {node.name} (version {node.version}, replica {node.sync.replica[:6]}):")
            lines += [f"    {change.origin} {change.op} {change.stamp.wall_ms}.{change.stamp.counter} {change.stamp.replica[:6]} {change.row}" for change in node.sync.history("files", key)]
            lines += [f"    logged: version {version} {stamp.wall_ms}.{stamp.counter} {row}" for version, logged, stamp, row in node.writes if logged == key][-3:]
    return "\n".join(lines)


def verify(nodes: list[Node]) -> None:
    """What must hold once the nodes have settled (see the module's docstring)."""
    states = {node.name: node.rows() for node in nodes}
    want = expected(nodes)
    for name, state in states.items():
        assert state == want, f"{name} does not have the expected rows:\n{state}\n{want}\n{histories(nodes, state, want)}"
    for node in nodes:
        result = node.sync.check()
        assert result.ok, f"{node.name}: {[str(issue) for issue in result.issues]}"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_stress_nodes_in_turn(tmp_path: Path, bucket: str) -> None:
    print(f"DSQLITE_STRESS_SEED={SEED} DSQLITE_STRESS_S={DURATION_S} DSQLITE_STRESS_NODES={NODES}")
    generator = random.Random(SEED)
    nodes = [Node(tmp_path, bucket, f"n{number}") for number in range(NODES)]
    counts = dict.fromkeys(("write", "sync", "restart", "crash", "snapshot", "join", "clear", "verify"), 0)
    deadline = time.monotonic() + DURATION_S
    steps = 0
    while time.monotonic() < deadline:
        steps += 1
        node, roll = generator.choice(nodes), generator.random()
        if roll < 0.55:
            node.write(generator)
            counts["write"] += 1
        elif roll < 0.90:
            node.do_sync()
            counts["sync"] += 1
        elif roll < 0.94:
            node.restart()
            counts["restart"] += 1
        elif roll < 0.96:
            node.crash_in_push()
            counts["crash"] += 1
        elif roll < 0.98:
            node.do_sync()
            node.sync.snapshot()
            counts["snapshot"] += 1
        elif roll < 0.99:
            if len(nodes) < NODES + 3:  # a node that joins late, with nothing: it starts from a snapshot, or follows a clear
                nodes.append(Node(tmp_path, bucket, f"n{len(nodes)}"))
                counts["join"] += 1
        else:
            node.do_sync()
            node.clear()
            counts["clear"] += 1
        if steps % 250 == 0:  # not only at the end: a failure is then near what caused it
            settle(nodes)
            verify(nodes)
            counts["verify"] += 1
    settle(nodes)
    verify(nodes)
    print(f"{steps} steps: {counts}, {len(expected(nodes))} rows, schema version {nodes[0].version}")
    assert counts["write"] and counts["sync"]


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_stress_nodes_at_once_with_background_threads(tmp_path: Path, bucket: str, thread_failure_expected: None) -> None:
    print(f"DSQLITE_STRESS_SEED={SEED} DSQLITE_STRESS_S={DURATION_S} DSQLITE_STRESS_NODES={NODES}")
    nodes = [Node(tmp_path, bucket, f"n{number}", background=True) for number in range(NODES)]
    stop = threading.Event()
    failures: list[BaseException] = []
    counts = dict.fromkeys(("write", "restart", "clear", "read"), 0)
    counting = threading.Lock()

    def count(what: str) -> None:
        with counting:
            counts[what] += 1

    def work(node: Node, generator: random.Random) -> None:
        """One node's application: it writes, and at times runs again or clears the database, while its Sync's thread syncs."""
        try:
            while not stop.is_set():
                node.follow_if_told()
                roll = generator.random()
                if roll < 0.97:
                    node.write(generator)
                    count("write")
                elif roll < 0.99:
                    node.restart()
                    count("restart")
                else:
                    node.clear()
                    count("clear")
                time.sleep(generator.random() * 0.02)
        except Exception as e:
            failures.append(e)
            stop.set()
            raise

    def read() -> None:
        """Reads of every node's rows while they are written and synced: none fails, and none sees a row twice."""
        try:
            while not stop.is_set():
                for node in nodes:
                    paths = [row[0] for row in node.rows()]
                    assert len(paths) == len(set(paths)) <= KEYS
                    count("read")
                time.sleep(0.01)
        except Exception as e:
            failures.append(e)
            stop.set()
            raise

    threads = [threading.Thread(target=work, args=(node, random.Random(SEED * 1000 + number))) for number, node in enumerate(nodes)]
    threads.append(threading.Thread(target=read))
    try:
        for thread in threads:
            thread.start()
        stop.wait(DURATION_S)
        stop.set()
        for thread in threads:
            thread.join()
        assert not failures, failures
        # The nodes have stopped writing: their threads bring them to the same rows, each following the clears it has not yet.
        deadline = time.monotonic() + SETTLE_S
        while True:
            for node in nodes:
                node.follow_if_told()
            want = expected(nodes)
            if all(node.rows() == want and not node.sync.status.unpushed for node in nodes) and len({node.version for node in nodes}) == 1:
                break
            assert time.monotonic() < deadline, f"the nodes did not agree: {[(node.name, node.version, len(node.rows())) for node in nodes]}, expected {len(want)} rows"
            time.sleep(0.1)
    finally:
        stop.set()
        for node in nodes:
            node.sync.stop()
    # The next run of each node, which also deletes what a node may have written under a version that was being cleared.
    for node in nodes:
        node.background = False
        node.restart()
    settle(nodes)
    verify(nodes)
    print(f"{counts}, {len(expected(nodes))} rows, schema version {nodes[0].version}")
    assert counts["write"] and counts["read"]
