"""
A stress test of the syncing: several nodes that write, sync, restart, crash, join late and clear the database at
random, and whose databases must end up as an oracle says. All tests and fixtures here are AI-authored (Claude
Code), with their helpers.

It is part of a local test run and is skipped in CI (where the environment variable ``CI`` is set, as GitHub Actions
does): it takes a minute and a half, and a run is not the same twice. Its tests have the marker ``stress``::

    uv run pytest -m stress          # it alone
    uv run pytest -m "not stress"    # everything else

There are two tests. One takes the nodes in turn, in the test's process. In the other each node is a process of its
own (``run_node()``), with the thread of its Sync and one that reads, so the nodes write and sync at once and
nothing but the bucket and the test's oracle is shared.

AWS is mocked with moto like in every other test; the processes reach the test's moto through its server (the
``endpoint`` fixture). The environment sets how it runs:

- ``DSQLITE_STRESS_S``: how long each of the two tests keeps its nodes busy, in seconds (default 30).
- ``DSQLITE_STRESS_SEED``: the seed of the random operations (default: a new one each run, which a failure names).
  The test that takes the nodes in turn does the same operations for the same seed; the one with processes does
  not, since their timing is not the seed's.
- ``DSQLITE_STRESS_NODES``: how many nodes the test that takes them in turn has at the start (default 5).
- ``DSQLITE_STRESS_PROCESSES``: how many processes, a node each, the other test has (default 8).
- ``DSQLITE_STRESS_STATUS``: set to 1 for a status line while a test runs: one line of the terminal that each
  update writes over (a carriage return, never a new line), with the time and what has been done so far. It
  is written past pytest's capture, so ``-s`` is not needed.

The database is large for much of a run: besides the few small rows that every node keeps writing, it has
``BIG_KEYS`` rows of ``BIG_CHARS`` characters each, which a node writes all at once (``Node.fill()``, as an
application that imports data) and one at a time. Together they are more than a snapshot part
(``dsqlite._bucket.SNAPSHOT_PART_BYTES``), so the snapshots of a run are in several parts, the nodes that join or
were away start from such snapshots, and a push holds megabytes. Each test ends with a snapshot of the full database
that must have several parts, and a new node that starts from it.

What must hold in the end, and at times during the run: every node has the same rows; they are the rows the oracle
expects (of the writes made since the database was last cleared, the one with the greatest stamp of each row); and
``Sync.check()`` finds every node's database and the bucket consistent.
"""

import collections
import contextlib
import itertools
import logging
import multiprocessing
import os
import queue
import random
import socket
import sys
import threading
import time
import traceback
import zlib
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

import pytest
from awsimple import S3Access, is_mock
from msqlite import Database
from tobool import to_bool_strict

from dsqlite import NewerSchemaError, Stamp, Sync, start_over
from dsqlite._bucket import SNAPSHOT_PART_BYTES

from .helpers import FILES_SCHEMA, close_databases, make_database, rows

DURATION_S = float(os.environ.get("DSQLITE_STRESS_S", "30"))
SEED = int(os.environ.get("DSQLITE_STRESS_SEED", random.SystemRandom().randrange(1_000_000)))
NODES = int(os.environ.get("DSQLITE_STRESS_NODES", "5"))
PROCESSES = int(os.environ.get("DSQLITE_STRESS_PROCESSES", "8"))
STATUS = to_bool_strict(os.environ.get("DSQLITE_STRESS_STATUS"))

KEYS = 12  # the small rows: few, so that the nodes write the same rows
BIG_KEYS = 8  # the large rows
BIG_CHARS = (1 << 20, 2 << 20)  # how long the note of a large row is: at least, and less than
BIG_WRITE = 0.03  # how many of the writes also write one large row
SETTLE_S = 300.0  # how long the nodes may take to agree once they have stopped writing
COUNTED = ("write", "fill", "restart", "clear", "read")  # what the processes count that they have done

# A snapshot counts two bytes for each character of a text, so the large rows alone are more than one part.
assert BIG_KEYS * BIG_CHARS[0] * 2 > SNAPSHOT_PART_BYTES

type Row = tuple[object, ...]  # a row as the test compares and logs it: see brief()
type Write = tuple[str, int, tuple[str, int, str] | None]  # a write of a row: its key, how it is written (see Node._commit()), the row or None for a delete
type Logged = tuple[int, str, Stamp, Row | None]  # a write as a node logs it: the version it was made under, key, stamp, row

# Every test of this module: marked, and not run in CI.
pytestmark = [pytest.mark.stress, pytest.mark.skipif(to_bool_strict(os.environ.get("CI")), reason="the stress test is run locally, not in CI")]


def brief(values: tuple[object, ...]) -> Row:
    """A row with each long text as its length and checksum, so that megabytes are neither kept for the oracle nor printed."""
    return tuple(f"{len(value)} characters, crc {zlib.crc32(value.encode()):08x}" if isinstance(value, str) and len(value) > 100 else value for value in values)


def snapshot_parts(bucket: str, version: int) -> int:
    """How many parts the snapshot with the most parts has, of those that the bucket has under a schema version."""
    root = "db/" if version == 1 else f"db/v{version}/"
    parts = collections.Counter(key.rsplit("/", 1)[0] for key in S3Access(bucket).keys(f"{root}snapshot-parts/"))
    return max(parts.values(), default=0)


class Status:
    """
    The status line of a test, for a terminal, if ``DSQLITE_STRESS_STATUS`` is set: how long the test has run and
    what it has done. An update is written over the one before it (a carriage return and no new line), so it stays
    one line however long the test runs. It is written whole, whatever the terminal's width (the owner, 2026-12-06).
    """

    def __init__(self, capsys: pytest.CaptureFixture[str], test: str) -> None:
        self._capsys, self._test = capsys, test
        self._start = time.monotonic()
        self._updated = 0.0  # when the line was last written
        self._width = 0  # of what is on the line

    def update(self, counts: dict[str, int], note: str = "", now: bool = False) -> None:
        """Say what the test has done, and what it is doing if that is worth a note. Unless it is to be ``now``, an update soon after another is left out."""
        if not STATUS or (not now and time.monotonic() - self._updated < 0.5):
            return
        self._updated = time.monotonic()
        line = f"{self._test} {self._updated - self._start:.0f}/{DURATION_S:.0f}s " + (f"{note}: " if note else "") + ", ".join(f"{what}={done}" for what, done in counts.items())
        with self._capsys.disabled():  # pytest keeps what a test prints, and this is for now
            sys.stdout.write("\r" + line.ljust(self._width))
            sys.stdout.flush()
        self._width = len(line)

    def close(self) -> None:
        """The test is over: what follows on the terminal starts on a line of its own."""
        if self._width:
            with self._capsys.disabled():
                sys.stdout.write("\n")
                sys.stdout.flush()


class Crash(Exception):
    """A node's process ends in the middle of a push: after the upload, before it is recorded."""


class Node:
    """
    One database file with its Sync, and a log of what was written to it. ``background``: its Sync runs its thread.
    A node of a database that there is already (``db``) goes on from the version and the log that it is given.
    """

    def __init__(self, directory: Path, bucket: str, name: str, background: bool = False, db: Database | None = None, version: int = 1, writes: list[Logged] | None = None) -> None:
        self.name, self.bucket, self.background = name, bucket, background
        self.db = make_database(directory, FILES_SCHEMA, name=name) if db is None else db
        self.version = version  # the schema version, which counts the clears: one more for each
        self.writes: list[Logged] = [] if writes is None else writes  # each write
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
        """The node's rows, as the oracle has them."""
        return [brief(row) for row in rows(self.db)]

    def paths(self) -> list[str]:
        """The primary key of each of the node's rows."""
        with self.db.read() as tx:
            return [str(row[0]) for row in tx.execute("SELECT path FROM files").fetchall()]

    def _big(self, number: int, generator: random.Random) -> tuple[str, int, str]:
        """A large row: megabytes of a text that no other write has (and that compresses well, for the mocked bucket's memory)."""
        word = f"{self.name}-{generator.randrange(10**9)} "
        return (f"big{number}", generator.randrange(1000), word * (generator.randrange(*BIG_CHARS) // len(word)))

    def write(self, generator: random.Random) -> None:
        """
        One transaction that writes one to three small rows (an insert or update, a REPLACE, or a delete each), and
        at times a large row as well.
        """
        writes: list[Write] = []
        for number in generator.sample(range(KEYS), generator.randrange(1, 4)):
            kind = generator.randrange(8)
            writes.append((f"k{number}", kind, None if kind < 2 else (f"k{number}", generator.randrange(1000), self.name)))
        if generator.random() < BIG_WRITE:
            number, kind = generator.randrange(BIG_KEYS), generator.randrange(8)
            writes.append((f"big{number}", kind, None if kind < 2 else self._big(number, generator)))
        self._commit(writes)

    def fill(self, generator: random.Random) -> None:
        """One transaction that writes every large row, as an application that imports data: the database is then several snapshot parts."""
        self._commit([(f"big{number}", 4, self._big(number, generator)) for number in range(BIG_KEYS)])

    def _commit(self, writes: list[Write]) -> None:
        """
        Make the writes in one transaction (kind 0 and 1: a delete, 2 and 3: a REPLACE, above: an insert or update),
        read them back, and log each with the stamp that dsqlite gave it.
        """
        with self.db.write() as tx:
            for key, kind, row in writes:
                if row is None:
                    tx.execute("DELETE FROM files WHERE path = ?", (key,))
                elif kind < 4:
                    tx.execute("INSERT OR REPLACE INTO files VALUES (?, ?, ?)", row)
                else:
                    tx.execute("INSERT INTO files VALUES (?, ?, ?) ON CONFLICT (path) DO UPDATE SET size = excluded.size, note = excluded.note", row)
        if not self.background:  # with the thread, a peer's newer write may have been applied since
            with self.db.read() as tx:
                for key, _kind, row in writes:
                    found = tx.execute("SELECT * FROM files WHERE path = ?", (key,)).fetchone()
                    assert (None if found is None else tuple(found)) == row, f"{self.name} does not read what it wrote to {key}"
        for key, _kind, _row in writes:
            local = [change for change in self.sync.history("files", key) if change.origin == "local"]
            if local:  # none: a delete of a row that was not there is no write
                row = local[-1].row
                self.writes.append((self.version, key, local[-1].stamp, None if row is None else brief((row["path"], row["size"], row["note"]))))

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


def winners(newest: int, logs: Iterable[list[Logged]]) -> list[Row]:
    """The oracle: of the writes that the nodes logged under the newest version (since the last clear), the one with the greatest stamp of each row."""
    won: dict[str, tuple[Stamp, Row | None]] = {}
    for log in logs:
        for version, key, stamp, row in log:
            if version == newest and (key not in won or stamp > won[key][0]):
                won[key] = (stamp, row)
    return sorted(row for _stamp, row in won.values() if row is not None)


def expected(nodes: list[Node]) -> list[Row]:
    """What the oracle says the rows of every node are."""
    return winners(max(node.version for node in nodes), [node.writes for node in nodes])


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
            for change in node.sync.history("files", key):
                row = None if change.row is None else brief(tuple(change.row.values()))
                lines.append(f"    {change.origin} {change.op} {change.stamp.wall_ms}.{change.stamp.counter} {change.stamp.replica[:6]} {row}")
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


def large_snapshot(nodes: list[Node], directory: Path, bucket: str, generator: random.Random) -> int:
    """
    The end of each test, with nodes that have settled and are synced on the calling thread: a node writes every
    large row, its snapshot of the full database has several parts, and a new node that starts from it has the rows
    of the others. Returns the number of parts.
    """
    nodes[0].fill(generator)
    settle(nodes)
    assert len(nodes[0].rows()) >= BIG_KEYS
    key = nodes[0].sync.snapshot()
    stem = key.rsplit("/", 1)[1].removesuffix(".json.gz")
    parts = len([part for part in S3Access(bucket).keys(key.rsplit("/", 2)[0] + "/snapshot-parts/") if f"/{stem}/" in part])
    assert parts > 1, f"a snapshot of {BIG_KEYS} large rows has {parts} parts"
    late = Node(directory, bucket, f"n{len(nodes)}")  # the snapshot has deleted the change objects, so it is all there is to start from
    nodes.append(late)
    settle(nodes)
    verify(nodes)
    assert len(late.rows()) >= BIG_KEYS
    return parts


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_stress_nodes_in_turn(tmp_path: Path, bucket: str, capsys: pytest.CaptureFixture[str]) -> None:
    print(f"DSQLITE_STRESS_SEED={SEED} DSQLITE_STRESS_S={DURATION_S} DSQLITE_STRESS_NODES={NODES}")
    status = Status(capsys, "in turn")
    generator = random.Random(SEED)
    nodes = [Node(tmp_path, bucket, f"n{number}") for number in range(NODES)]
    nodes[0].fill(generator)  # large from the start
    counts = dict.fromkeys(("write", "fill", "sync", "restart", "crash", "snapshot", "join", "clear", "verify"), 0)
    most_parts = 0  # of any snapshot that was looked at
    deadline = time.monotonic() + DURATION_S
    steps = 0
    while time.monotonic() < deadline:
        steps += 1
        node, roll = generator.choice(nodes), generator.random()
        if roll < 0.55:
            node.write(generator)
            counts["write"] += 1
        elif roll < 0.89:
            node.do_sync()
            counts["sync"] += 1
        elif roll < 0.93:
            node.restart()
            counts["restart"] += 1
        elif roll < 0.95:
            node.crash_in_push()
            counts["crash"] += 1
        elif roll < 0.97:
            node.do_sync()
            node.sync.snapshot()
            most_parts = max(most_parts, snapshot_parts(bucket, node.version))
            counts["snapshot"] += 1
        elif roll < 0.98:
            if len(nodes) < NODES + 3:  # a node that joins late, with nothing: it starts from a snapshot, or follows a clear
                nodes.append(Node(tmp_path, bucket, f"n{len(nodes)}"))
                counts["join"] += 1
        elif roll < 0.99:
            node.fill(generator)
            counts["fill"] += 1
        else:
            node.do_sync()
            node.clear()
            counts["clear"] += 1
        if steps % 250 == 0:  # not only at the end: a failure is then near what caused it
            settle(nodes)
            verify(nodes)
            most_parts = max(most_parts, snapshot_parts(bucket, nodes[0].version))
            counts["verify"] += 1
        status.update(counts | {"parts": most_parts})
    status.update(counts | {"parts": most_parts}, "the last checks", now=True)
    status.close()
    settle(nodes)
    verify(nodes)
    most_parts = max(most_parts, large_snapshot(nodes, tmp_path, bucket, generator))
    print(f"{steps} steps: {counts}, {len(expected(nodes))} rows, schema version {nodes[0].version}, snapshots of up to {most_parts} parts")
    assert counts["write"] and counts["sync"]


class ErrorLogs(logging.Handler):
    """Keeps the error-level log records of a node's process, which fail the test as they do in the test's own process."""

    def __init__(self) -> None:
        super().__init__(logging.ERROR)
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


def run_node(
    directory: Path,
    bucket: str,
    endpoint: str,
    number: int,
    seed: int,
    counts: Any,  # of what the processes have done, in the order of COUNTED
    state: Any,  # of each process, its schema version and how many changes it has yet to push
    stop: Any,  # set: stop writing
    finish: Any,  # set: end
    results: Any,  # the queue of what the processes tell the test: ("writes" | "done" | "failure", number, what)
) -> None:
    """
    A process of the test with processes: one node's application, which writes, and at times imports large rows,
    runs again or clears the database, while its Sync's thread syncs and another thread reads. Once told to stop it
    sends the log of its writes and goes on syncing, and following the clears of others, until it is told to finish.
    """
    # The bucket is the one that the test's process mocks, which its moto server gives to this process.
    os.environ.update(AWSIMPLE_USE_MOTO_MOCK="0", AWS_ENDPOINT_URL=endpoint, AWS_ACCESS_KEY_ID="testing", AWS_SECRET_ACCESS_KEY="testing", AWS_DEFAULT_REGION="us-east-1")
    threading.excepthook = lambda args: None  # a Sync's thread ends with an exception when another node has cleared the database
    errors = ErrorLogs()
    logging.getLogger().addHandler(errors)
    generator = random.Random(seed * 1000 + number)
    failures: list[BaseException] = []
    node: Node | None = None

    def count(what: str) -> None:
        with counts.get_lock():
            counts[COUNTED.index(what)] += 1

    def report(node: Node) -> None:
        state[2 * number], state[2 * number + 1] = node.version, int(node.sync.status.unpushed)

    def read(node: Node) -> None:
        """Reads of the node's rows while they are written and synced: none fails, and none sees a row twice."""
        try:
            while not stop.is_set():
                paths = node.paths()
                assert len(paths) == len(set(paths)) <= KEYS + BIG_KEYS
                count("read")
                time.sleep(0.01)
        except Exception as e:
            failures.append(e)
            stop.set()
            raise

    try:
        node = Node(directory, bucket, f"n{number}", background=True, db=make_database(directory, name=f"n{number}"))
        reader = threading.Thread(target=read, args=(node,))
        reader.start()
        try:
            while not stop.is_set():
                node.follow_if_told()
                # A clear is rare: it is every node's, and a version that lasts a second or two never has a snapshot.
                roll = generator.random()
                if roll < 0.969:
                    node.write(generator)
                    count("write")
                elif roll < 0.974:
                    node.fill(generator)
                    count("fill")
                elif roll < 0.999:
                    node.restart()
                    count("restart")
                else:
                    node.clear()
                    count("clear")
                report(node)
                time.sleep(generator.random() * 0.02)
        finally:
            stop.set()
            reader.join()
        assert not failures, failures
        results.put(("writes", number, node.writes))
        while not finish.is_set():
            node.follow_if_told()
            report(node)
            time.sleep(0.1)
        node.stop()
        assert not errors.messages, errors.messages
        results.put(("done", number, node.version))
    except Exception:
        stop.set()
        results.put(("failure", number, traceback.format_exc()))
        raise
    finally:
        if node is not None:
            node.sync.stop()
        close_databases()


def received(results: Any, processes: list[Any], kind: str) -> dict[int, Any]:
    """What each process has sent of a kind, by its number. A process that fails, or ends without a word, fails the test."""
    messages: dict[int, Any] = {}
    deadline = time.monotonic() + SETTLE_S
    while len(messages) < len(processes):
        try:
            sent, number, what = results.get(timeout=0.5)
        except queue.Empty:
            ended = [number for number, process in enumerate(processes) if process.exitcode is not None and number not in messages]
            assert not ended, f"the processes of the nodes {ended} have ended"
            assert time.monotonic() < deadline, f"only the nodes {sorted(messages)} have sent their {kind}"
            continue
        if sent == "failure":
            pytest.fail(f"the process of n{number} failed:\n{what}")
        assert sent == kind, f"n{number} sent its {sent}, not its {kind}"
        messages[number] = what
    return messages


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.fixture
def endpoint() -> Iterator[str]:
    """
    The URL of a moto server for the test's processes. It answers from the moto of this process, so a bucket made
    here (the ``bucket`` fixture) is the bucket that they sync through.
    """
    if not is_mock():
        pytest.skip("the processes share the moto of the test's process, which real AWS has none of")
    from moto.moto_server.threaded_moto_server import ThreadedMotoServer  # needs flask, so not imported for the other test

    requests = logging.getLogger("werkzeug")  # it logs every request
    level = requests.level
    requests.setLevel(logging.WARNING)
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=port, verbose=False)
    server.start()
    yield f"http://127.0.0.1:{port}"
    server.stop()
    requests.setLevel(level)


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_stress_nodes_at_once_in_processes(tmp_path: Path, bucket: str, endpoint: str, capsys: pytest.CaptureFixture[str]) -> None:
    print(f"DSQLITE_STRESS_SEED={SEED} DSQLITE_STRESS_S={DURATION_S} DSQLITE_STRESS_PROCESSES={PROCESSES}")
    status = Status(capsys, "processes")
    context = multiprocessing.get_context("spawn")  # a new interpreter each, on every platform
    dbs = [make_database(tmp_path, FILES_SCHEMA, name=f"n{number}") for number in range(PROCESSES)]
    counts = context.Array("q", len(COUNTED))
    state = context.Array("q", 2 * PROCESSES)  # zeros until a process has its Sync
    stop, finish = context.Event(), context.Event()
    results = context.Queue()
    processes = [context.Process(target=run_node, args=(tmp_path, bucket, endpoint, number, SEED, counts, state, stop, finish, results)) for number in range(PROCESSES)]
    most_parts = 0  # of any snapshot that was looked at

    def progress() -> dict[str, int]:
        return dict(zip(COUNTED, counts[:], strict=True)) | {"parts": most_parts}

    try:
        for process in processes:
            process.start()
        deadline = time.monotonic() + DURATION_S
        while not stop.wait(0.5) and time.monotonic() < deadline:
            most_parts = max(most_parts, snapshot_parts(bucket, max(1, *state[::2])))
            status.update(progress())
        stop.set()
        status.update(progress(), "stopping", now=True)
        logs = received(results, processes, "writes")
        # The nodes have stopped writing: their threads bring them to the same rows, each following the clears it has not yet.
        deadline = time.monotonic() + SETTLE_S
        while True:
            versions, unpushed = state[::2], state[1::2]
            want = winners(max(versions), logs.values())
            have = [[brief(row) for row in rows(db)] for db in dbs]
            if all(found == want for found in have) and not any(unpushed) and len(set(versions)) == 1 and versions[0]:
                break
            status.update(progress(), f"{sum(found == want for found in have)} of {PROCESSES} agree", now=True)
            assert all(process.exitcode is None for process in processes), f"a process has ended: {[process.exitcode for process in processes]}"
            assert time.monotonic() < deadline, f"the nodes did not agree: versions {versions}, unpushed {unpushed}, rows {[len(found) for found in have]}, expected {len(want)} rows"
            time.sleep(0.5)
        finish.set()
        ended = received(results, processes, "done")
    finally:
        stop.set()
        finish.set()
        for process in processes:
            process.join(60)
            if process.is_alive():
                process.kill()
        status.close()
    assert [process.exitcode for process in processes] == [0] * PROCESSES
    # The next run of each node, in this process, which also deletes what a node may have written under a version that was being cleared.
    nodes = [Node(tmp_path, bucket, f"n{number}", db=dbs[number], version=ended[number], writes=logs[number]) for number in range(PROCESSES)]
    settle(nodes)
    verify(nodes)
    most_parts = max(most_parts, large_snapshot(nodes, tmp_path, bucket, random.Random(SEED)))
    done = dict(zip(COUNTED, counts[:], strict=True))
    print(f"{done}, {len(expected(nodes))} rows, schema version {nodes[0].version}, snapshots of up to {most_parts} parts")
    assert done["write"] and done["read"]
