"""
Shared test setup. All fixtures here are AI-authored (Claude Code).

AWS is mocked: awsimple runs against moto when AWSIMPLE_USE_MOTO_MOCK is 1, which is set here before awsimple is
imported unless the environment already says otherwise (set it to 0 to run against a real AWS account).
"""

import logging
import os
import uuid
from collections.abc import Iterator

from tobool import to_bool_strict

os.environ.setdefault("AWSIMPLE_USE_MOTO_MOCK", "1")
if to_bool_strict(os.environ["AWSIMPLE_USE_MOTO_MOCK"]):
    # A machine with no AWS configuration (CI) has no region, which creating a bucket needs even when mocked.
    os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

import pytest
from awsimple import AWSAccess, S3Access, is_mock

from . import helpers


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.fixture(scope="session", autouse=True)
def moto_session() -> Iterator[None]:
    """Hold one AWSAccess for the whole session, so the reference-counted moto mock and its state outlive each test's objects."""
    access = AWSAccess() if is_mock() else None
    yield
    del access


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.fixture(autouse=True)
def no_error_logs(caplog: pytest.LogCaptureFixture) -> Iterator[None]:
    """An error-level log record is a fault to fix, so it fails the test."""
    yield
    errors = [record.getMessage() for record in caplog.get_records("call") if record.levelno >= logging.ERROR]
    assert not errors, errors


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.fixture
def bucket() -> str:
    """A new, empty bucket."""
    name = f"dsqlite-test-{uuid.uuid4().hex}"
    S3Access(name).create_bucket()
    return name


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.fixture(autouse=True)
def close_databases() -> Iterator[None]:
    """Close the databases a test made with helpers.make_database(), whether it passed or not."""
    yield
    helpers.close_databases()


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
@pytest.fixture
def thread_failure_expected(monkeypatch: pytest.MonkeyPatch) -> None:
    """For a test in which a fault ends a Sync's background thread, as it should: the thread's exception is not reported as unhandled."""
    monkeypatch.setattr("threading.excepthook", lambda args: None)
