"""Integration fixtures. Gold files are only opened for reading."""

import hashlib

import pytest
from fastapi.testclient import TestClient

from app.config import GOLD_ROOT
from app.main import app


def gold_fingerprint():
    files = {}
    for path in sorted(GOLD_ROOT.rglob("*")):
        if path.is_file():
            digest = hashlib.sha256()
            with path.open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
            stat = path.stat()
            files[str(path.relative_to(GOLD_ROOT))] = (
                stat.st_size, stat.st_mtime_ns, digest.hexdigest()
            )
    return files


@pytest.fixture(scope="session", autouse=True)
def gold_unchanged():
    assert GOLD_ROOT.is_dir(), "Gold root must exist for integration tests"
    before = gold_fingerprint()
    yield
    assert gold_fingerprint() == before, "Gold files changed during tests"


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client
