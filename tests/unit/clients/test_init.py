"""Architecture test: only fraudstream.clients constructs external clients."""

import re
from pathlib import Path

import pytest

import fraudstream

PACKAGE_ROOT = Path(fraudstream.__file__).parent
CLIENT_CONSTRUCTION = re.compile(
    r"\b(Producer|Consumer|AdminClient|Redis|StrictRedis|MlflowClient|ConnectionPool)\("
    r"|\b(Redis|redis)\.from_url\("
    r"|\b(psycopg|Connection)\.connect\("
)


@pytest.mark.unit
def test_client_construction_outside_clients_package_is_absent() -> None:
    offenders = [
        path.relative_to(PACKAGE_ROOT).as_posix()
        for path in PACKAGE_ROOT.rglob("*.py")
        if path.parent != PACKAGE_ROOT / "clients"
        and CLIENT_CONSTRUCTION.search(path.read_text(encoding="utf-8"))
    ]

    assert offenders == []
