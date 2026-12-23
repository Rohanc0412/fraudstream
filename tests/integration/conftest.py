"""Fixtures for tests against the services from `make up`."""

from collections.abc import Iterator
from uuid import uuid4

import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.settings import Settings


@pytest.fixture
def temporary_schema(monkeypatch: pytest.MonkeyPatch) -> Iterator[Settings]:
    """Settings whose Postgres connections, in this process, see only a new and empty schema."""
    settings = Settings()
    name = f"test_{uuid4().hex}"
    with create_postgres_connection(settings) as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
    dsn = make_conninfo(settings.postgres_dsn.get_secret_value(), options=f"-csearch_path={name}")
    monkeypatch.setenv("POSTGRES_DSN", dsn)
    yield Settings()
    with create_postgres_connection(settings) as connection:
        connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))
