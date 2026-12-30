"""Fixtures for tests against the services from `make up`."""

from collections.abc import Iterator

import psycopg
import pytest

from fraudstream.clients.postgres import apply_migrations, create_postgres_connection
from fraudstream.settings import Settings
from tests.fixtures.isolated_prometheus import isolated_prometheus
from tests.fixtures.isolated_scorer import model_name, scorer, temporary_schema, transactions
from tests.fixtures.prefect_server import prefect_server

__all__ = [
    "isolated_prometheus",
    "model_name",
    "prefect_server",
    "scorer",
    "temporary_schema",
    "transactions",
]


@pytest.fixture
def connection(temporary_schema: Settings) -> Iterator[psycopg.Connection]:
    """Connection to empty tables of its own."""
    with create_postgres_connection(temporary_schema) as connection:
        apply_migrations(connection)
        connection.commit()
        yield connection
