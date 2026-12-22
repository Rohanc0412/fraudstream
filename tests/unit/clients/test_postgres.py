"""Tests for the Postgres factory."""

from unittest.mock import patch

import pytest

from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.settings import Settings


@pytest.mark.unit
def test_create_postgres_connection_uses_configured_dsn(settings: Settings) -> None:
    with patch("fraudstream.clients.postgres.psycopg.connect") as connect:
        connection = create_postgres_connection(settings)

    connect.assert_called_once_with("postgresql://tester@localhost:5432/fraudstream")
    assert connection is connect.return_value
