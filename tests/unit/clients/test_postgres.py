"""Tests for the Postgres factory."""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from fraudstream.clients.postgres import apply_migrations, create_postgres_connection
from fraudstream.settings import Settings


@pytest.mark.unit
def test_create_postgres_connection_uses_configured_dsn(settings: Settings) -> None:
    with patch("fraudstream.clients.postgres.psycopg.connect") as connect:
        connection = create_postgres_connection(settings)

    connect.assert_called_once_with("postgresql://tester@localhost:5432/fraudstream")
    assert connection is connect.return_value


@pytest.mark.unit
def test_apply_migrations_folder_without_files_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="no migrations"):
        apply_migrations(MagicMock(), tmp_path)
