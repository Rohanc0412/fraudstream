"""Integration test: migrations run once, in order, and leave nothing behind when one fails."""

from pathlib import Path

import psycopg
import pytest

from fraudstream.clients.postgres import apply_migrations, create_postgres_connection
from fraudstream.settings import Settings


@pytest.mark.integration
def test_apply_migrations_second_run_applies_only_new_files(
    temporary_schema: Settings, tmp_path: Path
) -> None:
    (tmp_path / "0001_create_first.sql").write_text("CREATE TABLE first (id int);", "utf-8")
    with create_postgres_connection(temporary_schema) as connection:
        first_run = apply_migrations(connection, tmp_path)
        (tmp_path / "0002_extend_first.sql").write_text(
            "ALTER TABLE first ADD COLUMN a int; ALTER TABLE first ADD COLUMN b int;", "utf-8"
        )

        second_run = apply_migrations(connection, tmp_path)
        third_run = apply_migrations(connection, tmp_path)

        connection.execute("SELECT a, b FROM first")
    assert first_run == ["0001_create_first.sql"]
    assert second_run == ["0002_extend_first.sql"]
    assert third_run == []


@pytest.mark.integration
def test_apply_migrations_failing_file_leaves_database_unchanged(
    temporary_schema: Settings, tmp_path: Path
) -> None:
    (tmp_path / "0001_create_first.sql").write_text("CREATE TABLE first (id int);", "utf-8")
    (tmp_path / "0002_break.sql").write_text("CREATE TABLE first (id int);", "utf-8")
    with create_postgres_connection(temporary_schema) as connection:
        with pytest.raises(psycopg.errors.DuplicateTable):
            apply_migrations(connection, tmp_path)

        row = connection.execute("SELECT to_regclass('first')").fetchone()
    assert row == (None,)
