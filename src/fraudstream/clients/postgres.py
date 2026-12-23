"""Postgres connection factory and schema migrations, for the decisions and labels tables.

The schema changes only through the numbered files in migrations/. Each runs once, in the order of
its number.

Usage: uv run python -m fraudstream.clients.postgres (applies the migrations)
"""

from pathlib import Path

import psycopg

from fraudstream.logging_config import get_logger
from fraudstream.settings import Settings

MIGRATIONS_DIR = Path("migrations")
# Any fixed number works; it only has to be the same in every process that migrates.
MIGRATION_LOCK_ID = 7_001


def create_postgres_connection(settings: Settings) -> psycopg.Connection:
    """Open a Postgres connection.

    Args:
        settings: Connection settings.

    Returns:
        An open connection; the caller closes it.

    Raises:
        psycopg.OperationalError: If the server cannot be reached.
    """
    return psycopg.connect(settings.postgres_dsn.get_secret_value())


def apply_migrations(connection: psycopg.Connection, directory: Path = MIGRATIONS_DIR) -> list[str]:
    """Run the migrations that this database has not had yet, all or none.

    Args:
        connection: Open connection to the database to change.
        directory: Folder with files such as 0001_create_labels.sql.

    Returns:
        Names of the files that were applied, in order.

    Raises:
        FileNotFoundError: If the folder has no migrations.
        psycopg.Error: If a statement fails; the database is then unchanged.
    """
    paths = sorted(directory.glob("*.sql"))
    if not paths:
        raise FileNotFoundError(f"no migrations in {directory}")
    with connection.transaction():
        # Two processes that migrate at the same time would otherwise run the same file.
        connection.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_ID,))
        connection.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            "name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        applied = {name for (name,) in connection.execute("SELECT name FROM schema_migrations")}
        pending = [path for path in paths if path.name not in applied]
        for path in pending:
            connection.execute(path.read_bytes())
            connection.execute("INSERT INTO schema_migrations (name) VALUES (%s)", (path.name,))
    return [path.name for path in pending]


def main() -> None:
    """Apply the migrations to the configured database."""
    with create_postgres_connection(Settings()) as connection:
        applied = apply_migrations(connection)
    get_logger("postgres").info("database is up to date", extra={"applied": applied})


if __name__ == "__main__":
    main()
