"""Postgres connection factory, used for the decisions and labels tables."""

import psycopg

from fraudstream.settings import Settings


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
