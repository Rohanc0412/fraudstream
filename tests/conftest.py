"""Fixtures shared by every test."""

import pandas as pd
import pytest

from fraudstream.data.ingest import pseudonymize_transactions, read_transactions
from fraudstream.settings import Settings
from tests.fixtures.generate_sparkov_fixture import FIXTURE_PATH


@pytest.fixture(scope="session")
def clean() -> pd.DataFrame:
    """The committed fixture in the form that ingestion writes; tests must not modify it."""
    return pseudonymize_transactions(read_transactions(FIXTURE_PATH), "test-salt")


@pytest.fixture
def settings() -> Settings:
    """Settings that point at local ports; clients connect only when used."""
    return Settings(
        _env_file=None,
        kafka_bootstrap_servers="localhost:9092",
        redis_url="redis://localhost:6379/3",
        postgres_dsn="postgresql://tester@localhost:5432/fraudstream",
        mlflow_tracking_uri="http://localhost:5000",
        prefect_api_url="http://localhost:4200/api",
        prometheus_url="http://localhost:9090",
        grafana_url="http://localhost:3000",
        card_id_salt="salt-for-tests",
    )
