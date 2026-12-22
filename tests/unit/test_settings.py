"""Tests for environment-based settings."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from fraudstream.settings import Settings

ENVIRONMENT = {
    "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
    "REDIS_URL": "redis://cache:6379/0",
    "POSTGRES_DSN": "postgresql://scorer:not-a-real-password@db/fraudstream",
    "MLFLOW_TRACKING_URI": "http://mlflow:5000",
    "PREFECT_API_URL": "http://prefect:4200/api",
    "PROMETHEUS_URL": "http://prometheus:9090",
    "GRAFANA_URL": "http://grafana:3000",
}

ENV_EXAMPLE = Path(__file__).parents[2] / ".env.example"


@pytest.fixture
def environment(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    """Set every required variable and return the patcher for further changes."""
    for name, value in ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    return monkeypatch


@pytest.mark.unit
@pytest.mark.usefixtures("environment")
def test_settings_from_environment_reads_values() -> None:
    settings = Settings(_env_file=None)

    assert settings.kafka_bootstrap_servers == "broker:9092"
    assert settings.mlflow_tracking_uri == "http://mlflow:5000"


@pytest.mark.unit
@pytest.mark.usefixtures("environment")
def test_settings_repr_hides_password() -> None:
    assert "not-a-real-password" not in repr(Settings(_env_file=None))


@pytest.mark.unit
def test_settings_missing_variable_raises(environment: pytest.MonkeyPatch) -> None:
    environment.delenv("POSTGRES_DSN")

    with pytest.raises(ValidationError, match="postgres_dsn"):
        Settings(_env_file=None)


@pytest.mark.unit
def test_settings_env_example_sets_every_value(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ENVIRONMENT:
        monkeypatch.delenv(name, raising=False)

    settings = Settings(_env_file=ENV_EXAMPLE)

    assert (
        settings.postgres_dsn.get_secret_value()
        == "postgresql://fraudstream:change-me@127.0.0.1:5432/fraud"
    )
