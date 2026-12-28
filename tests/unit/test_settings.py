"""Tests for environment-based settings."""

from pathlib import Path

import bcrypt
import pytest
from pydantic import ValidationError

from fraudstream.settings import ConsoleSettings, Settings

ENVIRONMENT = {
    "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
    "REDIS_URL": "redis://cache:6379/0",
    "POSTGRES_DSN": "postgresql://scorer:not-a-real-password@db/fraudstream",
    "MLFLOW_TRACKING_URI": "http://mlflow:5000",
    "PREFECT_API_URL": "http://prefect:4200/api",
    "PROMETHEUS_URL": "http://prometheus:9090",
    "GRAFANA_URL": "http://grafana:3000",
    "CARD_ID_SALT": "not-a-real-salt",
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
def test_settings_repr_hides_secrets() -> None:
    text = repr(Settings(_env_file=None))

    assert "not-a-real-password" not in text
    assert "not-a-real-salt" not in text


@pytest.mark.unit
def test_settings_missing_variable_raises(environment: pytest.MonkeyPatch) -> None:
    environment.delenv("POSTGRES_DSN")

    with pytest.raises(ValidationError, match="postgres_dsn"):
        Settings(_env_file=None)


@pytest.mark.unit
def test_settings_empty_card_id_salt_raises(environment: pytest.MonkeyPatch) -> None:
    environment.setenv("CARD_ID_SALT", "")

    with pytest.raises(ValidationError, match="card_id_salt"):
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


@pytest.mark.unit
def test_console_settings_env_example_has_valid_login(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("CONSOLE_USERNAME", "CONSOLE_PASSWORD_HASH", "CONSOLE_JWT_SECRET"):
        monkeypatch.delenv(name, raising=False)

    settings = ConsoleSettings(_env_file=ENV_EXAMPLE)

    password_hash = settings.console_password_hash.get_secret_value().encode()
    assert settings.console_username == "analyst"
    assert bcrypt.checkpw(b"change-me", password_hash)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("console_password_hash", "the-password-itself"),
        ("console_jwt_secret", "too-short-for-a-key"),
    ],
)
def test_console_settings_invalid_secret_raises_without_value(name: str, value: str) -> None:
    with pytest.raises(ValidationError, match=name) as caught:
        ConsoleSettings(_env_file=ENV_EXAMPLE, **{name: value})

    assert value not in str(caught.value)
