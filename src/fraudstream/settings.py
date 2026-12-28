"""Runtime settings read from environment variables or a local .env file.

Values have no defaults, so a missing variable stops the process at startup instead of connecting
it to the wrong service or hashing cards with a known salt. Tunable constants and thresholds live
in config/*.yaml.
"""

import re
from typing import Annotated

from pydantic import AfterValidator, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

BCRYPT_HASH = re.compile(r"\$2[aby]\$\d{2}\$[./A-Za-z0-9]{53}")
# HS256 needs a key at least as long as its 256-bit hash.
MIN_JWT_SECRET_LENGTH = 32


def check_bcrypt_hash(value: SecretStr) -> SecretStr:
    """Reject anything but a bcrypt hash, for example the password itself.

    Args:
        value: Setting to check.

    Returns:
        The setting, unchanged.

    Raises:
        ValueError: If it is not a bcrypt hash.
    """
    if BCRYPT_HASH.fullmatch(value.get_secret_value()) is None:
        raise ValueError("must be a bcrypt hash; .env.example has the command that makes one")
    return value


class Settings(BaseSettings):
    """Connection settings for external services, and the card salt.

    Attributes:
        kafka_bootstrap_servers: Comma-separated host:port list of Kafka brokers.
        redis_url: Redis URL; secret because it may contain a password.
        postgres_dsn: Postgres connection string; secret because it contains a password.
        mlflow_tracking_uri: URI of the MLflow tracking server and model registry.
        prefect_api_url: URL of the Prefect API, including the /api path.
        prometheus_url: Base URL of the Prometheus server.
        grafana_url: Base URL of the Grafana server.
        card_id_salt: Key for deriving card_id; secret because card numbers can be guessed with it.
    """

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    kafka_bootstrap_servers: str
    redis_url: SecretStr
    postgres_dsn: SecretStr
    mlflow_tracking_uri: str
    prefect_api_url: str
    prometheus_url: str
    grafana_url: str
    card_id_salt: SecretStr = Field(min_length=1)


class ConsoleSettings(BaseSettings):
    """Login of the analyst console. Only the API reads it, so no other process needs its secrets.

    Attributes:
        console_username: Name of the one analyst account.
        console_password_hash: bcrypt hash of its password.
        console_jwt_secret: Key that signs the session cookies; whoever has it can log in.
    """

    # A rejected value would otherwise be in the error message, and so in the log.
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore", hide_input_in_errors=True
    )

    console_username: str = Field(min_length=1)
    console_password_hash: Annotated[SecretStr, AfterValidator(check_bcrypt_hash)]
    console_jwt_secret: SecretStr = Field(min_length=MIN_JWT_SECRET_LENGTH)
