"""Runtime settings read from environment variables or a local .env file.

Connection values have no defaults, so a missing variable stops the process at startup instead of
connecting it to the wrong service. Tunable constants and thresholds live in config/*.yaml.
"""

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Connection settings for external services.

    Attributes:
        kafka_bootstrap_servers: Comma-separated host:port list of Kafka brokers.
        redis_url: Redis URL; secret because it may contain a password.
        postgres_dsn: Postgres connection string; secret because it contains a password.
        mlflow_tracking_uri: URI of the MLflow tracking server and model registry.
    """

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    kafka_bootstrap_servers: str
    redis_url: SecretStr
    postgres_dsn: SecretStr
    mlflow_tracking_uri: str
