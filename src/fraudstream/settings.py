"""Runtime settings read from environment variables or a local .env file.

Values have no defaults, so a missing variable stops the process at startup instead of connecting
it to the wrong service or hashing cards with a known salt. Tunable constants and thresholds live
in config/*.yaml.
"""

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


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
