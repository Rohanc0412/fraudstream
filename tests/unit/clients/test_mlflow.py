"""Tests for the MLflow factory."""

import pytest

from fraudstream.clients.mlflow import create_mlflow_client
from fraudstream.settings import Settings


@pytest.mark.unit
def test_create_mlflow_client_uses_configured_server(settings: Settings) -> None:
    client = create_mlflow_client(settings)

    assert client.tracking_uri == "http://localhost:5000"
