"""Tests for the MLflow factory."""

from pathlib import Path

import mlflow
import pytest

from fraudstream.clients.mlflow import (
    create_mlflow_client,
    select_offline_experiment,
    select_server,
)
from fraudstream.settings import Settings


@pytest.mark.unit
def test_create_mlflow_client_uses_configured_server(settings: Settings) -> None:
    client = create_mlflow_client(settings)

    assert client.tracking_uri == "http://localhost:5000"


@pytest.mark.unit
@pytest.mark.usefixtures("restored_mlflow_store")
def test_select_offline_experiment_keeps_everything_in_folder(tmp_path: Path) -> None:
    store_dir = tmp_path / "store"

    experiment_id = select_offline_experiment("trials", store_dir)

    experiment = mlflow.get_experiment(experiment_id)
    assert experiment.name == "trials"
    assert experiment.artifact_location == (store_dir / "artifacts").as_uri()
    assert (store_dir / "mlflow.db").is_file()


@pytest.mark.unit
@pytest.mark.usefixtures("restored_mlflow_store")
def test_select_offline_experiment_existing_name_returns_same_id(tmp_path: Path) -> None:
    first_id = select_offline_experiment("trials", tmp_path)

    assert select_offline_experiment("trials", tmp_path) == first_id


@pytest.mark.unit
@pytest.mark.usefixtures("restored_mlflow_store")
def test_select_server_points_process_and_client_at_configured_server(settings: Settings) -> None:
    client = select_server(settings)

    assert client.tracking_uri == mlflow.get_tracking_uri() == "http://localhost:5000"
    assert mlflow.get_registry_uri() == "http://localhost:5000"
