"""MLflow client factory and store selection, for experiment tracking and the model registry.

MLflow's functions for logging runs and models use one store per process instead of a client object,
so the choice of that store also belongs here.
"""

from pathlib import Path

import mlflow
from mlflow import MlflowClient

from fraudstream.settings import Settings


def create_mlflow_client(settings: Settings) -> MlflowClient:
    """Create an MLflow client for the configured server.

    Args:
        settings: Connection settings.

    Returns:
        A client whose tracking and registry calls go to the same server.
    """
    return MlflowClient(
        tracking_uri=settings.mlflow_tracking_uri, registry_uri=settings.mlflow_tracking_uri
    )


def create_selected_store_client() -> MlflowClient:
    """Create an MLflow client for the store that this process has selected.

    Returns:
        A client for the store of the last select_* call.
    """
    return MlflowClient()


def select_server(settings: Settings) -> MlflowClient:
    """Point this process at the configured MLflow server, without needing an experiment.

    Args:
        settings: Connection settings.

    Returns:
        A client for the server, which mlflow's own functions now use too.
    """
    _select_store(settings.mlflow_tracking_uri)
    return create_selected_store_client()


def select_experiment(name: str, tracking_uri: str, artifact_uri: str | None = None) -> str:
    """Point this process at an MLflow store and find or create an experiment in it.

    Args:
        name: Experiment name.
        tracking_uri: Server URL or SQLite URI, used for tracking and the registry.
        artifact_uri: Where a new experiment keeps its files; None lets the store decide.

    Returns:
        ID of the experiment.

    Raises:
        mlflow.exceptions.MlflowException: If the store cannot be reached.
    """
    _select_store(tracking_uri)
    experiment = mlflow.get_experiment_by_name(name)
    if experiment is not None:
        return str(experiment.experiment_id)
    return str(mlflow.create_experiment(name, artifact_location=artifact_uri))


def select_offline_experiment(name: str, store_dir: Path) -> str:
    """Point this process at a store in a local folder, which needs no server.

    Args:
        name: Experiment name.
        store_dir: Folder for the SQLite file and the artifacts; created if missing.

    Returns:
        ID of the experiment.
    """
    store_dir = store_dir.resolve()
    store_dir.mkdir(parents=True, exist_ok=True)
    return select_experiment(
        name,
        tracking_uri=f"sqlite:///{(store_dir / 'mlflow.db').as_posix()}",
        # The default would be a folder relative to wherever the process runs.
        artifact_uri=(store_dir / "artifacts").as_uri(),
    )


def _select_store(uri: str) -> None:
    mlflow.set_tracking_uri(uri)
    mlflow.set_registry_uri(uri)
