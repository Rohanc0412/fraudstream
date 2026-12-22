"""MLflow client factory, used for experiment tracking and the model registry."""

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
