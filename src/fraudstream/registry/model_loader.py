"""Load registered models with their thresholds, and score with them.

The only code that loads models by alias. A model and its threshold always come from the same
version, which upholds the rule that thresholds are tags of the model version. MLflow downloads
models from the store that this process has selected, so the client must belong to the same store.
"""

from typing import NamedTuple

import lightgbm as lgb
import mlflow.lightgbm
import numpy as np
import numpy.typing as npt
import pandas as pd
from mlflow import MlflowClient

from fraudstream.exceptions import ModelRegistryError
from fraudstream.features.feature_engineering import select_model_inputs
from fraudstream.registry.model_aliases import ModelAliases

DECLINE_THRESHOLD_TAG = "decline_threshold"


class LoadedModel(NamedTuple):
    """One model version, ready to score.

    Attributes:
        version: Number of the version in the registry.
        booster: Fitted model.
        decline_threshold: Scores at or above this value are declined.
    """

    version: str
    booster: lgb.Booster
    decline_threshold: float


def load_version(client: MlflowClient, model_name: str, version: str) -> LoadedModel:
    """Load one model version.

    Args:
        client: Client for the selected store.
        model_name: Name of the model in the registry.
        version: Number of the version.

    Returns:
        The model with its threshold.

    Raises:
        ModelRegistryError: If the version has no decline threshold.
    """
    tags = client.get_model_version(model_name, version).tags
    if DECLINE_THRESHOLD_TAG not in tags:
        raise ModelRegistryError(f"{model_name} version {version} has no {DECLINE_THRESHOLD_TAG}")
    booster = mlflow.lightgbm.load_model(f"models:/{model_name}/{version}")
    return LoadedModel(version, booster, float(tags[DECLINE_THRESHOLD_TAG]))


def load_alias(client: MlflowClient, model_name: str, alias: str) -> LoadedModel:
    """Load the model version behind an alias.

    Args:
        client: Client for the selected store.
        model_name: Name of the model in the registry.
        alias: CHAMPION or CHALLENGER from model_aliases.

    Returns:
        The model with its threshold.

    Raises:
        ModelRegistryError: If the alias is not set or its version has no decline threshold.
    """
    # Looked up once, so an alias that moves now cannot mix the parts of two versions.
    version = ModelAliases(client, model_name).get(alias)
    if version is None:
        raise ModelRegistryError(f"{model_name} has no {alias}")
    return load_version(client, model_name, version)


def score(model: lgb.Booster, rows: pd.DataFrame) -> npt.NDArray[np.float64]:
    """Compute fraud scores for rows of the feature table.

    Args:
        model: Fitted model.
        rows: Feature table rows.

    Returns:
        One probability per row.
    """
    return np.asarray(model.predict(select_model_inputs(rows)), dtype=np.float64)
