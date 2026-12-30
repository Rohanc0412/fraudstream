"""Load registered models with their thresholds, and score with them.

The only code that loads models by alias. A model and its thresholds always come from the same
version, which upholds the rule that thresholds are tags of the model version. MLflow downloads
models from the store that this process has selected, so the client must belong to the same store.
"""

from threading import Event, Thread
from typing import NamedTuple

import lightgbm as lgb
import mlflow.lightgbm
import numpy as np
import numpy.typing as npt
import pandas as pd
from mlflow import MlflowClient

from fraudstream.exceptions import ModelRegistryError
from fraudstream.features.feature_engineering import select_model_inputs
from fraudstream.logging_config import get_logger
from fraudstream.monitoring.metrics import CHALLENGER_LOAD, MODEL_REFRESH, SCORING_ERRORS
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases
from fraudstream.serving.reason_codes import ReasonExplainer, load_reason_texts

DECLINE_THRESHOLD_TAG = "decline_threshold"
REVIEW_THRESHOLD_TAG = "review_threshold"
# Share of the holdout fraud that the version catches, for comparison with the live capture rate.
CAPTURE_RATE_TAG = "capture_rate"
# Marks a version that never passed the promotion gate; only a demo may roll it out.
GATE_BYPASSED_TAG = "gate_bypassed"


class LoadedModel(NamedTuple):
    """One model version, ready to score.

    Attributes:
        version: Number of the version in the registry.
        booster: Fitted model.
        decline_threshold: Scores at or above this value are declined.
        review_threshold: Scores at or above this value, but not declined, go to review.
        explainer: Finds the reasons behind its scores; None unless a LiveModelWatcher loaded it,
            because only live decisions need reasons.
    """

    version: str
    booster: lgb.Booster
    decline_threshold: float
    review_threshold: float
    explainer: ReasonExplainer | None = None


class LiveModels(NamedTuple):
    """The models behind the aliases at one moment.

    Attributes:
        champion: The live model.
        challenger: The rollout candidate; None if there is none.
    """

    champion: LoadedModel
    challenger: LoadedModel | None


class Baseline(NamedTuple):
    """What the live capture rate is compared with.

    Attributes:
        model_version: Number of the champion version.
        capture_rate: Share of the holdout fraud that this version catches.
    """

    model_version: str
    capture_rate: float


def load_version(client: MlflowClient, model_name: str, version: str) -> LoadedModel:
    """Load one model version.

    Args:
        client: Client for the selected store.
        model_name: Name of the model in the registry.
        version: Number of the version.

    Returns:
        The model with its thresholds.

    Raises:
        ModelRegistryError: If the version lacks a threshold.
    """
    tags = client.get_model_version(model_name, version).tags
    for tag in (DECLINE_THRESHOLD_TAG, REVIEW_THRESHOLD_TAG):
        if tag not in tags:
            raise ModelRegistryError(f"{model_name} version {version} has no {tag}")
    booster = mlflow.lightgbm.load_model(f"models:/{model_name}/{version}")
    return LoadedModel(
        version, booster, float(tags[DECLINE_THRESHOLD_TAG]), float(tags[REVIEW_THRESHOLD_TAG])
    )


def load_alias(client: MlflowClient, model_name: str, alias: str) -> LoadedModel:
    """Load the model version behind an alias.

    Args:
        client: Client for the selected store.
        model_name: Name of the model in the registry.
        alias: CHAMPION or CHALLENGER from model_aliases.

    Returns:
        The model with its thresholds.

    Raises:
        ModelRegistryError: If the alias is not set or its version lacks a threshold.
    """
    # Looked up once, so an alias that moves now cannot mix the parts of two versions.
    return load_version(client, model_name, ModelAliases(client, model_name).require(alias))


def load_baseline(client: MlflowClient, model_name: str) -> Baseline:
    """Read the capture rate that the training pipeline stored with the champion.

    Args:
        client: Client for the store that holds the model.
        model_name: Name of the model in the registry.

    Returns:
        The baseline.

    Raises:
        ModelRegistryError: If there is no champion, or it was trained before the rate was stored.
    """
    version = ModelAliases(client, model_name).require(CHAMPION)
    tags = client.get_model_version(model_name, version).tags
    if CAPTURE_RATE_TAG not in tags:
        raise ModelRegistryError(f"{model_name} version {version} has no {CAPTURE_RATE_TAG}")
    return Baseline(version, float(tags[CAPTURE_RATE_TAG]))


class LiveModelWatcher:
    """Keeps the champion and the challenger loaded while their aliases move.

    One thread may call run while another reads models: a swap replaces the whole pair at once.
    """

    def __init__(self, client: MlflowClient, model_name: str) -> None:
        """Load the models that are live now.

        Args:
            client: Client for the selected store.
            model_name: Name of the model in the registry.

        Raises:
            ModelRegistryError: If there is no champion or it lacks a threshold.
            ConfigurationError: If config/reason_text.yaml is invalid.
        """
        self._reason_texts = load_reason_texts()
        self._client = client
        self._model_name = model_name
        self._logger = get_logger("model_loader")
        self._models = LiveModels(
            self._add_explainer(load_alias(client, model_name, CHAMPION)), None
        )
        self.refresh()

    @property
    def models(self) -> LiveModels:
        """The live models. Read it once per transaction, because it can change at any time."""
        return self._models

    def refresh(self) -> None:
        """Look up both aliases and load the versions that are not in memory yet.

        A challenger that cannot be loaded counts as absent, so it never stops the champion from
        being replaced.

        Raises:
            ModelRegistryError: If there is no champion or it lacks a threshold. The models then
                stay as they were.
        """
        aliases = ModelAliases(self._client, self._model_name)
        champion_version, challenger_version = aliases.require(CHAMPION), aliases.get(CHALLENGER)
        challenger = None
        if challenger_version is not None:
            try:
                challenger = self._find_or_load(challenger_version)
            except Exception:  # Any broken model file or tag; the champion can still score.
                SCORING_ERRORS.labels(CHALLENGER_LOAD).inc()
                self._logger.exception(
                    "cannot load challenger", extra={"model_version": challenger_version}
                )
        models = LiveModels(self._find_or_load(champion_version), challenger)
        if models != self._models:
            self._logger.info(
                "swapped models",
                extra={
                    "model_version": champion_version,
                    "challenger_version": None if challenger is None else challenger.version,
                },
            )
        self._models = models

    def start(self, interval_seconds: float, stop: Event) -> None:
        """Call run in a thread of its own.

        Args:
            interval_seconds: Real time between two looks at the aliases.
            stop: Set it to end the thread.
        """
        # A daemon, so that a slow call to MLflow does not delay the exit.
        Thread(target=self.run, args=(interval_seconds, stop), daemon=True).start()

    def run(self, interval_seconds: float, stop: Event) -> None:
        """Refresh the models at a fixed interval until told to stop.

        Args:
            interval_seconds: Real time between two looks at the aliases.
            stop: Set it to end the loop.
        """
        while not stop.wait(interval_seconds):
            try:
                self.refresh()
            except Exception:  # Scoring goes on with the current models while MLflow is away.
                SCORING_ERRORS.labels(MODEL_REFRESH).inc()
                self._logger.exception("cannot refresh models")

    def _find_or_load(self, version: str) -> LoadedModel:
        for loaded in self._models:
            if loaded is not None and loaded.version == version:
                return loaded
        return self._add_explainer(load_version(self._client, self._model_name, version))

    def _add_explainer(self, model: LoadedModel) -> LoadedModel:
        return model._replace(explainer=ReasonExplainer(model.booster, self._reason_texts))


def score(model: lgb.Booster, rows: pd.DataFrame) -> npt.NDArray[np.float64]:
    """Compute fraud scores for rows of the feature table.

    Args:
        model: Fitted model.
        rows: Feature table rows.

    Returns:
        One probability per row.
    """
    return np.asarray(model.predict(select_model_inputs(rows)), dtype=np.float64)
