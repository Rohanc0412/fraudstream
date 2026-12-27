"""Compare what the scorer sees now with what the champion was trained and evaluated on.

The training pipeline saves a DriftReference next to every model, and the drift pipeline compares
each window of decisions with the champion's. Evidently computes every score. This module only fixes
its methods, so that a higher score always means more drift; Evidently's defaults change with the
number of rows, and some of them are p-values, where lower means more drift.
"""

from collections.abc import Sequence
from pathlib import Path
from typing import NamedTuple

import numpy as np
import numpy.typing as npt
import pandas as pd
import yaml
from evidently import DataDefinition, Dataset, Report  # type: ignore[import-untyped]
from evidently.metrics import ValueDrift  # type: ignore[import-untyped]
from evidently.presets import DataDriftPreset  # type: ignore[import-untyped]

from fraudstream.exceptions import ConfigurationError
from fraudstream.features.feature_engineering import FEATURE_NAMES
from fraudstream.monitoring.metrics import MONITORING_CONFIG_PATH

# Folder in the MLflow run of each model version, and the files in it.
DRIFT_REFERENCE_PATH = "drift_reference"
FEATURES_FILE_NAME = "features.parquet"
SCORES_FILE_NAME = "holdout_scores.parquet"
SCORE_COLUMN = "score"
CATEGORICAL_FEATURES = ["category"]
# Average distance between two distributions, in standard deviations of the reference.
NUMERICAL_METHOD = "wasserstein"
# Distance between two sets of shares, from 0 to 1.
CATEGORICAL_METHOD = "jensenshannon"
SCORE_METHOD = "psi"
# Keeps the log-odds of scores of exactly 0 or 1 finite.
SMALLEST_SCORE = 1e-9


class DriftConfig(NamedTuple):
    """Drift settings from config/monitoring.yaml.

    Attributes:
        drift_window_days: Days of event time in a window, and between two runs.
        reference_rows: Most training rows that a reference keeps.
        min_window_rows: Fewest decisions that a window needs to be compared.
        feature_threshold: Score from which a feature counts as drifted.
        share_alert_threshold: Share of drifted features above which the whole window has drifted.
        poll_seconds: Real time between two looks at the decisions table.
    """

    drift_window_days: int
    reference_rows: int
    min_window_rows: int
    feature_threshold: float
    share_alert_threshold: float
    poll_seconds: float


class DriftReference(NamedTuple):
    """What the traffic looked like when a model was made.

    Attributes:
        features: Sample of the rows that the model was trained on, with one column per feature.
        holdout_scores: The model's score for every row of its holdout split.
    """

    features: pd.DataFrame
    holdout_scores: npt.NDArray[np.float64]


class DriftResult(NamedTuple):
    """How far one window is from the reference.

    Attributes:
        drift_share: Share of the features that have drifted, from 0 to 1; None if unknown.
        feature_drift: Score of each feature, higher for more drift; empty if unknown.
        score_psi: Population stability index of the fraud scores, 0 for no change; None if
            unknown.
    """

    drift_share: float | None
    feature_drift: dict[str, float]
    score_psi: float | None


UNKNOWN_DRIFT = DriftResult(None, {}, None)


def load_drift_config(path: Path = MONITORING_CONFIG_PATH) -> DriftConfig:
    """Read the drift settings.

    Args:
        path: YAML file with a ``drift`` mapping.

    Returns:
        The settings.

    Raises:
        ConfigurationError: If a value is not positive, or the alert threshold is 1 or more, which
            no share can exceed.
    """
    config = DriftConfig(**yaml.safe_load(path.read_text(encoding="utf-8"))["drift"])
    if min(config) <= 0 or config.share_alert_threshold >= 1:
        raise ConfigurationError(
            f"{path} needs drift values above 0 and a share_alert_threshold below 1"
        )
    return config


def create_reference(
    train: pd.DataFrame,
    holdout_scores: npt.NDArray[np.float64],
    max_rows: int,
    seed: int,
    feature_names: Sequence[str] = FEATURE_NAMES,
) -> DriftReference:
    """Take the reference of a new model.

    Args:
        train: Feature table rows that the model was trained on; not modified.
        holdout_scores: The model's score for each row of holdout. Scores of training rows would
            look better than any the model gives later.
        max_rows: Most training rows to keep.
        seed: Seed of the random sample.
        feature_names: Columns of train to compare later.

    Returns:
        The reference.
    """
    sample = train[list(feature_names)].sample(min(max_rows, len(train)), random_state=seed)
    return DriftReference(sample.reset_index(drop=True), holdout_scores)


def write_reference(reference: DriftReference, folder: Path) -> None:
    """Write a reference as Parquet files.

    Args:
        reference: Reference to write.
        folder: Existing folder.
    """
    reference.features.to_parquet(folder / FEATURES_FILE_NAME, index=False)
    scores = pd.DataFrame({SCORE_COLUMN: reference.holdout_scores})
    scores.to_parquet(folder / SCORES_FILE_NAME, index=False)


def read_reference(folder: Path) -> DriftReference:
    """Read a reference back.

    Args:
        folder: Folder that write_reference has written to.

    Returns:
        The reference.
    """
    scores = pd.read_parquet(folder / SCORES_FILE_NAME)[SCORE_COLUMN]
    return DriftReference(
        pd.read_parquet(folder / FEATURES_FILE_NAME), scores.to_numpy(dtype=np.float64)
    )


def detect_drift(
    reference: DriftReference,
    features: pd.DataFrame,
    scores: npt.NDArray[np.float64],
    feature_threshold: float,
    categorical_features: Sequence[str] = CATEGORICAL_FEATURES,
) -> DriftResult:
    """Compare a window with the reference.

    Args:
        reference: Reference of the champion.
        features: Features of every decision in the window, at least one, with the columns of the
            reference.
        scores: Scores that the champion gave in the window; may be empty.
        feature_threshold: Score from which a feature counts as drifted.
        categorical_features: Columns of the reference that hold names; all others hold numbers.

    Returns:
        The drift of the window. score_psi is None if there are no scores.
    """
    # Fixed types: Evidently would otherwise guess them from the values in each window.
    names = list(reference.features.columns)
    definition = DataDefinition(
        numerical_columns=[name for name in names if name not in categorical_features],
        categorical_columns=list(categorical_features),
    )
    preset = DataDriftPreset(
        num_method=NUMERICAL_METHOD, cat_method=CATEGORICAL_METHOD, threshold=feature_threshold
    )
    report = Report([preset]).run(
        Dataset.from_pandas(features, definition),
        Dataset.from_pandas(reference.features, definition),
    )
    # The preset puts the summary first, then one entry per column.
    summary, *columns = report.dict()["metrics"]
    values = {metric["config"]["column"]: float(metric["value"]) for metric in columns}
    return DriftResult(
        drift_share=float(summary["value"]["share"]),
        feature_drift={name: values[name] for name in names},
        score_psi=(compute_score_psi(reference.holdout_scores, scores) if scores.size else None),
    )


def compute_score_psi(
    reference: npt.NDArray[np.float64], current: npt.NDArray[np.float64]
) -> float:
    """Compute the population stability index between two sets of fraud scores.

    Evidently uses bins of equal width. Almost every score is close to 0 and would be in the first
    one, so the bins are made on the log-odds of the scores.

    Args:
        reference: Scores to compare with, from 0 to 1.
        current: New scores, from 0 to 1; at least one.

    Returns:
        The index; 0 for equal distributions.
    """
    definition = DataDefinition(numerical_columns=[SCORE_COLUMN])
    current_table, reference_table = (
        Dataset.from_pandas(pd.DataFrame({SCORE_COLUMN: compute_log_odds(scores)}), definition)
        for scores in (current, reference)
    )
    report = Report([ValueDrift(column=SCORE_COLUMN, method=SCORE_METHOD)])
    return float(report.run(current_table, reference_table).dict()["metrics"][0]["value"])


def compute_log_odds(scores: npt.NDArray[np.float64]) -> npt.NDArray[np.float64]:
    """Spread out probabilities that are close to 0 or 1.

    Args:
        scores: Probabilities.

    Returns:
        The natural logarithm of the odds of each, always finite.
    """
    clipped = np.clip(scores, SMALLEST_SCORE, 1 - SMALLEST_SCORE)
    return np.asarray(np.log(clipped / (1 - clipped)), dtype=np.float64)
