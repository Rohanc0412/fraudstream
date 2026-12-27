"""Decide whether a new model version may replace the live one.

Runs at the end of training. Both models score the same rows here, because metrics stored with an
older version may come from other data. After a retraining, the rows are the latest ones with a
known label, so the models are judged on the fraud of today. Each model declines at its own
threshold, which upholds the rule that a threshold belongs to its model version.
"""

from pathlib import Path
from typing import NamedTuple

import numpy as np
import numpy.typing as npt
import pandas as pd
import yaml

from fraudstream.exceptions import ConfigurationError, DataValidationError
from fraudstream.registry.model_loader import LoadedModel, score
from fraudstream.training.evaluation import (
    Metrics,
    compute_metrics,
    compute_slice_metrics,
    validate_scores,
)
from fraudstream.training.thresholds import false_decline_rate, load_threshold_config, total_cost
from fraudstream.training.train_baseline import MODEL_CONFIG_PATH


class GateConfig(NamedTuple):
    """Limits from config/model.yaml.

    Attributes:
        min_pr_auc_gain: How much higher the challenger's PR-AUC must be.
        max_slice_drop: How far the PR-AUC of any slice may fall.
        max_false_decline_increase: How far the challenger's false decline rate may be above the
            champion's, as a share of the legitimate transactions.
    """

    min_pr_auc_gain: float
    max_slice_drop: float
    max_false_decline_increase: float


class GateMetrics(NamedTuple):
    """What the gate compares about one model.

    Attributes:
        pr_auc: PR-AUC over all rows; None without both fraud and legitimate transactions.
        cost: Dollars of missed fraud and false declines at the model's own threshold.
        false_decline_rate: Share of legitimate rows declined at the model's own threshold.
        slices: Metrics of each group of rows, such as a category or a part of the day.
    """

    pr_auc: float | None
    cost: float
    false_decline_rate: float
    slices: dict[str, Metrics]


def load_gate_config(path: Path = MODEL_CONFIG_PATH) -> GateConfig:
    """Read the limits of the gate.

    Args:
        path: YAML file with a ``promotion_gate`` mapping.

    Returns:
        The limits.

    Raises:
        ConfigurationError: If a limit is negative, or max_false_decline_increase is 1 or more,
            which no model can exceed.
    """
    config = GateConfig(**yaml.safe_load(path.read_text(encoding="utf-8"))["promotion_gate"])
    if min(config) < 0 or config.max_false_decline_increase >= 1:
        raise ConfigurationError(
            f"{path} needs promotion_gate limits of at least 0 and a max_false_decline_increase"
            " below 1"
        )
    return config


def summarize(
    labels: npt.NDArray[np.int64],
    amounts: npt.ArrayLike,
    scores: npt.NDArray[np.float64],
    decline_threshold: float,
    slices: dict[str, Metrics],
) -> GateMetrics:
    """Compute what the gate compares from the scores of one model, whatever data they come from.

    Args:
        labels: Labels from validate_scores.
        amounts: Dollars lost if a fraud is missed, in row order.
        scores: Scores from validate_scores, in row order.
        decline_threshold: The model's own threshold.
        slices: Metrics of each group of rows that may not get much worse.

    Returns:
        The metrics of the model.
    """
    fp_cost = load_threshold_config().fp_cost
    return GateMetrics(
        pr_auc=compute_metrics(labels, scores).pr_auc,
        cost=total_cost(labels, amounts, scores, decline_threshold, fp_cost),
        false_decline_rate=false_decline_rate(labels, scores, decline_threshold),
        slices=slices,
    )


def measure(model: LoadedModel, holdout: pd.DataFrame) -> GateMetrics:
    """Score the holdout with one model and compute what the gate compares.

    Args:
        model: Model version with its threshold.
        holdout: Feature table rows that neither model was trained on.

    Returns:
        The metrics of the model.
    """
    labels, scores = validate_scores(holdout["is_fraud"], score(model.booster, holdout))
    groups = compute_slice_metrics(holdout, labels, scores)
    slices = {name: metrics for group in groups.values() for name, metrics in group.items()}
    return summarize(labels, holdout["amt"], scores, model.decline_threshold, slices)


def gate(
    champion: LoadedModel, challenger: LoadedModel, holdout: pd.DataFrame
) -> tuple[bool, list[str]]:
    """Compare a challenger with the champion on the same rows.

    Args:
        champion: Live model.
        challenger: Model that wants to replace it.
        holdout: Latest labelled rows of the feature table, which neither model was trained on.

    Returns:
        The result of compare.

    Raises:
        DataValidationError: If holdout lacks fraud or legitimate transactions.
    """
    return compare(measure(champion, holdout), measure(challenger, holdout))


def compare(old: GateMetrics, new: GateMetrics) -> tuple[bool, list[str]]:
    """Apply the limits of the gate to two models that scored the same rows.

    Args:
        old: Metrics of the champion.
        new: Metrics of the challenger, with the same slices.

    Returns:
        Whether the challenger passed, and every reason against it: ``pr_auc`` if it does not beat
        the champion by the margin, ``slice:<name>`` for each slice that got too much worse,
        ``cost`` if missed fraud and false declines do not cost less than with the champion, and
        ``fdr_increase`` if its false decline rate is too far above the champion's.
        Slices without both fraud and legitimate transactions cannot be compared and are left out.

    Raises:
        DataValidationError: If the rows lack fraud or legitimate transactions.
    """
    config = load_gate_config()
    if old.pr_auc is None or new.pr_auc is None:
        raise DataValidationError("the gate needs fraud and legitimate transactions in holdout")

    reasons = []
    if new.pr_auc < old.pr_auc + config.min_pr_auc_gain:
        reasons.append("pr_auc")
    for name, old_slice in old.slices.items():
        new_pr_auc = new.slices[name].pr_auc
        if old_slice.pr_auc is None or new_pr_auc is None:
            continue
        if old_slice.pr_auc - new_pr_auc > config.max_slice_drop:
            reasons.append(f"slice:{name}")
    if new.cost >= old.cost:
        reasons.append("cost")
    if new.false_decline_rate - old.false_decline_rate > config.max_false_decline_increase:
        reasons.append("fdr_increase")
    return not reasons, reasons
