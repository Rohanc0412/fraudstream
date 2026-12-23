"""Decide whether a new model version may replace the live one.

Runs at the end of training. Both models score the same rows here, because metrics stored with an
older version may come from other data. Each model declines at its own threshold, which upholds the
rule that a threshold belongs to its model version.
"""

from pathlib import Path
from typing import NamedTuple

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
from fraudstream.training.thresholds import false_decline_rate
from fraudstream.training.train_baseline import MODEL_CONFIG_PATH


class GateConfig(NamedTuple):
    """Limits from config/model.yaml.

    Attributes:
        min_pr_auc_gain: How much higher the challenger's PR-AUC must be.
        max_slice_drop: How far the PR-AUC of any slice may fall.
    """

    min_pr_auc_gain: float
    max_slice_drop: float


class GateMetrics(NamedTuple):
    """What the gate compares about one model.

    Attributes:
        pr_auc: PR-AUC over all rows; None without both fraud and legitimate transactions.
        false_decline_rate: Share of legitimate rows declined at the model's own threshold.
        slices: Metrics of each category and part of the day.
    """

    pr_auc: float | None
    false_decline_rate: float
    slices: dict[str, Metrics]


def load_gate_config(path: Path = MODEL_CONFIG_PATH) -> GateConfig:
    """Read the limits of the gate.

    Args:
        path: YAML file with a ``promotion_gate`` mapping.

    Returns:
        The limits.

    Raises:
        ConfigurationError: If a limit is negative.
    """
    config = GateConfig(**yaml.safe_load(path.read_text(encoding="utf-8"))["promotion_gate"])
    if min(config) < 0:
        raise ConfigurationError(f"{path} needs promotion_gate limits of at least 0")
    return config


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
    return GateMetrics(
        pr_auc=compute_metrics(labels, scores).pr_auc,
        false_decline_rate=false_decline_rate(labels, scores, model.decline_threshold),
        slices={name: metrics for group in groups.values() for name, metrics in group.items()},
    )


def gate(
    champion: LoadedModel, challenger: LoadedModel, holdout: pd.DataFrame
) -> tuple[bool, list[str]]:
    """Compare a challenger with the champion on the same rows.

    Args:
        champion: Live model.
        challenger: Model that wants to replace it.
        holdout: Feature table rows that neither model was trained on.

    Returns:
        Whether the challenger passed, and every reason against it: ``pr_auc`` if it does not beat
        the champion by the margin, ``slice:<name>`` for each category or part of the day that got
        too much worse, and ``fdr`` if it declines more legitimate transactions. Slices without
        both fraud and legitimate transactions cannot be compared and are left out.

    Raises:
        DataValidationError: If holdout lacks fraud or legitimate transactions.
    """
    config = load_gate_config()
    old, new = measure(champion, holdout), measure(challenger, holdout)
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
    if new.false_decline_rate > old.false_decline_rate:
        reasons.append("fdr")
    return not reasons, reasons
