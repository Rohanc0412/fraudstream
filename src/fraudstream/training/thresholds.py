"""Choose the scores at which a transaction is declined or sent to review.

Runs after a model has scored the val split. It weighs the dollars lost to missed fraud against the
cost of declining good customers. Each result belongs to one model version and is meant to be stored
as its tags, which upholds the rule that thresholds are never hard-coded.
"""

from pathlib import Path
from typing import NamedTuple

import numpy as np
import numpy.typing as npt
import yaml

from fraudstream.exceptions import ConfigurationError, DataValidationError
from fraudstream.training.evaluation import has_both_classes, validate_scores
from fraudstream.training.train_baseline import MODEL_CONFIG_PATH

# 0.01 to 0.99; dividing whole numbers gives the exact two-decimal values.
CANDIDATE_THRESHOLDS = tuple(percent / 100 for percent in range(1, 100))


class ThresholdConfig(NamedTuple):
    """Business settings from config/model.yaml.

    Attributes:
        fp_cost: Cost in dollars of declining one legitimate transaction.
        review_fraction: Review threshold as a fraction of the decline threshold.
    """

    fp_cost: float
    review_fraction: float


class Thresholds(NamedTuple):
    """Chosen thresholds and what declining at them does to the transactions they were chosen on.

    Attributes:
        decline_threshold: Scores at or above this value are declined.
        review_threshold: Scores at or above this value, but not declined, go to review.
        fraud_dollars_caught: Total amount of declined fraud.
        good_dollars_declined: Total amount of declined legitimate transactions.
    """

    decline_threshold: float
    review_threshold: float
    fraud_dollars_caught: float
    good_dollars_declined: float


def load_threshold_config(path: Path = MODEL_CONFIG_PATH) -> ThresholdConfig:
    """Read the business settings for choosing thresholds.

    Args:
        path: YAML file with a ``thresholds`` mapping.

    Returns:
        The settings.

    Raises:
        ConfigurationError: If the cost is negative or the fraction is not above 0 and at most 1.
    """
    config = ThresholdConfig(**yaml.safe_load(path.read_text(encoding="utf-8"))["thresholds"])
    if config.fp_cost < 0 or not 0 < config.review_fraction <= 1:
        raise ConfigurationError(
            f"{path} needs fp_cost of at least 0 and review_fraction above 0 and at most 1"
        )
    return config


def total_cost(
    y: npt.ArrayLike, amt: npt.ArrayLike, p: npt.ArrayLike, thr: float, fp_cost: float
) -> float:
    """Add up the cost of declining every transaction with a score of at least thr.

    Args:
        y: Labels, 1 for fraud and 0 otherwise.
        amt: Amounts in dollars, in the same order.
        p: Fraud scores, in the same order.
        thr: Decline threshold.
        fp_cost: Cost in dollars of declining one legitimate transaction.

    Returns:
        The amounts of all fraud that is not declined, plus fp_cost per false decline.
    """
    # Arrays, because pandas would match rows by index instead of by position.
    is_fraud = np.asarray(y) == 1
    is_declined = np.asarray(p) >= thr
    missed_dollars = np.asarray(amt)[is_fraud & ~is_declined].sum()
    false_declines = np.count_nonzero(~is_fraud & is_declined)
    return float(missed_dollars + fp_cost * false_declines)


def false_decline_rate(y: npt.ArrayLike, p: npt.ArrayLike, thr: float) -> float:
    """Compute the share of legitimate transactions that a decline threshold turns away.

    Args:
        y: Labels, 1 for fraud and 0 otherwise; at least one must be 0.
        p: Fraud scores in the same order.
        thr: Decline threshold.

    Returns:
        Declined legitimate transactions divided by all legitimate ones.
    """
    is_legitimate = np.asarray(y) == 0
    return float((np.asarray(p)[is_legitimate] >= thr).mean())


def capture_rate(y: npt.ArrayLike, p: npt.ArrayLike, review_threshold: float) -> float:
    """Compute the share of fraud that a model version sends to review or declines.

    Args:
        y: Labels, 1 for fraud and 0 otherwise; at least one must be 1.
        p: Fraud scores in the same order.
        review_threshold: Lowest score that is not approved.

    Returns:
        Reviewed or declined fraud divided by all fraud, as the live metric of the same name.
    """
    is_fraud = np.asarray(y) == 1
    return float((np.asarray(p)[is_fraud] >= review_threshold).mean())


def choose_thresholds(
    y: npt.ArrayLike, amt: npt.ArrayLike, p: npt.ArrayLike, config: ThresholdConfig
) -> Thresholds:
    """Find the decline threshold with the lowest total cost and derive the review threshold.

    Args:
        y: Labels, 1 for fraud and 0 otherwise.
        amt: Amounts in dollars, in the same order.
        p: Fraud scores, in the same order.
        config: Settings from load_threshold_config.

    Returns:
        The thresholds and their effect. If several candidates cost the same, the lowest is used,
        which declines the most fraud.

    Raises:
        DataValidationError: If the labels and scores fail validate_scores, either class is absent,
            or the amounts do not match the labels.
    """
    labels, scores = validate_scores(y, p)
    amounts = np.asarray(amt, dtype=np.float64)
    if not has_both_classes(labels):
        raise DataValidationError("choosing thresholds needs fraud and legitimate transactions")
    if amounts.shape != labels.shape or not np.isfinite(amounts).all():
        raise DataValidationError("every transaction needs an amount")

    # min keeps the first of equal values, and the candidates are in ascending order.
    decline_threshold = min(
        CANDIDATE_THRESHOLDS,
        key=lambda thr: total_cost(labels, amounts, scores, thr, config.fp_cost),
    )
    is_declined = scores >= decline_threshold
    return Thresholds(
        decline_threshold=decline_threshold,
        review_threshold=decline_threshold * config.review_fraction,
        fraud_dollars_caught=float(amounts[is_declined & (labels == 1)].sum()),
        good_dollars_declined=float(amounts[is_declined & (labels == 0)].sum()),
    )
