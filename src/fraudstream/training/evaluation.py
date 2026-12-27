"""Measure how well fraud scores rank transactions, overall and per slice.

Runs after a model has scored a split it was not trained on. The slices show whether a good overall
score hides a merchant category or a time of day where the model is weak. Time slices use event
time, as every other stage does.
"""

import json
from pathlib import Path
from typing import NamedTuple

import numpy as np
import numpy.typing as npt
import pandas as pd
from sklearn.metrics import (  # type: ignore[import-untyped]
    average_precision_score,
    roc_curve,
)

from fraudstream.exceptions import DataValidationError

SLICES_FILE_NAME = "slices.json"
# Part of the metric's name, so it is fixed: another value would not compare with earlier runs.
MAX_FPR = 0.01
BUCKET_HOURS = 6


class Metrics(NamedTuple):
    """Quality of the scores on one group of transactions.

    Attributes:
        rows: Number of transactions.
        fraud_rows: Number of fraudulent ones.
        pr_auc: Average precision; None without both fraud and legitimate transactions.
        recall_at_1pct_fpr: Highest recall with a false positive rate of at most MAX_FPR; None
            without both fraud and legitimate transactions.
    """

    rows: int
    fraud_rows: int
    pr_auc: float | None
    recall_at_1pct_fpr: float | None


def pr_auc(y: npt.ArrayLike, p: npt.ArrayLike) -> float:
    """Compute the average precision, a summary of the precision-recall curve.

    Args:
        y: Labels, 1 for fraud and 0 otherwise; at least one must be 1.
        p: Fraud scores in the same order.

    Returns:
        1.0 for a perfect ranking; random scores give about the fraud rate.
    """
    return float(average_precision_score(y, p))


def recall_at_fpr(y: npt.ArrayLike, p: npt.ArrayLike, max_fpr: float = MAX_FPR) -> float:
    """Compute the share of fraud caught when few legitimate transactions may be flagged.

    Args:
        y: Labels, 1 for fraud and 0 otherwise; both must occur.
        p: Fraud scores in the same order.
        max_fpr: Highest allowed share of legitimate transactions that are flagged.

    Returns:
        The highest recall of any score threshold that stays within max_fpr.
    """
    # By default roc_curve drops points on straight lines, and one of them can be the best allowed.
    false_positive_rates, recalls, _ = roc_curve(y, p, drop_intermediate=False)
    return float(recalls[false_positive_rates <= max_fpr].max())


def validate_scores(
    y: npt.ArrayLike, p: npt.ArrayLike
) -> tuple[npt.NDArray[np.int64], npt.NDArray[np.float64]]:
    """Check that labels and scores fit together and drop any pandas index.

    Args:
        y: Labels.
        p: Fraud scores in the same order.

    Returns:
        Both as arrays, so that later operations match rows by position.

    Raises:
        DataValidationError: If the lengths differ, there are no rows, a label is not 0 or 1, or a
            score is missing or outside 0 to 1.
    """
    labels, scores = np.asarray(y), np.asarray(p, dtype=np.float64)
    if labels.shape != scores.shape or labels.size == 0:
        raise DataValidationError(f"got {labels.size} labels and {scores.size} scores")
    if not np.isin(labels, [0, 1]).all():
        raise DataValidationError("labels must be 0 or 1")
    # Written so that missing scores fail as well.
    if not ((scores >= 0) & (scores <= 1)).all():
        raise DataValidationError("scores must be between 0 and 1")
    return labels.astype(np.int64), scores


def has_both_classes(labels: npt.NDArray[np.int64]) -> bool:
    """Tell whether labels contain fraud and legitimate transactions.

    Args:
        labels: Labels from validate_scores.

    Returns:
        True if both occur.
    """
    return bool(0 < labels.sum() < labels.size)


def compute_metrics(labels: npt.NDArray[np.int64], scores: npt.NDArray[np.float64]) -> Metrics:
    """Measure one group of transactions.

    Args:
        labels: Labels from validate_scores.
        scores: Scores from validate_scores.

    Returns:
        The metrics of the group.
    """
    is_measurable = has_both_classes(labels)
    return Metrics(
        rows=labels.size,
        fraud_rows=int(labels.sum()),
        pr_auc=pr_auc(labels, scores) if is_measurable else None,
        recall_at_1pct_fpr=recall_at_fpr(labels, scores) if is_measurable else None,
    )


def label_hour_buckets(ts: "pd.Series[pd.Timestamp]") -> "pd.Series[str]":
    """Name the part of the day in which each transaction happened.

    Args:
        ts: Event times in UTC.

    Returns:
        ``00-06``, ``06-12``, ``12-18`` or ``18-24``; the end hour is excluded.
    """
    starts = ts.dt.hour // BUCKET_HOURS * BUCKET_HOURS
    return starts.map(lambda start: f"{start:02d}-{start + BUCKET_HOURS:02d}")


def compute_group_metrics(
    names: "pd.Series[str]", labels: npt.NDArray[np.int64], scores: npt.NDArray[np.float64]
) -> dict[str, Metrics]:
    """Measure scores per group of rows.

    Args:
        names: Name of the group of each row, in row order; any index.
        labels: Labels from validate_scores, in row order.
        scores: Scores from validate_scores, in row order.

    Returns:
        The metrics of every group that occurs, sorted by name.
    """
    return {
        str(name): compute_metrics(labels[rows], scores[rows])
        for name, rows in sorted(names.groupby(names).indices.items())
    }


def compute_slice_metrics(
    transactions: pd.DataFrame, labels: npt.NDArray[np.int64], scores: npt.NDArray[np.float64]
) -> dict[str, dict[str, Metrics]]:
    """Measure scores per category and per part of the day.

    Args:
        transactions: Transactions with category and ts; not modified.
        labels: Labels from validate_scores, in row order.
        scores: Scores from validate_scores, in row order.

    Returns:
        ``by_category`` and ``by_hour_bucket``, each with the metrics of every group that occurs.
    """
    group_names = {
        "by_category": transactions["category"].astype(str),
        "by_hour_bucket": label_hour_buckets(transactions["ts"]),
    }
    return {
        slice_name: compute_group_metrics(names, labels, scores)
        for slice_name, names in group_names.items()
    }


def evaluate(
    transactions: pd.DataFrame, p: npt.ArrayLike, output_dir: Path
) -> dict[str, dict[str, object]]:
    """Measure scores overall, per category and per part of the day, and write slices.json.

    Args:
        transactions: Labelled transactions with category, ts and is_fraud; not modified.
        p: Fraud score of each transaction, in row order.
        output_dir: Folder for slices.json; created if missing. An earlier file is replaced.

    Returns:
        The content of the file: ``overall`` holds the fields of Metrics, while ``by_category`` and
        ``by_hour_bucket`` hold one such dictionary per group that occurs in the transactions.

    Raises:
        DataValidationError: If the labels and scores fail validate_scores.
    """
    labels, scores = validate_scores(transactions["is_fraud"], p)
    report: dict[str, dict[str, object]] = {"overall": compute_metrics(labels, scores)._asdict()}
    for slice_name, groups in compute_slice_metrics(transactions, labels, scores).items():
        report[slice_name] = {name: metrics._asdict() for name, metrics in groups.items()}
    output_dir.mkdir(parents=True, exist_ok=True)
    content = json.dumps(report, indent=2, allow_nan=False) + "\n"
    (output_dir / SLICES_FILE_NAME).write_text(content, encoding="utf-8")
    return report
