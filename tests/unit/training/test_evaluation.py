"""Tests for the evaluation metrics and slices."""

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from fraudstream.exceptions import DataValidationError
from fraudstream.training.evaluation import (
    SLICES_FILE_NAME,
    evaluate,
    label_hour_buckets,
    pr_auc,
    recall_at_fpr,
)


@pytest.fixture
def random_scores(clean: pd.DataFrame) -> np.ndarray:
    """One seeded score per fixture row, unrelated to the label."""
    return np.random.default_rng(42).random(len(clean))


@pytest.mark.unit
def test_pr_auc_perfect_scores_returns_one() -> None:
    labels = [0, 1, 0, 1, 0]

    assert pr_auc(labels, labels) == 1.0


@pytest.mark.unit
@pytest.mark.parametrize("positive_rate", [0.01, 0.1, 0.5])
def test_pr_auc_random_scores_returns_about_positive_rate(positive_rate: float) -> None:
    generator = np.random.default_rng(42)
    labels = (generator.random(100_000) < positive_rate).astype(int)

    assert pr_auc(labels, generator.random(100_000)) == pytest.approx(labels.mean(), abs=0.02)


@pytest.mark.unit
def test_recall_at_fpr_counts_only_fraud_above_allowed_false_positives() -> None:
    # Of 200 legitimate rows, 1% allows two above the threshold. The third is at 0.7.
    legitimate_scores = [0.95, 0.85, 0.7, *[0.1] * 197]
    fraud_scores = [0.99, 0.9, 0.8, 0.6]
    labels = [0] * 200 + [1] * 4

    assert recall_at_fpr(labels, legitimate_scores + fraud_scores) == 0.75


@pytest.mark.unit
def test_recall_at_fpr_uses_best_point_on_straight_part_of_curve() -> None:
    # Each score is shared by one fraud and 100 legitimate rows, so the ROC curve is a line.
    scores = np.repeat(np.arange(1, 201) / 200, 101)
    labels = np.tile([1] + [0] * 100, 200)

    assert recall_at_fpr(labels, scores) == pytest.approx(0.01)


@pytest.mark.unit
def test_label_hour_buckets_starts_new_bucket_every_six_hours() -> None:
    times = pd.Series(
        pd.to_datetime(
            [
                "2019-01-01 00:00:00",
                "2019-01-01 05:59:59",
                "2019-01-02 06:00:00",
                "2019-01-02 12:00:00",
                "2019-01-03 23:59:59",
            ],
            utc=True,
        )
    )

    assert label_hour_buckets(times).tolist() == ["00-06", "00-06", "06-12", "12-18", "18-24"]


@pytest.mark.unit
def test_evaluate_writes_one_entry_per_category_in_input(
    clean: pd.DataFrame, random_scores: np.ndarray, tmp_path: Path
) -> None:
    is_kept = (clean["category"] != "travel").to_numpy()

    evaluate(clean[is_kept], random_scores[is_kept], tmp_path / "new")

    slices = json.loads((tmp_path / "new" / SLICES_FILE_NAME).read_text(encoding="utf-8"))
    assert set(slices["by_category"]) == set(clean["category"]) - {"travel"}
    assert list(slices["by_hour_bucket"]) == ["00-06", "06-12", "12-18", "18-24"]


@pytest.mark.unit
def test_evaluate_returns_content_of_file(
    clean: pd.DataFrame, random_scores: np.ndarray, tmp_path: Path
) -> None:
    report = evaluate(clean, random_scores, tmp_path)

    assert json.loads((tmp_path / SLICES_FILE_NAME).read_text(encoding="utf-8")) == report


@pytest.mark.unit
def test_evaluate_slice_equals_metrics_of_its_rows(
    clean: pd.DataFrame, random_scores: np.ndarray, tmp_path: Path
) -> None:
    # Reversed, so the index no longer matches the row positions.
    transactions = clean.iloc[::-1]
    is_in_slice = (transactions["category"] == "shopping_net").to_numpy()
    labels = transactions["is_fraud"].to_numpy()[is_in_slice]

    report = evaluate(transactions, random_scores, tmp_path)

    assert report["by_category"]["shopping_net"] == {
        "rows": is_in_slice.sum(),
        "fraud_rows": labels.sum(),
        "pr_auc": pr_auc(labels, random_scores[is_in_slice]),
        "recall_at_1pct_fpr": recall_at_fpr(labels, random_scores[is_in_slice]),
    }


@pytest.mark.unit
@pytest.mark.parametrize("slice_name", ["by_category", "by_hour_bucket"])
def test_evaluate_slices_cover_every_row_once(
    clean: pd.DataFrame, random_scores: np.ndarray, tmp_path: Path, slice_name: str
) -> None:
    report = evaluate(clean, random_scores, tmp_path)

    entries = report[slice_name].values()
    assert sum(entry["rows"] for entry in entries) == report["overall"]["rows"] == len(clean)
    assert sum(entry["fraud_rows"] for entry in entries) == clean["is_fraud"].sum()


@pytest.mark.unit
def test_evaluate_slice_without_fraud_has_null_metrics(clean: pd.DataFrame, tmp_path: Path) -> None:
    legitimate = clean[clean["is_fraud"] == 0].head(10)

    report = evaluate(legitimate, np.full(10, 0.5), tmp_path)

    assert report["overall"] == {
        "rows": 10,
        "fraud_rows": 0,
        "pr_auc": None,
        "recall_at_1pct_fpr": None,
    }


@pytest.mark.unit
@pytest.mark.parametrize("scores", [[0.5], [0.5, np.nan], [0.5, 1.5]])
def test_evaluate_unusable_scores_raises(
    clean: pd.DataFrame, tmp_path: Path, scores: list[float]
) -> None:
    with pytest.raises(DataValidationError, match="scores"):
        evaluate(clean.head(2), scores, tmp_path)


@pytest.mark.unit
def test_evaluate_label_other_than_zero_or_one_raises(clean: pd.DataFrame, tmp_path: Path) -> None:
    with pytest.raises(DataValidationError, match="labels must be 0 or 1"):
        evaluate(clean.head(2).assign(is_fraud=[0, 2]), [0.1, 0.2], tmp_path)
