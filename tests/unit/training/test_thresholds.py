"""Tests for the cost function and the choice of thresholds."""

from pathlib import Path

import pandas as pd
import pytest

from fraudstream.exceptions import ConfigurationError, DataValidationError
from fraudstream.training.thresholds import (
    ThresholdConfig,
    capture_rate,
    choose_thresholds,
    false_decline_rate,
    load_threshold_config,
    total_cost,
)

CONFIG = ThresholdConfig(fp_cost=15, review_fraction=0.5)

# Declining at 0.40 costs one false decline (15) and misses the fraud of 5: 20 in total. A lower
# threshold adds false declines, and a higher one misses the fraud of 100. Only 0.40 gives 20.
LABELS = [0, 0, 1, 0, 1, 0, 1]
AMOUNTS = [30.0, 40.0, 5.0, 50.0, 100.0, 60.0, 200.0]
SCORES = [0.05, 0.10, 0.20, 0.39, 0.40, 0.70, 0.90]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("threshold", "expected_cost"),
    [
        (0.01, 4 * 15),
        (0.39, 5 + 2 * 15),
        (0.40, 5 + 15),
        (0.41, 5 + 100 + 15),
        (0.99, 5 + 100 + 200),
    ],
)
def test_total_cost_adds_missed_amounts_and_false_declines(
    threshold: float, expected_cost: float
) -> None:
    assert total_cost(LABELS, AMOUNTS, SCORES, threshold, fp_cost=15) == expected_cost


@pytest.mark.unit
def test_total_cost_matches_rows_by_position_not_index() -> None:
    amounts = pd.Series(AMOUNTS, index=range(100, 107))

    assert total_cost(pd.Series(LABELS), amounts, pd.Series(SCORES), 0.40, fp_cost=15) == 20


@pytest.mark.unit
def test_false_decline_rate_counts_legitimate_rows_at_or_above_threshold() -> None:
    # Four legitimate rows; 0.39 and 0.70 reach the threshold.
    assert false_decline_rate(LABELS, SCORES, 0.39) == 2 / 4


@pytest.mark.unit
def test_capture_rate_counts_fraud_at_or_above_review_threshold() -> None:
    # Three frauds; 0.40 and 0.90 reach the threshold.
    assert capture_rate(LABELS, SCORES, 0.40) == 2 / 3


@pytest.mark.unit
def test_choose_thresholds_known_optimum_returns_it() -> None:
    thresholds = choose_thresholds(LABELS, AMOUNTS, SCORES, CONFIG)

    assert thresholds.decline_threshold == 0.40
    assert thresholds.review_threshold == 0.20


@pytest.mark.unit
def test_choose_thresholds_reports_dollars_at_decline_threshold() -> None:
    thresholds = choose_thresholds(LABELS, AMOUNTS, SCORES, CONFIG)

    assert thresholds.fraud_dollars_caught == 300
    assert thresholds.good_dollars_declined == 60


@pytest.mark.unit
def test_choose_thresholds_expensive_false_declines_raise_threshold() -> None:
    config = ThresholdConfig(fp_cost=1_000, review_fraction=0.5)

    assert choose_thresholds(LABELS, AMOUNTS, SCORES, config).decline_threshold > 0.70


@pytest.mark.unit
def test_choose_thresholds_equal_costs_returns_lowest() -> None:
    thresholds = choose_thresholds([0, 1], [10.0, 10.0], [0.2, 0.8], CONFIG)

    assert thresholds.decline_threshold == 0.21


@pytest.mark.unit
def test_choose_thresholds_uses_review_fraction() -> None:
    config = ThresholdConfig(fp_cost=15, review_fraction=0.25)

    assert choose_thresholds(LABELS, AMOUNTS, SCORES, config).review_threshold == 0.10


@pytest.mark.unit
@pytest.mark.parametrize("labels", [[0, 0], [1, 1]])
def test_choose_thresholds_one_class_raises(labels: list[int]) -> None:
    with pytest.raises(DataValidationError, match="fraud and legitimate"):
        choose_thresholds(labels, [10.0, 10.0], [0.2, 0.8], CONFIG)


@pytest.mark.unit
@pytest.mark.parametrize("amounts", [[10.0], [10.0, float("nan")]])
def test_choose_thresholds_missing_amount_raises(amounts: list[float]) -> None:
    with pytest.raises(DataValidationError, match="amount"):
        choose_thresholds([0, 1], amounts, [0.2, 0.8], CONFIG)


@pytest.mark.unit
def test_load_threshold_config_reads_repository_defaults() -> None:
    assert load_threshold_config() == CONFIG


@pytest.mark.unit
@pytest.mark.parametrize(("fp_cost", "review_fraction"), [(-1, 0.5), (15, 0), (15, 1.5)])
def test_load_threshold_config_invalid_value_raises(
    tmp_path: Path, fp_cost: float, review_fraction: float
) -> None:
    path = tmp_path / "model.yaml"
    path.write_text(
        f"thresholds: {{fp_cost: {fp_cost}, review_fraction: {review_fraction}}}", encoding="utf-8"
    )

    with pytest.raises(ConfigurationError, match="review_fraction"):
        load_threshold_config(path)
