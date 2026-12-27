"""Tests for drift detection, on one week of the fixture."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from fraudstream.exceptions import ConfigurationError
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import FEATURE_NAMES
from fraudstream.monitoring.drift_detector import (
    DriftReference,
    DriftResult,
    compute_log_odds,
    compute_score_psi,
    create_reference,
    detect_drift,
    load_drift_config,
    read_reference,
    write_reference,
)

pytestmark = pytest.mark.unit

CONFIG = load_drift_config()
WEEK_START = pd.Timestamp("2019-02-01", tz="UTC")
WEEK_END = WEEK_START + pd.Timedelta(days=CONFIG.drift_window_days)
SCORES = np.random.default_rng(42).beta(0.1, 10, size=5_000)


def compute_week(transactions: pd.DataFrame) -> pd.DataFrame:
    """Features of the transactions in the week, with the history before it."""
    table = compute_feature_table(transactions[transactions["ts"] < WEEK_END])
    return table.loc[table["ts"] >= WEEK_START, list(FEATURE_NAMES)].reset_index(drop=True)


@pytest.fixture(scope="module")
def week(clean: pd.DataFrame) -> pd.DataFrame:
    """Features of the week as it was."""
    return compute_week(clean)


def detect(week: pd.DataFrame, current: pd.DataFrame) -> DriftResult:
    """Compare a table with the week, at the project's threshold."""
    return detect_drift(DriftReference(week, SCORES), current, SCORES, CONFIG.feature_threshold)


def test_detect_drift_window_with_itself_finds_nothing(week: pd.DataFrame) -> None:
    result = detect(week, week)

    assert result.drift_share < 0.1
    assert result.feature_drift == pytest.approx(dict.fromkeys(FEATURE_NAMES, 0), abs=1e-6)
    assert result.score_psi == pytest.approx(0)


def test_detect_drift_transactions_with_triple_amt_exceeds_alert_threshold(
    clean: pd.DataFrame, week: pd.DataFrame
) -> None:
    amounts = clean["amt"].where(clean["ts"] < WEEK_START, clean["amt"] * 3)

    result = detect(week, compute_week(clean.assign(amt=amounts)))

    assert result.drift_share > CONFIG.share_alert_threshold
    assert result.feature_drift["amt"] >= CONFIG.feature_threshold


def test_detect_drift_triple_amt_column_flags_only_amt(week: pd.DataFrame) -> None:
    result = detect(week, week.assign(amt=week["amt"] * 3))

    flagged = [
        name for name, drift in result.feature_drift.items() if drift >= CONFIG.feature_threshold
    ]
    assert flagged == ["amt"]
    assert result.drift_share == pytest.approx(1 / len(FEATURE_NAMES))


def test_detect_drift_one_category_only_flags_category(week: pd.DataFrame) -> None:
    result = detect(week, week.assign(category="travel"))

    assert result.feature_drift["category"] >= CONFIG.feature_threshold


def test_detect_drift_without_scores_has_no_score_psi(week: pd.DataFrame) -> None:
    reference = DriftReference(week, SCORES)

    result = detect_drift(reference, week, np.empty(0), CONFIG.feature_threshold)

    assert result.score_psi is None


def test_detect_drift_table_with_other_columns_compares_those() -> None:
    table = pd.DataFrame({"income": np.arange(100.0), "source": ["app", "web"] * 50, "month": 0})
    reference = create_reference(table, np.empty(0), 100, 42, ["income", "source"])

    result = detect_drift(
        reference, table.assign(source="web"), np.empty(0), CONFIG.feature_threshold, ["source"]
    )

    assert result.drift_share == 0.5
    assert result.feature_drift["income"] == pytest.approx(0)
    assert result.feature_drift["source"] >= CONFIG.feature_threshold


def test_compute_score_psi_shift_near_zero_is_visible() -> None:
    small_scores = SCORES[SCORES < 0.01]

    assert compute_score_psi(small_scores, small_scores * 20) > 0.2


def test_compute_log_odds_limits_are_finite_and_order_is_kept() -> None:
    odds = compute_log_odds(np.array([0, 1e-6, 0.5, 1]))

    assert np.isfinite(odds).all()
    assert (np.diff(odds) > 0).all()
    assert odds[2] == 0


def test_create_reference_same_seed_gives_same_sample(week: pd.DataFrame) -> None:
    train = week.assign(is_fraud=0)

    first, second = (create_reference(train, SCORES, 100, seed=42).features for _ in range(2))

    assert list(first.columns) == list(FEATURE_NAMES)
    assert len(first) == 100
    pd.testing.assert_frame_equal(first, second)


def test_read_reference_returns_what_was_written(week: pd.DataFrame, tmp_path: Path) -> None:
    write_reference(DriftReference(week, SCORES), tmp_path)

    restored = read_reference(tmp_path)

    pd.testing.assert_frame_equal(restored.features, week)
    np.testing.assert_array_equal(restored.holdout_scores, SCORES)


@pytest.mark.parametrize(
    ("name", "value"), [("drift_window_days", 0), ("share_alert_threshold", 1)]
)
def test_load_drift_config_invalid_value_raises(tmp_path: Path, name: str, value: int) -> None:
    path = tmp_path / "monitoring.yaml"
    path.write_text(yaml.safe_dump({"drift": {**CONFIG._asdict(), name: value}}), encoding="utf-8")

    with pytest.raises(ConfigurationError, match="drift values"):
        load_drift_config(path)
