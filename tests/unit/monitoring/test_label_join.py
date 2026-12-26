"""Tests for the live metrics. The queries are tested on the real Postgres, in tests/integration."""

from pathlib import Path

import pandas as pd
import pytest

from fraudstream.exceptions import ConfigurationError, DataValidationError
from fraudstream.monitoring.label_join import (
    JOINED_COLUMNS,
    LivePerformance,
    VersionCapture,
    compute_capture_by_version,
    compute_live_performance,
    load_live_performance_config,
)

pytestmark = pytest.mark.unit

type JoinedRow = tuple[bool, float | None, str | None, float | None]


def make_joined(*rows: JoinedRow, versions: tuple[str | None, ...] | None = None) -> pd.DataFrame:
    """Labels with their decisions, all by version 1 unless versions are given."""
    joined = pd.DataFrame(rows, columns=JOINED_COLUMNS[:-1])
    return joined.assign(model_version=list(versions or ["1"] * len(rows)))


def test_compute_live_performance_counts_reviewed_and_declined_fraud() -> None:
    joined = make_joined(
        (True, 0.9, "decline", 100.0),
        (True, 0.6, "review", 20.0),
        (True, 0.1, "approve", 3.0),
        (True, 0.2, "approve", 4.0),
        (False, 0.95, "decline", 5_000.0),
        (False, 0.0, "approve", 6_000.0),
    )

    performance = compute_live_performance(joined)

    assert performance.capture_rate == 0.5
    assert performance.fraud_dollars_caught == 120
    # By falling score: legitimate, then the four frauds at precision 1/2, 2/3, 3/4 and 4/5.
    assert performance.live_pr_auc == pytest.approx((1 / 2 + 2 / 3 + 3 / 4 + 4 / 5) / 4)


def test_compute_live_performance_fraud_without_decision_is_missed() -> None:
    joined = make_joined(
        (True, 0.9, "decline", 100.0), (True, None, None, None), (False, 0.1, "approve", 5.0)
    )

    assert compute_live_performance(joined) == LivePerformance(1.0, 0.5, 100.0)


def test_compute_live_performance_without_labels_is_unknown() -> None:
    assert compute_live_performance(make_joined()) == LivePerformance(None, None, 0.0)


def test_compute_live_performance_without_fraud_is_unknown() -> None:
    joined = make_joined((False, 0.9, "decline", 5.0), (False, 0.1, "approve", 5.0))

    assert compute_live_performance(joined) == LivePerformance(None, None, 0.0)


def test_compute_live_performance_without_any_decision_has_no_pr_auc() -> None:
    joined = make_joined((True, None, None, None), (False, None, None, None))

    assert compute_live_performance(joined) == LivePerformance(None, 0.0, 0.0)


def test_compute_capture_by_version_keeps_new_champion_apart() -> None:
    joined = make_joined(
        (True, 0.1, "approve", 5.0),
        (True, 0.2, "approve", 5.0),
        (True, 0.9, "decline", 5.0),
        (True, 0.9, "decline", 5.0),
        (True, 0.4, "review", 5.0),
        (False, 0.1, "approve", 5.0),
        (True, None, None, None),
        versions=("3", "3", "3", "4", "4", "5", None),
    )

    captures = compute_capture_by_version(joined)

    assert captures == {"3": VersionCapture(1 / 3, 3), "4": VersionCapture(1.0, 2)}
    assert compute_live_performance(joined).capture_rate == 0.5


def test_compute_capture_by_version_without_labels_is_empty() -> None:
    assert compute_capture_by_version(make_joined()) == {}


def test_compute_live_performance_invalid_score_raises() -> None:
    joined = make_joined((True, 1.5, "decline", 5.0), (False, 0.1, "approve", 5.0))

    with pytest.raises(DataValidationError, match="between 0 and 1"):
        compute_live_performance(joined)


def test_load_live_performance_config_project_window_is_30_days() -> None:
    assert load_live_performance_config().window_days == 30


@pytest.mark.parametrize(
    "values", ["window_days: 0, poll_seconds: 5", "window_days: 7, poll_seconds: 0"]
)
def test_load_live_performance_config_value_not_positive_raises(
    tmp_path: Path, values: str
) -> None:
    path = tmp_path / "monitoring.yaml"
    path.write_text(f"live_performance: {{ {values} }}", encoding="utf-8")

    with pytest.raises(ConfigurationError, match="live_performance"):
        load_live_performance_config(path)
