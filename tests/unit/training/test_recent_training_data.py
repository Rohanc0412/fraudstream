"""Tests for the data of a retraining, with the answers of Postgres in memory."""

from contextlib import nullcontext
from datetime import timedelta
from pathlib import Path
from unittest.mock import Mock

import pandas as pd
import pytest

from fraudstream.exceptions import ConfigurationError
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import FEATURE_NAMES
from fraudstream.training.recent_training_data import (
    SELECT_FIRST_DECISION,
    SELECT_LABELLED,
    TRAINING_COLUMNS,
    collect_labelled_rows,
    load_recent_window,
)

pytestmark = pytest.mark.unit

DELAY = timedelta(days=30)


@pytest.fixture(scope="module")
def table(clean: pd.DataFrame) -> pd.DataFrame:
    """Feature table of the start of the fixture."""
    return compute_feature_table(clean.head(1_000))


def make_connection(scored: pd.DataFrame) -> Mock:
    """A database in which these rows have a decision and a released label."""
    first = None if scored.empty else scored["ts"].min().to_pydatetime()
    features = scored[list(FEATURE_NAMES)].to_dict("records")
    rows = [
        (ts.to_pydatetime(), bool(is_fraud), values)
        for ts, is_fraud, values in zip(scored["ts"], scored["is_fraud"], features, strict=True)
    ]
    answers = {
        SELECT_FIRST_DECISION: Mock(fetchone=lambda: (first,)),
        SELECT_LABELLED: Mock(fetchall=lambda: rows),
    }
    return Mock(transaction=nullcontext, execute=lambda query, *_: answers[query])


def test_collect_labelled_rows_takes_scored_days_from_stream(table: pd.DataFrame) -> None:
    earlier, scored = table.iloc[:600], table.iloc[600:]
    now = table["ts"].max().to_pydatetime() + DELAY

    # The ingested file does not know what an injector did to the stream.
    history = table.assign(amt=table["amt"].where(table.index < 600, 0.0))
    rows = collect_labelled_rows(make_connection(scored), history, now, DELAY)

    expected = pd.concat([earlier, scored], ignore_index=True)[TRAINING_COLUMNS]
    pd.testing.assert_frame_equal(rows, expected, check_dtype=False)
    assert rows["ts"].dtype == table["ts"].dtype


def test_collect_labelled_rows_leaves_out_history_without_released_label(
    table: pd.DataFrame,
) -> None:
    latest = table["ts"].iloc[300]

    rows = collect_labelled_rows(
        make_connection(table.head(0)), table, latest.to_pydatetime() + DELAY, DELAY
    )

    assert rows["ts"].max() == latest


def test_load_recent_window_value_not_positive_raises(tmp_path: Path) -> None:
    path = tmp_path / "model.yaml"
    path.write_text(
        "retraining: { window_months: 12, val_days: 0, holdout_days: 14 }", encoding="utf-8"
    )

    with pytest.raises(ConfigurationError, match="retraining"):
        load_recent_window(path)


def test_load_recent_window_project_values_leave_most_months_for_train() -> None:
    window = load_recent_window()

    assert window.val_days + window.holdout_days < window.window_months * 30 / 2
