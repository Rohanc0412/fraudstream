"""Tests for the BAF benchmark, on a small synthetic file with the columns of BAF."""

from collections.abc import Callable
from datetime import date
from pathlib import Path
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pytest

from fraudstream.exceptions import DataValidationError
from fraudstream.monitoring import baf_benchmark
from fraudstream.monitoring.baf_benchmark import (
    END_MARKER,
    LABEL,
    MONTH,
    NUMERICAL_COLUMNS,
    SECTION_HEADING,
    START_MARKER,
    MonthResult,
    describe_run,
    format_table,
    load_applications,
    main,
    run_benchmark,
    write_section,
)
from fraudstream.monitoring.drift_detector import DriftResult, load_drift_config
from tests.fixtures.generate_baf_fixture import FIXTURE_PATH

pytestmark = pytest.mark.unit

HEADER = "| month | drift_flag | champion_pr_auc | retrained_pr_auc | gate |"


@pytest.fixture(scope="module")
def applications() -> pd.DataFrame:
    """The committed fixture, as the benchmark reads it."""
    return load_applications(FIXTURE_PATH)


def create_constant_model() -> Mock:
    """A model that gives every row the same score, for tests in which the scores do not matter."""
    return Mock(predict=lambda rows: np.full(len(rows), 0.5))


def test_main_fixture_writes_one_row_per_month(tmp_path: Path) -> None:
    output = tmp_path / "results.md"
    output.write_text("# Results\n", encoding="utf-8")

    main(["--input", str(FIXTURE_PATH), "--output", str(output), "--measured-on", "2026-12-26"])

    lines = output.read_text(encoding="utf-8").splitlines()
    table = [line for line in lines if line.startswith("|")]
    rows = [[cell.strip() for cell in line.strip("|").split("|")] for line in table[2:]]
    assert table[0] == HEADER
    assert [row[0] for row in rows] == ["3", "4", "5", "6", "7"]
    # Only 4 of 29 features change in the fixture, fewer than the alert threshold.
    assert {row[1] for row in rows} == {"no"}
    # 1% of the rows are fraud, which is the PR-AUC of random scores.
    assert all(0.1 < float(value) <= 1 for row in rows for value in row[2:4])
    assert all(row[4] == "passed" or row[4].startswith("rejected: ") for row in rows)
    # Month 3 is the control: both models were trained on the months 0 to 2.
    assert rows[0][2] == rows[0][3]
    assert "pr_auc" in rows[0][4]


def test_run_benchmark_models_are_trained_only_on_earlier_months(
    monkeypatch: pytest.MonkeyPatch, applications: pd.DataFrame
) -> None:
    trained_months = []

    def record_fit(inputs: pd.DataFrame, labels: pd.Series, params: dict[str, float]) -> Mock:
        assert MONTH not in inputs
        assert LABEL not in inputs
        assert labels.index.equals(inputs.index)
        assert "seed" in params
        trained_months.append(sorted(set(applications.loc[inputs.index, MONTH])))
        return create_constant_model()

    monkeypatch.setattr(baf_benchmark, "fit_model", record_fit)
    monkeypatch.setattr(baf_benchmark, "detect_drift", lambda *_: DriftResult(0.0, {}, None))

    run_benchmark(applications)

    # Champion, then months 3 to 7; each time first without the month that sets the threshold.
    windows = [[0, 1, 2], [0, 1, 2], [1, 2, 3], [2, 3, 4], [3, 4, 5], [4, 5, 6]]
    assert trained_months == [months for window in windows for months in (window[:2], window)]


def test_run_benchmark_flags_only_shares_above_alert_threshold(
    monkeypatch: pytest.MonkeyPatch, applications: pd.DataFrame
) -> None:
    limit = load_drift_config().share_alert_threshold
    shares = iter([0.0, limit, limit + 0.01, 1.0, 0.0])
    monkeypatch.setattr(
        baf_benchmark, "detect_drift", lambda *_: DriftResult(next(shares), {}, None)
    )
    monkeypatch.setattr(baf_benchmark, "fit_model", lambda *_: create_constant_model())

    results = run_benchmark(applications)

    assert [result.drift_flag for result in results] == [False, False, True, True, False]


def test_run_benchmark_month_with_most_columns_changed_is_flagged(
    monkeypatch: pytest.MonkeyPatch, applications: pd.DataFrame
) -> None:
    monkeypatch.setattr(baf_benchmark, "fit_model", lambda *_: create_constant_model())
    numbers = list(NUMERICAL_COLUMNS)
    is_last = applications[MONTH] == 7
    changed = applications.assign(
        **applications[numbers].where(~is_last, applications[numbers] * 3)
    )

    results = run_benchmark(changed)

    assert [result.drift_flag for result in results] == [False, False, False, False, True]


def test_format_table_passed_and_rejected_months() -> None:
    results = [
        MonthResult(3, False, 0.15, 0.15, "rejected: pr_auc, cost"),
        MonthResult(4, True, 0.1, 0.23456, "passed"),
    ]

    assert format_table(results).splitlines() == [
        HEADER,
        "| --- | --- | --- | --- | --- |",
        "| 3 | no | 0.1500 | 0.1500 | rejected: pr_auc, cost |",
        "| 4 | yes | 0.1000 | 0.2346 | passed |",
    ]


def test_describe_run_names_day_file_and_rows() -> None:
    text = describe_run(date(2026, 12, 26), Path("data/baf/Base.csv"), 1_000_000)

    assert "2026-12-26 with `Base.csv`, 1,000,000 rows" in text


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda table: table.drop(columns="payment_type"), "payment_type"),
        (lambda table: table.assign(fraud_bool=2), "fraud_bool"),
        (lambda table: table[table["month"] != 5], r"months \[5\]"),
    ],
)
def test_load_applications_invalid_file_raises(
    tmp_path: Path, change: Callable[[pd.DataFrame], pd.DataFrame], message: str
) -> None:
    path = tmp_path / "baf.csv"
    change(pd.read_csv(FIXTURE_PATH)).to_csv(path, index=False)

    with pytest.raises(DataValidationError, match=message):
        load_applications(path)


def test_write_section_second_run_replaces_table_and_keeps_text(tmp_path: Path) -> None:
    path = tmp_path / "results.md"
    path.write_text("# Results\n\nEarlier.\n", encoding="utf-8")
    write_section(path, "first")
    comment = "\nWritten by hand.\n\n## Later section\n"
    path.write_text(path.read_text(encoding="utf-8") + comment, encoding="utf-8")

    write_section(path, "second")

    assert path.read_text(encoding="utf-8") == (
        f"# Results\n\nEarlier.\n\n{SECTION_HEADING}\n\n{START_MARKER}\n\nsecond\n\n{END_MARKER}\n"
        + comment
    )


@pytest.mark.parametrize("text", [START_MARKER, END_MARKER, f"{END_MARKER}\n{START_MARKER}"])
def test_write_section_broken_markers_raise_and_keep_file(tmp_path: Path, text: str) -> None:
    path = tmp_path / "results.md"
    path.write_text(text, encoding="utf-8")

    with pytest.raises(DataValidationError, match="before"):
        write_section(path, "new")

    assert path.read_text(encoding="utf-8") == text
