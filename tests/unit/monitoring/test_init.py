"""Smoke test: the locked Evidently and pandas versions work together (ADR-0021)."""

import pandas as pd
import pytest
from evidently import Report
from evidently.presets import DataDriftPreset

ROWS = 500
COLUMNS = ["amt", "category", "city_pop"]


@pytest.mark.unit
def test_data_drift_preset_one_shifted_column_reports_only_that_column(clean: pd.DataFrame) -> None:
    reference = clean[COLUMNS].head(ROWS)
    current = reference.assign(amt=reference["amt"] * 10)

    report = Report([DataDriftPreset()]).run(current, reference)

    values = {metric["metric_name"]: metric["value"] for metric in report.dict()["metrics"]}
    drifted = next(
        value for name, value in values.items() if name.startswith("DriftedColumnsCount")
    )
    assert drifted["count"] == 1
    p_values = {
        column: value
        for name, value in values.items()
        for column in COLUMNS
        if name.startswith(f"ValueDrift(column={column},")
    }
    assert p_values["amt"] < 0.05
    assert p_values["category"] == p_values["city_pop"] == pytest.approx(1)
