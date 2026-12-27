"""Tests for the committed synthetic BAF fixture and its generator."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from fraudstream.monitoring.baf_benchmark import CATEGORICAL_COLUMNS, MODEL_COLUMNS
from fraudstream.monitoring.drift_detector import create_reference, detect_drift, load_drift_config
from tests.fixtures.generate_baf_fixture import (
    FIXTURE_PATH,
    LAST_STABLE_MONTH,
    SHIFTED_COLUMNS,
    write_fixture,
)

pytestmark = pytest.mark.unit

# Columns of BAF's Base.csv in order, with the types that pandas reads.
BAF_TYPES = {
    "fraud_bool": "int64",
    "income": "float64",
    "name_email_similarity": "float64",
    "prev_address_months_count": "int64",
    "current_address_months_count": "int64",
    "customer_age": "int64",
    "days_since_request": "float64",
    "intended_balcon_amount": "float64",
    "payment_type": "str",
    "zip_count_4w": "int64",
    "velocity_6h": "float64",
    "velocity_24h": "float64",
    "velocity_4w": "float64",
    "bank_branch_count_8w": "int64",
    "date_of_birth_distinct_emails_4w": "int64",
    "employment_status": "str",
    "credit_risk_score": "int64",
    "email_is_free": "int64",
    "housing_status": "str",
    "phone_home_valid": "int64",
    "phone_mobile_valid": "int64",
    "bank_months_count": "int64",
    "has_other_cards": "int64",
    "proposed_credit_limit": "float64",
    "foreign_request": "int64",
    "source": "str",
    "session_length_in_minutes": "float64",
    "device_os": "str",
    "keep_alive_session": "int64",
    "device_distinct_emails_8w": "int64",
    "device_fraud_count": "int64",
    "month": "int64",
}
MAX_BYTES = 5_000_000


@pytest.fixture(scope="module")
def applications() -> pd.DataFrame:
    """The committed fixture."""
    return pd.read_csv(FIXTURE_PATH)


def test_write_fixture_same_seed_matches_committed_file(tmp_path: Path) -> None:
    regenerated = tmp_path / "regenerated.csv"

    write_fixture(regenerated)

    # Compared outside the assert: pytest would try to print a diff of two 3 MB values.
    is_identical = regenerated.read_bytes() == FIXTURE_PATH.read_bytes()
    assert is_identical, "run: uv run python tests/fixtures/generate_baf_fixture.py"


def test_write_fixture_other_seed_changes_file(tmp_path: Path) -> None:
    other = tmp_path / "other.csv"

    write_fixture(other, seed=7)

    is_identical = other.read_bytes() == FIXTURE_PATH.read_bytes()
    assert not is_identical


def test_fixture_columns_and_types_match_baf(applications: pd.DataFrame) -> None:
    types = {name: str(dtype) for name, dtype in applications.dtypes.items()}

    assert list(types.items()) == list(BAF_TYPES.items())
    assert not applications.isna().any(axis=None)


def test_fixture_size_and_fraud_rate_are_within_limits(applications: pd.DataFrame) -> None:
    fraud_rates = applications.groupby("month")["fraud_bool"].mean()

    assert FIXTURE_PATH.stat().st_size < MAX_BYTES
    assert list(fraud_rates.index) == list(range(8))
    assert fraud_rates.between(0.005, 0.02).all()


def test_fixture_drifts_only_in_shifted_columns_after_stable_months(
    applications: pd.DataFrame,
) -> None:
    config = load_drift_config()
    is_stable = applications["month"] <= LAST_STABLE_MONTH
    reference = create_reference(
        applications[is_stable], np.empty(0), config.reference_rows, 42, MODEL_COLUMNS
    )

    drifted = {}
    for month in (LAST_STABLE_MONTH, applications["month"].max()):
        rows = applications.loc[applications["month"] == month, MODEL_COLUMNS]
        result = detect_drift(
            reference, rows, np.empty(0), config.feature_threshold, CATEGORICAL_COLUMNS
        )
        drifted[month] = {
            name
            for name, value in result.feature_drift.items()
            if value >= config.feature_threshold
        }

    assert drifted == {2: set(), 7: set(SHIFTED_COLUMNS)}
