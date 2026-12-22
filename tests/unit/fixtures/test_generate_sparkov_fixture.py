"""Tests for the committed Sparkov fixture and its generator."""

from pathlib import Path

import pandas as pd
import pytest

from tests.fixtures.generate_sparkov_fixture import FIXTURE_PATH, NIGHT_HOURS, write_fixture

SPARKOV_COLUMNS = [
    "trans_date_trans_time",
    "cc_num",
    "merchant",
    "category",
    "amt",
    "first",
    "last",
    "gender",
    "street",
    "city",
    "state",
    "zip",
    "lat",
    "long",
    "city_pop",
    "job",
    "dob",
    "trans_num",
    "unix_time",
    "merch_lat",
    "merch_long",
    "is_fraud",
]
MAX_BYTES = 5_000_000


@pytest.fixture(scope="module")
def transactions() -> pd.DataFrame:
    """The committed fixture, with parsed transaction times."""
    return pd.read_csv(FIXTURE_PATH, parse_dates=["trans_date_trans_time"])


@pytest.mark.unit
def test_write_fixture_same_seed_matches_committed_file(tmp_path: Path) -> None:
    regenerated = tmp_path / "regenerated.csv"

    write_fixture(regenerated)

    # Compared outside the assert: pytest would try to print a diff of two 4 MB values.
    is_identical = regenerated.read_bytes() == FIXTURE_PATH.read_bytes()
    assert is_identical, "run: uv run python tests/fixtures/generate_sparkov_fixture.py"


@pytest.mark.unit
def test_write_fixture_other_seed_changes_file(tmp_path: Path) -> None:
    other = tmp_path / "other.csv"

    write_fixture(other, seed=7)

    is_identical = other.read_bytes() == FIXTURE_PATH.read_bytes()
    assert not is_identical


@pytest.mark.unit
def test_fixture_columns_match_sparkov(transactions: pd.DataFrame) -> None:
    assert list(transactions.columns) == SPARKOV_COLUMNS
    assert not transactions.isna().any(axis=None)


@pytest.mark.unit
def test_fixture_size_is_within_limits(transactions: pd.DataFrame) -> None:
    days = transactions["trans_date_trans_time"].dt.date

    assert FIXTURE_PATH.stat().st_size < MAX_BYTES
    assert len(transactions) == pytest.approx(20_000, rel=0.05)
    assert transactions["cc_num"].nunique() == 50
    assert days.nunique() == 60


@pytest.mark.unit
def test_fixture_trans_num_is_unique(transactions: pd.DataFrame) -> None:
    assert transactions["trans_num"].is_unique


@pytest.mark.unit
def test_fixture_rows_are_in_time_order(transactions: pd.DataFrame) -> None:
    assert transactions["trans_date_trans_time"].is_monotonic_increasing


@pytest.mark.unit
def test_fixture_fraud_rate_is_realistic(transactions: pd.DataFrame) -> None:
    assert 0.005 <= transactions["is_fraud"].mean() <= 0.02


@pytest.mark.unit
def test_fixture_fraud_differs_from_legitimate(transactions: pd.DataFrame) -> None:
    traits = pd.DataFrame(
        {
            "is_fraud": transactions["is_fraud"],
            "night": transactions["trans_date_trans_time"].dt.hour.isin(NIGHT_HOURS),
            "online": transactions["category"].isin(["shopping_net", "misc_net"]),
            "high_amount": transactions["amt"] > 250,
        }
    )

    shares = traits.groupby("is_fraud").mean()

    assert (shares.loc[1] > 0.6).all()
    assert (shares.loc[0] < 0.2).all()
