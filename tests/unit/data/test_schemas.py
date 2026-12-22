"""Tests for the validation of transaction tables."""

import re
from collections.abc import Callable
from pathlib import Path

import pandas as pd
import pytest

from fraudstream.data.ingest import pseudonymize_transactions, read_transactions
from fraudstream.data.schemas import validate
from fraudstream.exceptions import DataValidationError
from tests.fixtures.generate_sparkov_fixture import FIXTURE_PATH

ROW = 100
Corruption = Callable[[pd.DataFrame], pd.DataFrame]


@pytest.fixture(scope="module")
def clean() -> pd.DataFrame:
    """The committed fixture in the form that ingestion writes; tests must not modify it."""
    return pseudonymize_transactions(read_transactions(FIXTURE_PATH), "test-salt")


def set_value(column: str, value: object) -> Corruption:
    """Create a corruption that replaces one value."""

    def corrupt(transactions: pd.DataFrame) -> pd.DataFrame:
        result = transactions.copy()
        result.loc[ROW, column] = value
        return result

    return corrupt


def shuffle_times(transactions: pd.DataFrame) -> pd.DataFrame:
    """Reassign the event times at random and leave the other columns in place."""
    shuffled = transactions["ts"].sample(frac=1, random_state=1, ignore_index=True)
    return transactions.assign(ts=shuffled)


def duplicate_trans_num(transactions: pd.DataFrame) -> pd.DataFrame:
    """Give one row the trans_num of the first row."""
    return set_value("trans_num", transactions.loc[0, "trans_num"])(transactions)


@pytest.mark.unit
def test_validate_clean_fixture_returns_same_rows(clean: pd.DataFrame, tmp_path: Path) -> None:
    result = validate(clean, tmp_path / "reports")

    pd.testing.assert_frame_equal(result, clean)
    assert not (tmp_path / "reports").exists()


@pytest.mark.unit
def test_validate_without_is_fraud_passes(clean: pd.DataFrame, tmp_path: Path) -> None:
    validate(clean.drop(columns="is_fraud"), tmp_path)


@pytest.mark.unit
@pytest.mark.parametrize("amount", [0.01, 50_000.0])
def test_validate_amount_at_limit_passes(
    clean: pd.DataFrame, tmp_path: Path, amount: float
) -> None:
    validate(set_value("amt", amount)(clean), tmp_path)


@pytest.mark.unit
def test_validate_equal_times_pass(clean: pd.DataFrame, tmp_path: Path) -> None:
    validate(set_value("ts", clean.loc[ROW - 1, "ts"])(clean), tmp_path)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("corrupt", "failed_check"),
    [
        pytest.param(set_value("amt", -5.0), "amt in_range(0.01, 50000): 1", id="negative-amt"),
        pytest.param(set_value("amt", 50_000.01), "amt in_range(0.01, 50000): 1", id="high-amt"),
        pytest.param(set_value("category", "casino"), "category isin(", id="unknown-category"),
        pytest.param(set_value("card_id", None), "card_id not_nullable: 1", id="null-card-id"),
        pytest.param(shuffle_times, "ts ts_monotonic: ", id="shuffled-times"),
        pytest.param(duplicate_trans_num, "trans_num field_uniqueness: 2", id="repeated-trans-num"),
        pytest.param(set_value("lat", 90.1), "lat in_range(-90, 90): 1", id="lat"),
        pytest.param(set_value("long", -180.1), "long in_range(-180, 180): 1", id="long"),
        pytest.param(set_value("merch_lat", -90.1), "merch_lat in_range(-90, 90)", id="merch-lat"),
        pytest.param(set_value("merch_long", 180.1), "merch_long in_range(", id="merch-long"),
        pytest.param(set_value("is_fraud", 2), "is_fraud isin([0, 1]): 1", id="is-fraud"),
        pytest.param(
            lambda df: df.assign(ts=df["ts"].dt.tz_localize(None)), "ts dtype(", id="naive-times"
        ),
        pytest.param(
            lambda df: df.drop(columns="ts"), "ts column_in_dataframe: 1", id="missing-column"
        ),
    ],
)
def test_validate_corrupted_copy_names_only_failed_check(
    clean: pd.DataFrame, tmp_path: Path, corrupt: Corruption, failed_check: str
) -> None:
    with pytest.raises(DataValidationError, match=re.escape(failed_check)) as raised:
        validate(corrupt(clean), tmp_path)

    reports = list(tmp_path.iterdir())
    assert len(reports) == 1
    assert reports[0].as_posix() in str(raised.value)
    assert pd.read_csv(reports[0])["check"].nunique() == 1


@pytest.mark.unit
def test_validate_several_problems_reports_all_in_one_file(
    clean: pd.DataFrame, tmp_path: Path
) -> None:
    corrupted = set_value("card_id", None)(set_value("amt", -5.0)(clean))

    with pytest.raises(DataValidationError, match=r"card_id not_nullable: 1.*amt in_range"):
        validate(corrupted, tmp_path)

    (report,) = tmp_path.iterdir()
    assert set(pd.read_csv(report)["column"]) == {"amt", "card_id"}


@pytest.mark.unit
def test_validate_failure_reports_row_and_value(clean: pd.DataFrame, tmp_path: Path) -> None:
    with pytest.raises(DataValidationError):
        validate(set_value("amt", -5.0)(clean), tmp_path)

    (report,) = tmp_path.iterdir()
    case = pd.read_csv(report).iloc[0]
    assert (case["index"], float(case["failure_case"])) == (ROW, -5.0)


@pytest.mark.unit
def test_validate_repeated_failure_keeps_earlier_report(
    clean: pd.DataFrame, tmp_path: Path
) -> None:
    corrupted = set_value("amt", -5.0)(clean)

    for _ in range(2):
        with pytest.raises(DataValidationError):
            validate(corrupted, tmp_path)

    name = clean["ts"].max().strftime("%Y%m%dT%H%M%SZ")
    assert {path.name for path in tmp_path.iterdir()} == {f"{name}.csv", f"{name}-2.csv"}


@pytest.mark.unit
def test_validate_without_event_times_uses_fallback_name(
    clean: pd.DataFrame, tmp_path: Path
) -> None:
    with pytest.raises(DataValidationError):
        validate(clean.drop(columns="ts"), tmp_path)

    assert [path.name for path in tmp_path.iterdir()] == ["no-event-time.csv"]
