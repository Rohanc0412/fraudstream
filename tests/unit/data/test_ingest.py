"""Tests for the ingestion of the Sparkov CSV files."""

import re
from pathlib import Path

import pandas as pd
import pytest

from fraudstream.data.ingest import (
    compute_card_id,
    ingest,
    main,
    pseudonymize_transactions,
    read_transactions,
)
from fraudstream.exceptions import DataValidationError
from fraudstream.settings import Settings
from tests.fixtures.generate_sparkov_fixture import FIXTURE_PATH

SALT = "test-salt"
CARD_NUMBER = "9999000000000001"
# Whole tokens only: a hexadecimal hash can hold 13 digits in a row by chance.
CARD_NUMBER_TOKEN = re.compile(r"(?<![0-9A-Za-z])[0-9]{13,19}(?![0-9A-Za-z])")


@pytest.fixture(scope="module")
def source() -> pd.DataFrame:
    """The committed fixture as text, so no value changes on the way to the CSV files."""
    return pd.read_csv(FIXTURE_PATH, dtype=str)


@pytest.fixture(scope="module")
def csv_paths(source: pd.DataFrame, tmp_path_factory: pytest.TempPathFactory) -> list[Path]:
    """Two files shaped like the real ones: unnamed row number first, rows out of order."""
    folder = tmp_path_factory.mktemp("raw")
    shuffled = source.sample(frac=1, random_state=1)
    middle = len(shuffled) // 2
    paths = [folder / "fraudTrain.csv", folder / "fraudTest.csv"]
    for path, part in zip(paths, (shuffled[:middle], shuffled[middle:]), strict=True):
        part.reset_index(drop=True).to_csv(path)
    return paths


@pytest.fixture(scope="module")
def ingested(csv_paths: list[Path], tmp_path_factory: pytest.TempPathFactory) -> pd.DataFrame:
    """Contents of the Parquet file written from both CSV files."""
    out_path = tmp_path_factory.mktemp("processed") / "new_folder" / "transactions.parquet"
    ingest(csv_paths, out_path, SALT)
    return pd.read_parquet(out_path)


def create_transactions(**changes: list[str | None]) -> pd.DataFrame:
    """Create two valid rows, with some columns replaced."""
    columns: dict[str, list[str | None]] = {
        "trans_date_trans_time": ["2019-01-01 00:00:01", "2019-01-01 00:00:02"],
        "cc_num": [CARD_NUMBER, CARD_NUMBER],
        "first": ["Amy", "Amy"],
        "last": ["Lee", "Lee"],
        "street": ["1 Oak St", "1 Oak St"],
        "trans_num": ["a", "b"],
    }
    return pd.DataFrame(columns | changes)


@pytest.mark.unit
def test_ingest_two_files_keeps_every_transaction(
    source: pd.DataFrame, ingested: pd.DataFrame
) -> None:
    assert len(ingested) == len(source)
    assert ingested["trans_num"].is_unique
    assert set(ingested["trans_num"]) == set(source["trans_num"])


@pytest.mark.unit
def test_ingest_shuffled_rows_are_sorted_by_time(
    source: pd.DataFrame, ingested: pd.DataFrame
) -> None:
    expected = source.sort_values(["trans_date_trans_time", "trans_num"])

    assert ingested["ts"].is_monotonic_increasing
    assert list(ingested["trans_num"]) == list(expected["trans_num"])


@pytest.mark.unit
def test_ingest_ts_equals_source_time_in_utc(source: pd.DataFrame, ingested: pd.DataFrame) -> None:
    source_times = source.set_index("trans_num")["trans_date_trans_time"]

    written_times = ingested.set_index("trans_num")["ts"]

    assert str(written_times.dt.tz) == "UTC"
    texts = written_times.dt.strftime("%Y-%m-%d %H:%M:%S")
    assert texts.to_dict() == source_times.to_dict()


@pytest.mark.unit
def test_ingest_output_replaces_personal_columns(
    source: pd.DataFrame, ingested: pd.DataFrame
) -> None:
    removed = {"trans_date_trans_time", "cc_num", "first", "last", "street"}

    assert set(ingested.columns) == (set(source.columns) - removed) | {"ts", "card_id"}


@pytest.mark.unit
def test_card_number_token_matches_card_number_but_not_hash() -> None:
    assert CARD_NUMBER_TOKEN.search(f"card {CARD_NUMBER}.")
    assert not CARD_NUMBER_TOKEN.search(f"ab{CARD_NUMBER}")


@pytest.mark.unit
def test_ingest_output_has_no_card_numbers(source: pd.DataFrame, ingested: pd.DataFrame) -> None:
    source_card_numbers = re.compile("|".join(source["cc_num"].unique()))

    for name in ingested.columns:
        values = ingested[name].astype(str)
        assert not values.str.contains(CARD_NUMBER_TOKEN).any(), name
        assert not values.str.contains(source_card_numbers).any(), name


@pytest.mark.unit
def test_ingest_card_id_maps_one_to_one_to_card(
    source: pd.DataFrame, ingested: pd.DataFrame
) -> None:
    pairs = source[["trans_num", "cc_num"]].merge(ingested[["trans_num", "card_id"]])

    expected = pairs["cc_num"].map(lambda number: compute_card_id(number, SALT))

    assert (pairs["card_id"] == expected).all()
    assert pairs["card_id"].nunique() == pairs["cc_num"].nunique()


@pytest.mark.unit
def test_compute_card_id_known_input_matches_hmac_sha256() -> None:
    # Reference: printf 9999000000000001 | openssl dgst -sha256 -hmac test-salt
    expected = "acdee935dbca0ded3cae0e53dc4d51af239165b36017ab3f6601fe3238ef1001"

    assert compute_card_id(CARD_NUMBER, SALT) == expected


@pytest.mark.unit
def test_compute_card_id_other_salt_changes_result() -> None:
    assert compute_card_id(CARD_NUMBER, SALT) != compute_card_id(CARD_NUMBER, "other-salt")


@pytest.mark.unit
def test_read_transactions_long_decimal_is_read_exactly(tmp_path: Path) -> None:
    # A coordinate from the real files; the fixture has no decimals this long.
    path = tmp_path / "source.csv"
    create_transactions(lat=["31.570999999999998", "31.571"]).to_csv(path, index=False)

    transactions = read_transactions(path)

    assert transactions["lat"].tolist() == [31.570999999999998, 31.571]


@pytest.mark.unit
def test_ingest_missing_column_raises(tmp_path: Path) -> None:
    path = tmp_path / "incomplete.csv"
    create_transactions().drop(columns="cc_num").to_csv(path)

    with pytest.raises(DataValidationError, match="lacks columns: cc_num"):
        ingest([path], tmp_path / "out.parquet", SALT)


@pytest.mark.unit
@pytest.mark.parametrize("card_number", ["9.999e+15", None])
def test_pseudonymize_transactions_invalid_card_number_raises(card_number: str | None) -> None:
    transactions = create_transactions(cc_num=[CARD_NUMBER, card_number])

    with pytest.raises(DataValidationError, match="1 rows have a cc_num"):
        pseudonymize_transactions(transactions, SALT)


@pytest.mark.unit
@pytest.mark.parametrize("trans_num", ["a", None])
def test_pseudonymize_transactions_invalid_trans_num_raises(trans_num: str | None) -> None:
    transactions = create_transactions(trans_num=["a", trans_num])

    with pytest.raises(DataValidationError, match="trans_num has missing or repeated"):
        pseudonymize_transactions(transactions, SALT)


@pytest.mark.unit
@pytest.mark.parametrize("time", ["01/02/2019 00:00", None])
def test_pseudonymize_transactions_invalid_time_raises(time: str | None) -> None:
    transactions = create_transactions(trans_date_trans_time=["2019-01-01 00:00:01", time])

    with pytest.raises(DataValidationError, match="trans_date_trans_time has missing"):
        pseudonymize_transactions(transactions, SALT)


@pytest.mark.unit
def test_main_with_paths_uses_salt_from_settings(
    tmp_path: Path, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    input_path, output_path = tmp_path / "in.csv", tmp_path / "out.parquet"
    create_transactions().to_csv(input_path)
    monkeypatch.setattr("fraudstream.data.ingest.Settings", lambda: settings)

    main(["--input", str(input_path), "--output", str(output_path)])

    expected = compute_card_id(CARD_NUMBER, settings.card_id_salt.get_secret_value())
    assert list(pd.read_parquet(output_path)["card_id"]) == [expected, expected]
