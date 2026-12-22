"""Tests for the batch feature builder, above all that no feature sees the future."""

from functools import partial
from pathlib import Path
from unittest.mock import Mock

import pandas as pd
import pytest

from fraudstream.data.schemas import validate
from fraudstream.data.time_split import load_split_starts
from fraudstream.exceptions import ConfigurationError, DataValidationError
from fraudstream.features import batch_feature_builder
from fraudstream.features.batch_feature_builder import (
    build_features,
    compute_cache_key,
    compute_feature_table,
    main,
)
from fraudstream.features.feature_engineering import FEATURE_NAMES, compute_features
from fraudstream.features.state_store import InMemoryStore, process

SAMPLE_SIZE = 100


@pytest.fixture(scope="module")
def table(clean: pd.DataFrame) -> pd.DataFrame:
    """Feature table of the whole fixture; tests must not modify it."""
    return compute_feature_table(clean)


@pytest.fixture
def input_path(clean: pd.DataFrame, tmp_path: Path) -> Path:
    """A small ingested Parquet file."""
    path = tmp_path / "transactions.parquet"
    clean.head(50).to_parquet(path, index=False)
    return path


@pytest.mark.unit
def test_compute_feature_table_random_rows_equal_recomputation_from_prior_rows(
    clean: pd.DataFrame, table: pd.DataFrame
) -> None:
    sample = clean.sample(SAMPLE_SIZE, random_state=10).to_dict("records")
    built = table.set_index("trans_num")[list(FEATURE_NAMES)].to_dict("index")

    assert len(sample) == SAMPLE_SIZE
    for row in sample:
        is_same_time_and_prior = (clean["ts"] == row["ts"]) & (
            clean["trans_num"] < row["trans_num"]
        )
        is_prior = (clean["ts"] < row["ts"]) | is_same_time_and_prior
        # Only this card's rows, so a mix-up between cards in the built table shows up too.
        prior = clean[is_prior & (clean["card_id"] == row["card_id"])]
        store = InMemoryStore()
        for event in prior.to_dict("records"):
            process(event, store)

        # Not process: if it counted the row itself, both sides would share the mistake.
        expected = compute_features(row, store.get(row["card_id"]))

        assert built[row["trans_num"]] == expected, row["trans_num"]


@pytest.mark.unit
def test_compute_feature_table_future_rows_leave_earlier_rows_unchanged(
    clean: pd.DataFrame, table: pd.DataFrame
) -> None:
    cutoff = clean["ts"].iloc[len(clean) // 2]
    card_id = clean["card_id"].mode()[0]
    future = clean[clean["card_id"] == card_id].head(20).copy()
    future["ts"] = cutoff + pd.to_timedelta(range(1, len(future) + 1), unit="s").as_unit("us")
    future["trans_num"] = [f"future-{number}" for number in range(len(future))]
    future["amt"] = 40_000.0

    # The fake rows come last in the input but belong in the middle of the event times.
    extended = compute_feature_table(pd.concat([clean, future], ignore_index=True))

    pd.testing.assert_frame_equal(
        extended[extended["ts"] <= cutoff], table[table["ts"] <= cutoff], check_exact=True
    )
    # Without an effect on later rows, the comparison above would prove nothing.
    is_later = (table["ts"] > cutoff) & (table["card_id"] == card_id)
    later_ids = table.loc[is_later, "trans_num"]
    highest_amounts = extended.set_index("trans_num").loc[later_ids, "max_amt_7d"]
    assert highest_amounts.max() == 40_000.0


@pytest.mark.unit
def test_compute_feature_table_keeps_every_row_with_its_label(
    clean: pd.DataFrame, table: pd.DataFrame
) -> None:
    kept_columns = ["trans_num", "ts", "card_id", "is_fraud"]

    assert len(table) == len(clean)
    pd.testing.assert_frame_equal(table[kept_columns], clean[kept_columns])


@pytest.mark.unit
def test_compute_feature_table_shuffled_rows_give_same_table(
    clean: pd.DataFrame, table: pd.DataFrame
) -> None:
    shuffled = clean.sample(frac=1, random_state=1)

    pd.testing.assert_frame_equal(compute_feature_table(shuffled), table, check_exact=True)


@pytest.mark.unit
def test_main_writes_table_with_expected_columns_and_values(
    clean: pd.DataFrame, input_path: Path, tmp_path: Path
) -> None:
    output_dir = tmp_path / "new" / "features"

    main(["--input", str(input_path), "--output-dir", str(output_dir), "--profile", "fixture"])

    # Exactly one file, so no partial one is left either.
    (output_path,) = output_dir.iterdir()
    assert output_path.name == f"{compute_cache_key(input_path, 'fixture')}.parquet"
    written = pd.read_parquet(output_path)
    assert list(written) == ["trans_num", "ts", "card_id", *FEATURE_NAMES, "is_fraud"]
    pd.testing.assert_frame_equal(written, compute_feature_table(clean.head(50)), check_exact=True)


@pytest.mark.unit
def test_build_features_same_input_reuses_table(
    input_path: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first_path = build_features(input_path, tmp_path / "features", "fixture")
    compute = Mock()
    monkeypatch.setattr(batch_feature_builder, "compute_feature_table", compute)

    second_path = build_features(input_path, tmp_path / "features", "fixture")

    assert second_path == first_path
    compute.assert_not_called()


@pytest.mark.unit
def test_build_features_interrupted_write_is_not_cached(
    input_path: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def write_partly(_table: pd.DataFrame, path: Path, **_options: object) -> None:
        path.write_bytes(b"incomplete")
        raise OSError("disk full")

    with monkeypatch.context() as patch:
        patch.setattr(pd.DataFrame, "to_parquet", write_partly)
        with pytest.raises(OSError, match="disk full"):
            build_features(input_path, tmp_path / "features", "fixture")

    output_path = build_features(input_path, tmp_path / "features", "fixture")

    assert len(pd.read_parquet(output_path)) == 50


@pytest.mark.unit
def test_build_features_invalid_rows_raise(
    clean: pd.DataFrame, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "invalid.parquet"
    clean.head(5).assign(category="unknown").to_parquet(path, index=False)
    # The default folder for reports is in the repository.
    monkeypatch.setattr(
        batch_feature_builder, "validate", partial(validate, report_dir=tmp_path / "reports")
    )

    with pytest.raises(DataValidationError, match="category isin"):
        build_features(path, tmp_path / "features", "fixture")


@pytest.mark.unit
def test_compute_cache_key_depends_on_contents_and_profile_only(
    clean: pd.DataFrame, input_path: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = compute_cache_key(input_path, "fixture")
    copy_path, other_path = tmp_path / "copy.parquet", tmp_path / "other.parquet"
    copy_path.write_bytes(input_path.read_bytes())
    clean.head(49).to_parquet(other_path, index=False)

    assert compute_cache_key(copy_path, "fixture") == key
    assert compute_cache_key(other_path, "fixture") != key
    assert compute_cache_key(input_path, "sparkov") != key
    moved_starts = load_split_starts("fixture") | {"replay": pd.Timestamp("2019-02-21", tz="UTC")}
    monkeypatch.setattr(batch_feature_builder, "load_split_starts", lambda _: moved_starts)
    assert compute_cache_key(input_path, "fixture") != key


@pytest.mark.unit
def test_compute_cache_key_unknown_profile_raises(input_path: Path) -> None:
    with pytest.raises(ConfigurationError, match="no profile 'missing'"):
        compute_cache_key(input_path, "missing")
