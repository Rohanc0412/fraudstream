"""Tests for the time-based splits."""

from itertools import pairwise
from pathlib import Path

import pandas as pd
import pytest

from fraudstream.data.time_split import SPLIT_NAMES, load_split_starts, split_by_time
from fraudstream.exceptions import ConfigurationError, DataValidationError


@pytest.fixture(scope="module")
def splits(clean: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """The fixture divided with its own profile; tests must not modify it."""
    return split_by_time(clean, "fixture")


def create_events(*times: str) -> pd.DataFrame:
    """Create a table that holds only event times."""
    return pd.DataFrame({"ts": pd.to_datetime(list(times), utc=True, format="ISO8601")})


@pytest.mark.unit
def test_split_by_time_fixture_periods_do_not_overlap(splits: dict[str, pd.DataFrame]) -> None:
    assert tuple(splits) == SPLIT_NAMES
    for earlier, later in pairwise(splits.values()):
        assert earlier["ts"].max() < later["ts"].min()


@pytest.mark.unit
def test_split_by_time_fixture_has_each_trans_num_in_one_split(
    splits: dict[str, pd.DataFrame],
) -> None:
    trans_nums = pd.concat([split["trans_num"].drop_duplicates() for split in splits.values()])

    assert trans_nums.is_unique


@pytest.mark.unit
def test_split_by_time_fixture_union_equals_input(
    clean: pd.DataFrame, splits: dict[str, pd.DataFrame]
) -> None:
    pd.testing.assert_frame_equal(pd.concat(splits.values()), clean)


@pytest.mark.unit
@pytest.mark.parametrize("name", ["train", "val", "holdout"])
def test_split_by_time_fixture_split_contains_fraud(
    splits: dict[str, pd.DataFrame], name: str
) -> None:
    assert splits[name]["is_fraud"].sum() >= 1


@pytest.mark.unit
def test_split_by_time_sparkov_boundaries_are_first_instants_of_splits() -> None:
    events = create_events(
        "2019-01-01T00:00:00",
        "2019-12-31T23:59:59.999999",
        "2020-01-01T00:00:00",
        "2020-03-31T23:59:59.999999",
        "2020-04-01T00:00:00",
        "2020-06-30T23:59:59.999999",
        "2020-07-01T00:00:00",
        "2020-12-31T23:59:59.999999",
    )

    splits = split_by_time(events, "sparkov")

    rows = {name: list(split.index) for name, split in splits.items()}
    assert rows == {"train": [0, 1], "val": [2, 3], "holdout": [4, 5], "replay": [6, 7]}


@pytest.mark.unit
def test_split_by_time_unusable_times_raises_with_count(clean: pd.DataFrame) -> None:
    unusable = create_events("2018-12-31T23:59:59").reindex([0, 1])

    with pytest.raises(DataValidationError, match="2 rows"):
        split_by_time(pd.concat([unusable, clean]), "fixture")


@pytest.mark.unit
def test_split_by_time_profile_for_other_data_raises(clean: pd.DataFrame) -> None:
    with pytest.raises(DataValidationError, match="empty: val, holdout, replay"):
        split_by_time(clean, "sparkov")


@pytest.mark.unit
def test_load_split_starts_unknown_profile_raises() -> None:
    with pytest.raises(ConfigurationError, match="no profile 'absent'"):
        load_split_starts("absent")


@pytest.mark.unit
@pytest.mark.parametrize(
    "boundaries",
    [
        pytest.param(
            "{train: 2019-01-01, val: 2019-03-01, holdout: 2019-02-01, replay: 2019-04-01}",
            id="out-of-order",
        ),
        pytest.param(
            "{train: 2019-01-01, val: 2019-02-01, holdout: 2019-02-01, replay: 2019-04-01}",
            id="zero-length",
        ),
        pytest.param("{train: 2019-01-01, val: 2019-02-01, replay: 2019-04-01}", id="missing-name"),
    ],
)
def test_load_split_starts_invalid_boundaries_raises(tmp_path: Path, boundaries: str) -> None:
    path = tmp_path / "split.yaml"
    path.write_text(f"profiles:\n  broken: {boundaries}\n", encoding="utf-8")

    with pytest.raises(ConfigurationError, match="in time order"):
        load_split_starts("broken", path)
