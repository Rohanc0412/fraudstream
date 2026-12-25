"""Tests for the drift injectors on the replay split of the fixture."""

import json
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml
from pydantic import ValidationError

from fraudstream.data.event_models import TransactionEvent
from fraudstream.data.schemas import validate
from fraudstream.data.time_split import split_by_time
from fraudstream.exceptions import ConfigurationError, DataValidationError
from fraudstream.monitoring.metrics import MONITORING_CONFIG_PATH
from fraudstream.simulation.drift_injectors import (
    INJECTOR_NAMES,
    MALFORMED,
    TACTIC_SHIFT,
    VOLUME_SPIKE,
    MessageCorrupter,
    corrupt_message,
    find_low_fraud_categories,
    inject_rows,
    load_injection_config,
)
from fraudstream.streaming.transaction_replayer import build_events

pytestmark = pytest.mark.unit

START = date(2019, 2, 24)
START_TIME = pd.Timestamp(START, tz="UTC")
CONFIG = load_injection_config()
ROW_INJECTORS = [TACTIC_SHIFT, VOLUME_SPIKE]


@pytest.fixture(scope="module")
def splits(clean: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """The splits of the fixture; tests must not modify them."""
    return split_by_time(clean, "fixture")


@pytest.fixture(scope="module")
def replay(splits: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """Ten days of transactions, four of them before START, with fraud on both sides."""
    replay = splits["replay"]
    assert replay.groupby(replay["ts"] < START_TIME)["is_fraud"].sum().min() > 0
    return replay


@pytest.fixture(scope="module")
def injected(splits: dict[str, pd.DataFrame], replay: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """The replay split after each injector that changes rows."""
    return {
        name: inject_rows(name, replay, splits["train"], START, CONFIG) for name in ROW_INJECTORS
    }


def serialize(name: str, rows: pd.DataFrame) -> list[str]:
    """Write rows as the replayer does with an injector."""
    write = (
        MessageCorrupter(START, CONFIG) if name == MALFORMED else TransactionEvent.model_dump_json
    )
    return [write(event) for event in build_events(rows)]


def find_changed(before: pd.DataFrame, after: pd.DataFrame) -> pd.Series:
    """Mark the transactions that differ, in the order of before."""
    aligned = after.set_index("trans_num").loc[before["trans_num"]]
    return (aligned != before.set_index("trans_num")).any(axis=1)


@pytest.mark.parametrize("name", INJECTOR_NAMES)
def test_injector_messages_before_start_are_byte_identical(
    name: str, replay: pd.DataFrame, injected: dict[str, pd.DataFrame]
) -> None:
    count = int((replay["ts"] < START_TIME).sum())

    messages = serialize(name, injected.get(name, replay))

    originals = [event.model_dump_json() for event in build_events(replay)]
    assert count > 0
    assert messages[:count] == originals[:count]
    assert messages[count:] != originals[count:]


@pytest.mark.parametrize("name", ROW_INJECTORS)
def test_inject_rows_before_start_keeps_labels_and_index(
    name: str, replay: pd.DataFrame, injected: dict[str, pd.DataFrame]
) -> None:
    result = injected[name]

    pd.testing.assert_frame_equal(
        result[result["ts"] < START_TIME], replay[replay["ts"] < START_TIME]
    )


@pytest.mark.parametrize("name", ROW_INJECTORS)
def test_inject_rows_result_is_valid_and_has_every_transaction(
    name: str, replay: pd.DataFrame, injected: dict[str, pd.DataFrame], tmp_path: Path
) -> None:
    result = injected[name]

    validate(result, tmp_path)
    assert sorted(result["trans_num"]) == sorted(replay["trans_num"])
    pd.testing.assert_series_equal(result.dtypes, replay.dtypes)


@pytest.mark.parametrize("name", ROW_INJECTORS)
def test_inject_rows_moved_rows_keep_day_and_unix_time_distance(
    name: str, replay: pd.DataFrame, injected: dict[str, pd.DataFrame]
) -> None:
    before = replay.set_index("trans_num")
    after = injected[name].set_index("trans_num").loc[before.index]

    moved_seconds = (after["ts"] - before["ts"]).dt.total_seconds()
    assert (moved_seconds != 0).any()
    assert (after["unix_time"] - before["unix_time"] == moved_seconds).all()
    assert (after["ts"].dt.date == before["ts"].dt.date).all()


@pytest.mark.parametrize("name", ROW_INJECTORS)
def test_inject_rows_same_seed_gives_same_rows(
    name: str,
    splits: dict[str, pd.DataFrame],
    replay: pd.DataFrame,
    injected: dict[str, pd.DataFrame],
) -> None:
    again = inject_rows(name, replay, splits["train"], START, CONFIG)

    pd.testing.assert_frame_equal(again, injected[name])


def test_inject_rows_tactic_shift_changes_exactly_the_fraud_from_start_on(
    replay: pd.DataFrame, injected: dict[str, pd.DataFrame]
) -> None:
    is_changed = find_changed(replay, injected[TACTIC_SHIFT])

    is_expected = (replay["is_fraud"] == 1) & (replay["ts"] >= START_TIME)
    assert is_changed.tolist() == is_expected.tolist()


def test_inject_rows_tactic_shift_sets_category_hour_and_amount(
    splits: dict[str, pd.DataFrame], replay: pd.DataFrame, injected: dict[str, pd.DataFrame]
) -> None:
    fraud = replay[(replay["is_fraud"] == 1) & (replay["ts"] >= START_TIME)].set_index("trans_num")

    shifted = injected[TACTIC_SHIFT].set_index("trans_num").loc[fraud.index]

    assert set(shifted["category"]) <= set(find_low_fraud_categories(splits["train"], 3))
    assert shifted["ts"].dt.hour.between(10, 15).all()
    assert shifted["amt"].tolist() == pytest.approx((fraud["amt"] * 0.3).tolist(), abs=0.0051)
    assert (shifted["is_fraud"] == 1).all()


def test_inject_rows_tactic_shift_smallest_amount_stays_valid(
    splits: dict[str, pd.DataFrame], replay: pd.DataFrame
) -> None:
    cheap = replay.assign(amt=0.01)

    result = inject_rows(TACTIC_SHIFT, cheap, splits["train"], START, CONFIG)

    assert (result["amt"] == 0.01).all()


def test_inject_rows_volume_spike_doubles_fraud_rate(
    replay: pd.DataFrame, injected: dict[str, pd.DataFrame]
) -> None:
    result = injected[VOLUME_SPIKE]

    before = replay.loc[replay["ts"] >= START_TIME, "is_fraud"].mean()
    after = result.loc[result["ts"] >= START_TIME, "is_fraud"].mean()
    assert after / before == pytest.approx(2, rel=0.2)


def test_inject_rows_volume_spike_converts_only_legitimate_rows_of_defrauded_cards(
    replay: pd.DataFrame, injected: dict[str, pd.DataFrame]
) -> None:
    result = injected[VOLUME_SPIKE].set_index("trans_num")
    fraud = replay[(replay["is_fraud"] == 1) & (replay["ts"] >= START_TIME)]

    changed = replay[find_changed(replay, injected[VOLUME_SPIKE]).to_numpy()]

    assert (changed["is_fraud"] == 0).all()
    assert (changed["ts"] >= START_TIME).all()
    assert set(changed["card_id"]) <= set(fraud["card_id"])
    converted = result.loc[changed["trans_num"]]
    assert (converted["is_fraud"] == 1).all()
    copied = ["category", "merchant", "amt"]
    assert set(converted[copied].itertuples(index=False, name=None)) <= set(
        fraud[copied].itertuples(index=False, name=None)
    )
    assert set(converted["ts"].dt.time) <= set(fraud["ts"].dt.time)


def test_inject_rows_volume_spike_too_few_legitimate_rows_raises(
    splits: dict[str, pd.DataFrame], replay: pd.DataFrame
) -> None:
    config = CONFIG._replace(spike_fraud_factor=1_000)

    with pytest.raises(DataValidationError, match="legitimate rows"):
        inject_rows(VOLUME_SPIKE, replay, splits["train"], START, config)


def test_inject_rows_without_fraud_from_start_raises(
    splits: dict[str, pd.DataFrame], replay: pd.DataFrame
) -> None:
    with pytest.raises(DataValidationError, match="no fraud from 2030-01-01"):
        inject_rows(TACTIC_SHIFT, replay, splits["train"], date(2030, 1, 1), CONFIG)


def test_inject_rows_malformed_raises(
    splits: dict[str, pd.DataFrame], replay: pd.DataFrame
) -> None:
    with pytest.raises(ValueError, match="does not change rows"):
        inject_rows(MALFORMED, replay, splits["train"], START, CONFIG)


def test_find_low_fraud_categories_orders_by_rate_then_name() -> None:
    transactions = pd.DataFrame(
        {
            "category": ["travel", "travel", "home", "home", "misc_net", "food_dining"],
            "is_fraud": [0, 1, 0, 0, 1, 0],
        }
    )

    assert find_low_fraud_categories(transactions, 3) == ["food_dining", "home", "travel"]


def test_message_corrupter_share_is_within_one_point_of_config(replay: pd.DataFrame) -> None:
    corrupter = MessageCorrupter(START, CONFIG)
    events = [event for event in build_events(replay) if event.ts >= START_TIME]

    messages = [corrupter(event) for event in events]

    broken_count = sum(
        message != event.model_dump_json() for message, event in zip(messages, events, strict=True)
    )
    assert broken_count == corrupter.corrupted_count
    assert broken_count / len(events) == pytest.approx(CONFIG.malformed_share, abs=0.01)


def test_corrupt_message_is_always_invalid_in_each_of_three_ways(replay: pd.DataFrame) -> None:
    message = next(build_events(replay)).model_dump_json()
    rng = np.random.default_rng(1)
    problems = set()

    for _ in range(300):
        corrupted = corrupt_message(message, rng)
        with pytest.raises(ValidationError) as error:
            TransactionEvent.model_validate_json(corrupted)
        problems.add(error.value.errors()[0]["type"])

    assert {"missing", "json_invalid", "float_type", "string_type", "int_type"} <= problems


def test_corrupt_message_keeps_the_other_fields(replay: pd.DataFrame) -> None:
    message = next(build_events(replay)).model_dump_json()
    rng = np.random.default_rng(1)
    bodies = [
        text for text in (corrupt_message(message, rng) for _ in range(50)) if text[-1] == "}"
    ]

    original = json.loads(message)
    for body in map(json.loads, bodies):
        assert sum(body.get(field) != value for field, value in original.items()) == 1


@pytest.mark.parametrize(
    "change",
    [
        {"shift_category_count": 0},
        {"shift_start_hour": 16},
        {"shift_end_hour": 25},
        {"shift_amount_factor": 0},
        {"spike_fraud_factor": 1},
        {"malformed_share": 1.1},
    ],
)
def test_load_injection_config_value_outside_range_raises(
    change: dict[str, float], tmp_path: Path
) -> None:
    content = yaml.safe_load(MONITORING_CONFIG_PATH.read_text(encoding="utf-8"))
    path = tmp_path / "monitoring.yaml"
    path.write_text(
        yaml.safe_dump({"drift_injection": content["drift_injection"] | change}), encoding="utf-8"
    )

    with pytest.raises(ConfigurationError, match="drift_injection"):
        load_injection_config(path)
