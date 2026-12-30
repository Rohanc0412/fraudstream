"""Tests for the features of a transaction, with and without card history."""

import json
from collections import deque
from copy import deepcopy
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

import pandas as pd
import pytest

from fraudstream.data.schemas import load_categories
from fraudstream.exceptions import DataValidationError
from fraudstream.features.feature_engineering import (
    FEATURE_NAMES,
    CardState,
    compute_card_average,
    compute_features,
    compute_haversine_km,
    compute_raw_features,
    has_prior_events,
    select_model_inputs,
    update_state,
)

NOW = datetime(2020, 3, 9, 23, 59, 59, tzinfo=UTC)
HOUR = 3600
DAY = 24 * HOUR
WEEK = 7 * DAY


def create_event(seconds_ago: float = 0, **changes: object) -> dict[str, object]:
    """Create one transaction as the stream passes it, a number of seconds before NOW."""
    values = {
        "ts": NOW - timedelta(seconds=seconds_ago),
        "amt": 12.5,
        "category": "travel",
        "lat": 0.0,
        "long": 0.0,
        "merch_lat": 0.0,
        "merch_long": 1.0,
    }
    return values | changes


def create_state(*events: tuple[float, float]) -> CardState:
    """Create the state after transactions given as seconds before NOW and amount."""
    state = CardState()
    for seconds_ago, amt in events:
        state = update_state(create_event(seconds_ago, amt=amt), state)
    return state


def create_transaction(**changes: object) -> pd.DataFrame:
    """Create a one-row table with the columns the features read."""
    values = {
        "ts": pd.Timestamp("2020-03-09T23:59:59", tz="UTC"),
        "amt": 12.5,
        "category": "travel",
        "lat": 0.0,
        "long": 0.0,
        "merch_lat": 0.0,
        "merch_long": 1.0,
        "city_pop": 1788,
        "dob": "1990-03-09",
    }
    return pd.DataFrame([values | changes])


@pytest.mark.unit
def test_compute_raw_features_returns_expected_values() -> None:
    features = compute_raw_features(create_transaction()).iloc[0]

    assert features["amt"] == 12.5
    assert features["category"] == "travel"
    assert features["hour"] == 23
    assert features["age"] == pytest.approx(30, abs=0.01)
    assert features["city_pop"] == 1788
    assert features["merchant_distance_km"] == pytest.approx(111.195, abs=0.001)


@pytest.mark.unit
def test_compute_raw_features_one_row_equals_same_row_of_table(clean: pd.DataFrame) -> None:
    table = clean.head(500)

    single_rows = [compute_raw_features(table.iloc[[row]]) for row in (0, 250, 499)]

    expected = compute_raw_features(table).iloc[[0, 250, 499]]
    pd.testing.assert_frame_equal(pd.concat(single_rows), expected)


@pytest.mark.unit
def test_compute_raw_features_category_always_has_every_level() -> None:
    features = compute_raw_features(create_transaction())

    assert list(features["category"].cat.categories) == load_categories()


@pytest.mark.unit
def test_select_model_inputs_drops_other_columns_and_fixes_category_levels() -> None:
    features = compute_features(create_event(category="travel"), CardState())
    table = pd.DataFrame([{"is_fraud": 1, "card_id": "a", **dict(reversed(features.items()))}])

    inputs = select_model_inputs(table)

    assert list(inputs) == list(FEATURE_NAMES)
    assert list(inputs["category"].cat.categories) == load_categories()
    assert inputs["category"].iloc[0] == "travel"


@pytest.mark.unit
def test_select_model_inputs_reads_no_file(monkeypatch: pytest.MonkeyPatch) -> None:
    table = pd.DataFrame([compute_features(create_event(), CardState())])
    # The scorer calls it for every transaction.
    monkeypatch.setattr(Path, "read_text", Mock(side_effect=AssertionError("read a file")))

    assert len(select_model_inputs(table)) == 1


@pytest.mark.unit
@pytest.mark.parametrize(
    ("start", "end", "expected_km"),
    [
        pytest.param((42.65, -73.76), (42.65, -73.76), 0, id="same-point"),
        pytest.param((40.7128, -74.0060), (51.5074, -0.1278), 5570.2, id="new-york-london"),
        pytest.param((0, 179.5), (0, -179.5), 111.195, id="across-date-line"),
        pytest.param((90, 0), (-90, 0), 20015.1, id="pole-to-pole"),
    ],
)
def test_compute_haversine_km_known_points_returns_distance(
    start: tuple[float, float], end: tuple[float, float], expected_km: float
) -> None:
    coordinates = [pd.Series([float(value)]) for value in (*start, *end)]

    assert compute_haversine_km(*coordinates).iloc[0] == pytest.approx(expected_km, abs=0.1)


@pytest.mark.unit
def test_compute_haversine_km_single_values_equal_column() -> None:
    points = (40.7128, -74.0060, 51.5074, -0.1278)

    distance = compute_haversine_km(*points)

    column = compute_haversine_km(*(pd.Series([value]) for value in points))
    assert distance == pytest.approx(column.iloc[0], rel=1e-12)


@pytest.mark.unit
def test_compute_features_first_transaction_returns_defaults() -> None:
    features = compute_features(create_event(), CardState())

    assert features == {
        **{f"cnt_{window}": 0 for window in ("1h", "24h", "7d")},
        **{f"sum_amt_{window}": 0 for window in ("1h", "24h", "7d")},
        **{f"max_amt_{window}": 0 for window in ("1h", "24h", "7d")},
        "secs_since_last": -1,
        "amt_to_card_avg": 1,
        "dist_km": pytest.approx(111.195, abs=0.001),
        "hour": 23,
        "category": "travel",
        "amt": 12.5,
    }


@pytest.mark.unit
def test_compute_features_with_history_returns_window_statistics() -> None:
    state = create_state((3 * DAY, 60.0), (2 * HOUR, 10.0), (120, 20.0), (60, 10.0))

    features = compute_features(create_event(amt=50.0), state)

    assert [features[f"cnt_{window}"] for window in ("1h", "24h", "7d")] == [2, 3, 4]
    assert [features[f"sum_amt_{window}"] for window in ("1h", "24h", "7d")] == [30, 40, 100]
    assert [features[f"max_amt_{window}"] for window in ("1h", "24h", "7d")] == [20, 20, 60]
    assert features["secs_since_last"] == 60
    assert features["amt_to_card_avg"] == 2


@pytest.mark.unit
def test_compute_features_keys_follow_feature_names() -> None:
    assert tuple(compute_features(create_event(), CardState())) == FEATURE_NAMES


@pytest.mark.unit
def test_compute_features_leaves_inputs_unchanged() -> None:
    # The first event is outside every window, so an eviction here would show.
    state = CardState(
        deque([(NOW.timestamp() - WEEK - 1, 5.0)]), NOW.timestamp() - WEEK - 1, 1, 5.0
    )
    event = create_event()
    state_before, event_before = deepcopy(state), deepcopy(event)

    compute_features(event, state)

    assert state == state_before
    assert event == event_before


@pytest.mark.unit
@pytest.mark.parametrize(("window", "seconds"), [("1h", HOUR), ("24h", DAY), ("7d", WEEK)])
def test_compute_features_window_includes_only_its_exact_start(window: str, seconds: int) -> None:
    at_start = compute_features(create_event(), create_state((seconds, 1.0)))
    before_start = compute_features(create_event(), create_state((seconds + 1, 1.0)))

    assert at_start[f"cnt_{window}"] == 1
    assert before_start[f"cnt_{window}"] == 0


@pytest.mark.unit
def test_compute_features_prior_event_in_same_second_is_counted() -> None:
    features = compute_features(create_event(), create_state((0, 1.0)))

    assert features["cnt_1h"] == 1
    assert features["secs_since_last"] == 0


@pytest.mark.unit
def test_compute_features_average_includes_evicted_events() -> None:
    state = create_state((30 * DAY, 30.0), (HOUR, 10.0))

    features = compute_features(create_event(amt=40.0), state)

    assert features["cnt_7d"] == 1
    assert features["amt_to_card_avg"] == 2


@pytest.mark.unit
def test_compute_features_hour_is_utc_for_other_timezone() -> None:
    local_time = NOW.astimezone(timezone(timedelta(hours=5, minutes=30)))

    assert compute_features(create_event(ts=local_time), CardState())["hour"] == 23


@pytest.mark.unit
def test_compute_features_ts_without_timezone_raises() -> None:
    with pytest.raises(DataValidationError, match="timezone"):
        compute_features(create_event(ts=NOW.replace(tzinfo=None)), CardState())


@pytest.mark.unit
def test_compute_features_fixture_card_matches_search_of_all_prior_rows(
    clean: pd.DataFrame,
) -> None:
    card = clean[clean["card_id"] == clean["card_id"].mode()[0]].head(300)
    state = CardState()

    for position, event in enumerate(card.to_dict("records")):
        features = compute_features(event, state)
        state = update_state(event, state)

        prior = card.iloc[:position]
        for window, seconds in (("1h", HOUR), ("24h", DAY), ("7d", WEEK)):
            amounts = prior.loc[prior["ts"] >= event["ts"] - pd.Timedelta(seconds=seconds), "amt"]
            assert features[f"cnt_{window}"] == len(amounts)
            assert features[f"sum_amt_{window}"] == pytest.approx(amounts.sum())


@pytest.mark.unit
def test_compute_card_average_recovers_mean_of_earlier_amounts() -> None:
    state = create_state((HOUR, 10.0), (60, 30.0))

    features = compute_features(create_event(amt=5.0), state)

    assert compute_card_average(features) == pytest.approx(20.0)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("name", "expected"),
    [("sum_amt_1h", False), ("max_amt_24h", True), ("cnt_7d", True), ("secs_since_last", True)],
)
def test_has_prior_events_checks_the_window_of_the_feature(name: str, expected: bool) -> None:
    features = compute_features(create_event(), create_state((2 * HOUR, 10.0)))

    assert has_prior_events(name, features) is expected


@pytest.mark.unit
@pytest.mark.parametrize("name", ["cnt_7d", "secs_since_last", "amt_to_card_avg"])
def test_has_prior_events_new_card_is_false(name: str) -> None:
    assert not has_prior_events(name, compute_features(create_event(), CardState()))


@pytest.mark.unit
def test_update_state_appends_event_and_updates_counters() -> None:
    state = update_state(create_event(amt=20.0), create_state((60, 10.0)))

    now = NOW.timestamp()
    assert state == CardState(deque([(now - 60, 10.0), (now, 20.0)]), now, 2, 30.0)


@pytest.mark.unit
def test_update_state_evicts_only_events_older_than_seven_days() -> None:
    state = create_state((WEEK + 2, 1.0), (WEEK + 1, 2.0), (WEEK, 3.0), (0, 4.0))

    assert [amt for _, amt in state.events] == [3.0, 4.0]
    assert state.n_total == 4


@pytest.mark.unit
def test_update_state_leaves_given_state_unchanged() -> None:
    state = create_state((WEEK + 1, 1.0))
    before = deepcopy(state)

    update_state(create_event(), state)

    assert state == before


@pytest.mark.unit
@pytest.mark.parametrize(
    "state",
    [
        pytest.param(CardState(), id="empty"),
        pytest.param(create_state((0.123457, 0.1), (0, 0.2)), id="fractions"),
    ],
)
def test_card_state_round_trip_through_json_returns_equal_state(state: CardState) -> None:
    restored = CardState.from_dict(json.loads(json.dumps(state.to_dict())))

    assert restored == state
