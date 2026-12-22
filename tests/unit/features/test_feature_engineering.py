"""Tests for the features of a single transaction."""

import pandas as pd
import pytest

from fraudstream.data.schemas import load_categories
from fraudstream.features.feature_engineering import compute_haversine_km, compute_raw_features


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
