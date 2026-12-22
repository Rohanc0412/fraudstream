"""Turn transactions into model inputs: the only home of feature logic.

Training and scoring both call this module, so a model sees the same inputs in both. It upholds the
event-time rule: every value comes from the transaction itself, and time means its ts, never now.
"""

import numpy as np
import pandas as pd

from fraudstream.data.schemas import load_categories

EARTH_RADIUS_KM = 6371.0088
DAYS_PER_YEAR = 365.25
DATE_FORMAT = "%Y-%m-%d"


def compute_haversine_km(
    from_lat: "pd.Series[float]",
    from_long: "pd.Series[float]",
    to_lat: "pd.Series[float]",
    to_long: "pd.Series[float]",
) -> "pd.Series[float]":
    """Compute great-circle distances between pairs of points.

    Args:
        from_lat: Latitudes of the first points in degrees.
        from_long: Longitudes of the first points in degrees.
        to_lat: Latitudes of the second points in degrees.
        to_long: Longitudes of the second points in degrees.

    Returns:
        Distances in kilometres on a sphere with the mean radius of the Earth.
    """
    from_phi, to_phi = np.radians(from_lat), np.radians(to_lat)
    half_lat = (to_phi - from_phi) / 2
    half_long = np.radians(to_long - from_long) / 2
    chord = np.sin(half_lat) ** 2 + np.cos(from_phi) * np.cos(to_phi) * np.sin(half_long) ** 2
    # Rounding can push opposite points just above 1, where arcsin is undefined.
    distances: pd.Series[float] = 2 * EARTH_RADIUS_KM * np.arcsin(np.sqrt(chord.clip(upper=1)))
    return distances


def compute_raw_features(transactions: pd.DataFrame) -> pd.DataFrame:
    """Compute the features that need no card history.

    Args:
        transactions: Rows that passed schemas.validate; not modified.

    Returns:
        One row per transaction with the same index and the columns amt, category, hour, age,
        city_pop and merchant_distance_km. The category column is categorical and always has
        every category in config/categories.yaml, whichever ones occur in the rows.
    """
    event_times = transactions["ts"]
    birth_dates = pd.to_datetime(transactions["dob"], format=DATE_FORMAT, utc=True)
    return pd.DataFrame(
        {
            "amt": transactions["amt"],
            "category": transactions["category"].astype(pd.CategoricalDtype(load_categories())),
            "hour": event_times.dt.hour,
            "age": (event_times - birth_dates).dt.days / DAYS_PER_YEAR,
            "city_pop": transactions["city_pop"],
            "merchant_distance_km": compute_haversine_km(
                transactions["lat"],
                transactions["long"],
                transactions["merch_lat"],
                transactions["merch_long"],
            ),
        }
    )
