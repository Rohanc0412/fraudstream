"""Turn transactions into model inputs: the only home of feature logic.

Training and scoring both call this module, so a model sees the same inputs in both. It upholds the
event-time rule: values come from the transaction and from earlier ones of the same card, and time
means the transaction's ts, never now.

The caller reads the card's state, calls compute_features, and only then calls update_state, so a
transaction never counts itself. Each card's transactions must come in event-time order.
"""

from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Self

import numpy as np
import pandas as pd

from fraudstream.data.schemas import load_categories
from fraudstream.exceptions import DataValidationError

EARTH_RADIUS_KM = 6371.0088
DAYS_PER_YEAR = 365.25
DATE_FORMAT = "%Y-%m-%d"
SECONDS_PER_HOUR = 3600
HOURS_PER_DAY = 24

# Suffix of the feature names and length in seconds of each window over a card's history.
WINDOWS = {
    "1h": SECONDS_PER_HOUR,
    "24h": 24 * SECONDS_PER_HOUR,
    "7d": 7 * 24 * SECONDS_PER_HOUR,
}
LONGEST_WINDOW = max(WINDOWS.values())
NO_PRIOR_EVENT = -1.0
NEUTRAL_AMOUNT_RATIO = 1.0
# Made once, because the scorer needs it for every transaction.
CATEGORY_TYPE = pd.CategoricalDtype(load_categories())

# Keys of compute_features in output order, which is the column order a model is trained on.
FEATURE_NAMES = (
    *(f"{statistic}_{window}" for window in WINDOWS for statistic in ("cnt", "sum_amt", "max_amt")),
    "secs_since_last",
    "amt_to_card_avg",
    "dist_km",
    "hour",
    "category",
    "amt",
)


@dataclass
class CardState:
    """History of one card, as needed to compute the features of its next transaction.

    Attributes:
        events: Time in Unix seconds and amount of each recent transaction, oldest first.
        last_ts: Time of the latest transaction in Unix seconds; None if there is none.
        n_total: Number of transactions ever, including those no longer in events.
        sum_amt: Total amount of those transactions.
    """

    events: deque[tuple[float, float]] = field(default_factory=deque)
    last_ts: float | None = None
    n_total: int = 0
    sum_amt: float = 0.0

    # Any: the values of a JSON object have different types.
    def to_dict(self) -> dict[str, Any]:
        """Convert the state to values that the json module can write.

        Returns:
            One entry per attribute, with events as a list of [time, amount] lists.
        """
        return {
            "events": [list(event) for event in self.events],
            "last_ts": self.last_ts,
            "n_total": self.n_total,
            "sum_amt": self.sum_amt,
        }

    @classmethod
    def from_dict(cls, values: dict[str, Any]) -> Self:
        """Restore a state from the output of to_dict.

        Args:
            values: Output of to_dict, before or after a trip through JSON; not modified.

        Returns:
            A state equal to the original.
        """
        events = deque((ts, amt) for ts, amt in values["events"])
        return cls(events, values["last_ts"], values["n_total"], values["sum_amt"])


# Any: a transaction has text, numbers and a datetime; it is validated before it gets here.
def compute_features(txn: dict[str, Any], state: CardState) -> dict[str, float | str]:
    """Compute the features of one transaction from the card's earlier transactions.

    Args:
        txn: Validated transaction with a timezone-aware datetime ts, amt, category, lat, long,
            merch_lat and merch_long; not modified.
        state: History of the card without this transaction; not modified.

    Returns:
        One value for each of FEATURE_NAMES, in that order.
    """
    ts, amt = to_unix_seconds(txn["ts"]), float(txn["amt"])
    features: dict[str, float | str] = {}
    for window, seconds in WINDOWS.items():
        amounts = [prior_amt for prior_ts, prior_amt in state.events if prior_ts >= ts - seconds]
        features[f"cnt_{window}"] = len(amounts)
        features[f"sum_amt_{window}"] = sum(amounts, start=0.0)
        features[f"max_amt_{window}"] = max(amounts, default=0.0)

    features["secs_since_last"] = NO_PRIOR_EVENT if state.last_ts is None else ts - state.last_ts
    features["amt_to_card_avg"] = (
        amt / (state.sum_amt / state.n_total) if state.n_total else NEUTRAL_AMOUNT_RATIO
    )
    features["dist_km"] = float(
        compute_haversine_km(txn["lat"], txn["long"], txn["merch_lat"], txn["merch_long"])
    )
    # From Unix time, so the hour is in UTC whatever timezone ts has.
    features["hour"] = int(ts // SECONDS_PER_HOUR % HOURS_PER_DAY)
    features["category"] = txn["category"]
    features["amt"] = amt
    return features


def has_prior_events(name: str, features: Mapping[str, float | str]) -> bool:
    """Tell whether any earlier transaction is behind the value of a feature.

    Args:
        name: One of FEATURE_NAMES.
        features: Output of compute_features.

    Returns:
        For a feature over a window, whether the card has a transaction in that window; for any
        other, whether the card has one at all.
    """
    for window in WINDOWS:
        if name.endswith(f"_{window}"):
            return features[f"cnt_{window}"] != 0
    return features["secs_since_last"] != NO_PRIOR_EVENT


def compute_card_average(features: Mapping[str, float | str]) -> float:
    """Recover the average amount that amt_to_card_avg was computed with.

    Args:
        features: Output of compute_features.

    Returns:
        Average amount of the card's earlier transactions; the amount itself if there are none.
    """
    return float(features["amt"]) / float(features["amt_to_card_avg"])


# Any: see compute_features.
def update_state(txn: dict[str, Any], state: CardState) -> CardState:
    """Add a transaction to the history of its card.

    Args:
        txn: Transaction with a timezone-aware datetime ts and amt, not earlier than any in state.
        state: History of the card without this transaction; not modified, so a caller that fails
            to store the result can try again.

    Returns:
        A new state that includes the transaction and keeps no event older than the longest
        window.
    """
    ts, amt = to_unix_seconds(txn["ts"]), float(txn["amt"])
    events = deque(event for event in state.events if event[0] >= ts - LONGEST_WINDOW)
    events.append((ts, amt))
    return CardState(events, ts, state.n_total + 1, state.sum_amt + amt)


def to_unix_seconds(ts: datetime) -> float:
    """Convert an event time to the form that CardState stores.

    Args:
        ts: Timezone-aware event time.

    Returns:
        Seconds since 1970-01-01 00:00 UTC.

    Raises:
        DataValidationError: If ts has no timezone. Python would read it in the timezone of the
            computer, so features would differ between machines.
    """
    if ts.tzinfo is None:
        raise DataValidationError("ts has no timezone")
    return ts.timestamp()


def compute_haversine_km[Degrees: (float, "pd.Series[float]")](
    from_lat: Degrees, from_long: Degrees, to_lat: Degrees, to_long: Degrees
) -> Degrees:
    """Compute great-circle distances between points, for one pair or a column of pairs.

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
    distances: Degrees = 2 * EARTH_RADIUS_KM * np.arcsin(np.sqrt(np.minimum(chord, 1)))
    return distances


def to_category_column(categories: "pd.Series[str]") -> "pd.Series[pd.CategoricalDtype[str]]":
    """Convert merchant categories to the form that LightGBM reads as categorical.

    Args:
        categories: Category names as text.

    Returns:
        A categorical column that always has every category in config/categories.yaml, whichever
        ones occur, so the codes behind the names never change.
    """
    return categories.astype(CATEGORY_TYPE)


def select_model_inputs(features: pd.DataFrame) -> pd.DataFrame:
    """Turn output of compute_features into the table that a model reads.

    Args:
        features: Rows with at least the columns FEATURE_NAMES; not modified.

    Returns:
        Only the columns FEATURE_NAMES, in that order, with category as categorical.
    """
    inputs = features[list(FEATURE_NAMES)]
    return inputs.assign(category=to_category_column(inputs["category"]))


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
            "category": to_category_column(transactions["category"]),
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
