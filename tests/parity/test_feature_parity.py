"""Parity test: the scorer logs the same features as the batch builder computes for training.

The offline side runs in this process. The online side is the scorer container, which reads the same
events from Kafka and keeps card states in a Redis database that starts empty. If the two differ, a
model sees other inputs in production than in training (design rule 2).
"""

from collections.abc import Iterator

import numpy as np
import pandas as pd
import pytest

from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.clients.redis import create_redis_client
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import FEATURE_NAMES
from fraudstream.settings import Settings
from tests.fixtures.isolated_scorer import Scorer, send, start_scorer

pytestmark = pytest.mark.integration

EVENT_COUNT = 5_000
CARD_COUNT = 50
TOLERANCE = 1e-9
SHOWN_MISMATCHES = 10
# Counted from the last one, because the other tests of the scorer use the last.
REDIS_DATABASES = range(14, 0, -1)
# Starts the scoring consumer with a wrong 1h window, in the container only.
SKEWED_SCORER = """
from fraudstream.features import feature_engineering
from fraudstream.streaming import scoring_consumer

feature_engineering.WINDOWS["1h"] = 3_500
scoring_consumer.main()
"""


@pytest.fixture
def events(transactions: pd.DataFrame) -> pd.DataFrame:
    """The first 15 days of the fixture: every card, at its full rate of transactions."""
    return transactions.head(EVENT_COUNT)


@pytest.fixture
def empty_redis_database() -> int:
    """Number of a Redis database without any key."""
    with create_redis_client(Settings()) as client:
        for number in REDIS_DATABASES:
            client.select(number)
            if client.dbsize() == 0:
                return number
    pytest.fail(f"no empty Redis database among {list(REDIS_DATABASES)}")


@pytest.fixture
def fresh_scorer(
    events: pd.DataFrame, model_name: str, temporary_schema: Settings, empty_redis_database: int
) -> Iterator[Scorer]:
    """The scorer as it is deployed."""
    with start_scorer(events, model_name, temporary_schema, empty_redis_database) as scorer:
        yield scorer


@pytest.fixture
def skewed_scorer(
    events: pd.DataFrame, model_name: str, temporary_schema: Settings, empty_redis_database: int
) -> Iterator[Scorer]:
    """The scorer with a 1h window of 3,500 s."""
    with start_scorer(
        events, model_name, temporary_schema, empty_redis_database, program=SKEWED_SCORER
    ) as scorer:
        yield scorer


def compute_online_features(scorer: Scorer, events: pd.DataFrame) -> pd.DataFrame:
    """Send events through a scorer and read the features it logged, indexed by trans_num."""
    send(scorer, events)
    scorer.wait_until_idle()
    with create_postgres_connection(scorer.settings) as connection:
        rows = connection.execute("SELECT trans_num, features FROM decisions").fetchall()
    return pd.DataFrame.from_dict(dict(rows), orient="index")


def compute_offline_features(events: pd.DataFrame) -> pd.DataFrame:
    """Compute the features as for training, in event-time order and indexed by trans_num."""
    return compute_feature_table(events).set_index("trans_num")[list(FEATURE_NAMES)]


def find_matches(offline: pd.DataFrame, online: pd.DataFrame) -> pd.DataFrame:
    """Tell for each value whether both sides agree; a missing value never does."""
    return pd.DataFrame(
        {
            name: offline[name] == online[name]
            if name == "category"
            else (offline[name] - online[name]).abs() <= TOLERANCE
            for name in FEATURE_NAMES
        }
    )


def assert_parity(offline: pd.DataFrame, online: pd.DataFrame) -> None:
    """Fail with the share of matches per feature and the first mismatches in event-time order."""
    assert set(online.columns) == set(FEATURE_NAMES)
    assert len(online) == len(offline)
    assert set(online.index) == set(offline.index)
    online = online.loc[offline.index]
    matches = find_matches(offline, online)
    mismatches = np.argwhere(~matches.to_numpy())
    if len(mismatches) == 0:
        return
    shares = [f"{name}: {share:.2%}" for name, share in matches.mean().items()]
    shown = [
        f"{offline.index[row]} {name}: offline {offline[name].iloc[row]}, "
        f"online {online[name].iloc[row]}"
        for row, name in (
            (row, FEATURE_NAMES[column]) for row, column in mismatches[:SHOWN_MISMATCHES]
        )
    ]
    pytest.fail(
        "\n".join(
            [
                f"{len(mismatches)} of {matches.size} values differ by more than {TOLERANCE}",
                "Share matching per feature:",
                *shares,
                f"First {len(shown)} mismatches:",
                *shown,
            ]
        ),
        pytrace=False,
    )


def test_scorer_logs_the_features_of_the_batch_builder(
    fresh_scorer: Scorer, events: pd.DataFrame
) -> None:
    offline = compute_offline_features(events)

    online = compute_online_features(fresh_scorer, events)

    assert len(events) == EVENT_COUNT
    assert events["card_id"].nunique() == CARD_COUNT
    assert_parity(offline, online)


def test_scorer_with_shorter_window_fails_parity_in_that_window_only(
    skewed_scorer: Scorer, events: pd.DataFrame
) -> None:
    offline = compute_offline_features(events)

    online = compute_online_features(skewed_scorer, events)

    with pytest.raises(pytest.fail.Exception, match="First 10 mismatches:") as failure:
        assert_parity(offline, online)
    report = str(failure.value)
    assert report.count("offline") == SHOWN_MISMATCHES
    is_match = find_matches(offline, online.loc[offline.index]).all()
    assert set(is_match.index[~is_match]) == {"cnt_1h", "sum_amt_1h", "max_amt_1h"}
