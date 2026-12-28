"""Tests for the day-by-day stream of the demo. No service is contacted."""

from datetime import date, datetime, timedelta
from unittest.mock import Mock

import pandas as pd
import pytest

from fraudstream.exceptions import DemoError
from fraudstream.simulation.drift_injectors import TACTIC_SHIFT, load_injection_config
from scripts import demo_stream
from scripts.demo_stream import DemoStream

pytestmark = pytest.mark.unit

FIRST_DAY = date(2019, 1, 1)
# Fast enough that the test does not wait.
DAYS_PER_MINUTE = 1e6


@pytest.fixture
def published(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """IDs of everything sent, instead of Kafka and Postgres."""
    sent: list[str] = []

    def publish(events, _producer, _topic, _speed, serialize) -> int:  # type: ignore[no-untyped-def]
        new = [event.trans_num for event in events if serialize(event)]
        sent.extend(new)
        return len(new)

    monkeypatch.setattr(demo_stream, "publish_events", publish)
    monkeypatch.setattr(demo_stream, "write_labels", Mock())
    return sent


@pytest.fixture
def followed() -> list[datetime]:
    """Times that the stream has waited for."""
    return []


@pytest.fixture
def stream(clean: pd.DataFrame, followed: list[datetime]) -> DemoStream:
    """A stream over the first days of the fixture."""
    return DemoStream(
        clean, FIRST_DAY, date(2019, 1, 4), timedelta(days=3), Mock(), Mock(), followed.append
    )


def test_send_day_sends_one_day_and_waits_for_its_end(
    stream: DemoStream, clean: pd.DataFrame, published: list[str], followed: list[datetime]
) -> None:
    day = clean[clean["ts"] < pd.Timestamp("2019-01-02", tz="UTC")]

    count = stream.send_day(DAYS_PER_MINUTE)

    assert published == day["trans_num"].tolist()
    assert count == stream.sent_count == len(day)
    assert followed == [day["ts"].iloc[-1]]
    assert stream.next_day == date(2019, 1, 2)


def test_send_until_stops_when_done(stream: DemoStream, published: list[str]) -> None:
    stream.send_until(lambda: stream.next_day == date(2019, 1, 3), DAYS_PER_MINUTE)

    assert stream.next_day == date(2019, 1, 3)
    assert published


def test_send_until_reaching_last_day_raises(
    stream: DemoStream,
    published: list[str],  # noqa: ARG001 - replaces Kafka
) -> None:
    with pytest.raises(DemoError, match="2019-01-04"):
        stream.send_until(lambda: False, DAYS_PER_MINUTE)


def test_inject_changes_only_fraud_from_start_on(stream: DemoStream, clean: pd.DataFrame) -> None:
    start = date(2019, 1, 10)

    shifted = stream.inject(TACTIC_SHIFT, start, clean, load_injection_config())

    original = clean.set_index("trans_num")["category"]
    changed = shifted[shifted["category"] != shifted["trans_num"].map(original)]
    assert shifted["ts"].min() >= pd.Timestamp(start, tz="UTC")
    assert len(changed) > 0
    assert (changed["is_fraud"] == 1).all()
