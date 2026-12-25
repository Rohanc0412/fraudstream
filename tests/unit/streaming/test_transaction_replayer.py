"""Tests for the replayer, with a producer in memory."""

import argparse
import json
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest
from confluent_kafka import KafkaError

from fraudstream.exceptions import ConfigurationError, DataValidationError, EventDeliveryError
from fraudstream.streaming import transaction_replayer
from fraudstream.streaming.topics import TRANSACTIONS
from fraudstream.streaming.transaction_replayer import (
    assign_new_ids,
    build_events,
    load_label_delay,
    parse_speed,
    publish_events,
    select_period,
)

pytestmark = pytest.mark.unit


class FakeProducer:
    """Stand-in for a Kafka producer; polling moves its clock instead of waiting."""

    def __init__(self, buffer_size: int = 1_000, error: KafkaError | None = None) -> None:
        """Create a producer whose deliveries all end with the given error."""
        self.now = 0.0
        self.messages: list[dict[str, Any]] = []
        self.sent_at: list[float] = []
        self._buffer_size = buffer_size
        self._error = error
        self._reports: list[Callable[..., None]] = []

    def produce(self, topic: str, *, on_delivery: Callable[..., None], **message: Any) -> None:
        """Record a message, or fail like the real client if the buffer is full."""
        if len(self._reports) == self._buffer_size:
            raise BufferError
        self.messages.append(message | {"topic": topic})
        self.sent_at.append(self.now)
        self._reports.append(on_delivery)

    def poll(self, timeout: float) -> None:
        """Move the clock and report deliveries."""
        self.now += timeout
        # A full buffer empties only during a real wait, as with a slow broker.
        if timeout or len(self._reports) < self._buffer_size:
            self.flush()

    def flush(self) -> None:
        """Report every delivery that is still open."""
        reports, self._reports = self._reports, []
        for report in reports:
            report(self._error, None)


@pytest.fixture
def day(clean: pd.DataFrame) -> pd.DataFrame:
    """Transactions of one simulated day."""
    return select_period(clean, date(2019, 2, 20), date(2019, 2, 21))


def test_select_period_one_day_keeps_exactly_that_day(clean: pd.DataFrame) -> None:
    selected = select_period(clean, date(2019, 2, 20), date(2019, 2, 21))

    pd.testing.assert_frame_equal(selected, clean[clean["ts"].dt.date == date(2019, 2, 20)])


def test_select_period_without_limits_keeps_every_row(clean: pd.DataFrame) -> None:
    assert len(select_period(clean)) == len(clean)


def test_select_period_without_matches_raises(clean: pd.DataFrame) -> None:
    with pytest.raises(DataValidationError, match="2030-01-01"):
        select_period(clean, start=date(2030, 1, 1))


def test_load_label_delay_project_config_is_30_days() -> None:
    assert load_label_delay() == timedelta(days=30)


def test_load_label_delay_negative_raises(tmp_path: Path) -> None:
    path = tmp_path / "monitoring.yaml"
    path.write_text("labels: { delay_days: -1 }", encoding="utf-8")

    with pytest.raises(ConfigurationError, match="delay_days"):
        load_label_delay(path)


def test_publish_events_sends_rows_in_order_keyed_by_card(day: pd.DataFrame) -> None:
    producer = FakeProducer()

    sent_count = publish_events(build_events(day), producer, TRANSACTIONS, speed=None)

    bodies = [json.loads(message["value"]) for message in producer.messages]
    assert sent_count == len(day)
    assert [body["trans_num"] for body in bodies] == day["trans_num"].tolist()
    assert [message["key"] for message in producer.messages] == day["card_id"].tolist()
    assert not any("is_fraud" in body for body in bodies)
    assert {message["topic"] for message in producer.messages} == {TRANSACTIONS.name}


def test_publish_events_sent_at_header_is_wall_clock_ns(
    day: pd.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transaction_replayer, "read_wall_clock_ns", lambda: 1_700_000_000_000)
    producer = FakeProducer()

    publish_events(build_events(day.head(1)), producer, TRANSACTIONS, speed=None)

    assert producer.messages[0]["headers"] == {"sent_at": "1700000000000"}


def test_publish_events_speed_divides_event_time_gaps(
    day: pd.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    producer = FakeProducer()
    monkeypatch.setattr(
        transaction_replayer, "time", SimpleNamespace(monotonic=lambda: producer.now)
    )

    publish_events(build_events(day), producer, TRANSACTIONS, speed=600)

    offsets = (day["ts"] - day["ts"].iloc[0]).dt.total_seconds() / 600
    assert producer.sent_at == pytest.approx(offsets.tolist())


def test_publish_events_full_buffer_waits_and_loses_nothing(day: pd.DataFrame) -> None:
    producer = FakeProducer(buffer_size=1)

    sent_count = publish_events(build_events(day), producer, TRANSACTIONS, speed=None)

    assert sent_count == len(producer.messages) == len(day)


def test_publish_events_failed_delivery_stops_and_raises(day: pd.DataFrame) -> None:
    error = KafkaError(KafkaError._MSG_TIMED_OUT)
    producer = FakeProducer(error=error)

    with pytest.raises(EventDeliveryError, match=TRANSACTIONS.name):
        publish_events(build_events(day), producer, TRANSACTIONS, speed=None)

    assert len(producer.messages) == 1


def test_publish_events_serializer_decides_the_message_body(day: pd.DataFrame) -> None:
    producer = FakeProducer()

    publish_events(
        build_events(day.head(2)), producer, TRANSACTIONS, speed=None, serialize=lambda _: "broken"
    )

    assert [message["value"] for message in producer.messages] == ["broken", "broken"]
    assert [message["key"] for message in producer.messages] == day["card_id"].head(2).tolist()


@pytest.mark.parametrize("arguments", [["--inject", "malformed"], ["--inject-start", "2019-02-20"]])
def test_main_inject_without_its_counterpart_exits(
    arguments: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit):
        transaction_replayer.main(arguments)

    assert "--inject and --inject-start need each other" in capsys.readouterr().err


@pytest.mark.parametrize(("text", "speed"), [("max", None), ("600", 600.0), ("0.5", 0.5)])
def test_parse_speed_valid_text_returns_speed(text: str, speed: float | None) -> None:
    assert parse_speed(text) == speed


@pytest.mark.parametrize("text", ["0", "-1", "nan", "inf", "fast"])
def test_parse_speed_invalid_text_raises(text: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError, match="positive number"):
        parse_speed(text)


def test_assign_new_ids_keeps_rows_and_groups_them_by_new_cards(clean: pd.DataFrame) -> None:
    rows = clean.head(100)

    renamed = assign_new_ids(rows, "run-1")

    ids = ["trans_num", "card_id"]
    pd.testing.assert_frame_equal(renamed.drop(columns=ids), rows.drop(columns=ids))
    pairs = set(zip(rows["card_id"], renamed["card_id"], strict=True))
    assert len(pairs) == rows["card_id"].nunique() == renamed["card_id"].nunique()
    assert not set(renamed["card_id"]) & set(rows["card_id"])
    assert len(list(build_events(renamed))) == 100
