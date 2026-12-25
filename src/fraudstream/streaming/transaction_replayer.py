"""Replay past transactions as a live Kafka stream.

First step of the online pipeline: it reads the file that ingestion writes and sends one split to
the ``transactions`` topic, which the scoring consumer reads. Messages are keyed by card_id and sent
in ts order, so each card's events stay in order within one partition. The label is never sent; it
goes to the Postgres table ``labels`` with the event time from which it may be used. With --inject,
the stream drifts from a chosen day on (simulation/drift_injectors.py).

Usage: uv run python -m fraudstream.streaming.transaction_replayer [--speed N|max] [--start DATE]
[--end DATE] [--split NAME] [--input PATH] [--profile NAME] [--inject NAME --inject-start DATE]
"""

import argparse
import hashlib
import math
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import psycopg
import yaml
from confluent_kafka import KafkaError, Message, Producer

from fraudstream.clients.kafka import create_kafka_producer
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.data.event_models import TransactionEvent
from fraudstream.data.ingest import DEFAULT_OUTPUT_PATH as DEFAULT_INPUT_PATH
from fraudstream.data.schemas import validate
from fraudstream.data.time_split import DEFAULT_PROFILE, SPLIT_NAMES, split_by_time
from fraudstream.exceptions import ConfigurationError, DataValidationError, EventDeliveryError
from fraudstream.logging_config import get_logger
from fraudstream.monitoring.metrics import MONITORING_CONFIG_PATH, read_wall_clock_ns
from fraudstream.settings import Settings
from fraudstream.simulation.drift_injectors import (
    INJECTOR_NAMES,
    MALFORMED,
    MessageCorrupter,
    inject_rows,
    load_injection_config,
)
from fraudstream.streaming.topics import SENT_AT_HEADER, TRANSACTIONS, Topic, check_topic

MAX_SPEED = "max"
# Longest single wait for Kafka, so that Ctrl+C works during a long pause between events.
MAX_POLL_SECONDS = 1.0

type DeliveryCallback = Callable[[KafkaError | None, Message], None]
type EventSerializer = Callable[[TransactionEvent], str]

INSERT_LABEL = """
    INSERT INTO labels (trans_num, is_fraud, ts, available_at, source)
    VALUES (%s, %s, %s, %s, 'chargeback')
    ON CONFLICT (trans_num, source) DO UPDATE
    SET is_fraud = EXCLUDED.is_fraud, ts = EXCLUDED.ts, available_at = EXCLUDED.available_at
    WHERE (labels.is_fraud, labels.ts, labels.available_at)
        IS DISTINCT FROM (EXCLUDED.is_fraud, EXCLUDED.ts, EXCLUDED.available_at)
"""


def load_label_delay(path: Path = MONITORING_CONFIG_PATH) -> timedelta:
    """Read how long after a transaction its label becomes available.

    Args:
        path: YAML file with ``labels.delay_days``.

    Returns:
        The delay, in event time.

    Raises:
        ConfigurationError: If the delay is negative.
    """
    delay_days = yaml.safe_load(path.read_text(encoding="utf-8"))["labels"]["delay_days"]
    if delay_days < 0:
        raise ConfigurationError(f"{path} needs labels.delay_days of at least 0")
    return timedelta(days=delay_days)


def select_period(
    transactions: pd.DataFrame, start: date | None = None, end: date | None = None
) -> pd.DataFrame:
    """Keep the transactions of some simulated days.

    Args:
        transactions: Rows with a UTC ts; not modified.
        start: First day to keep; None keeps everything before end.
        end: Day after the last one to keep; None keeps everything from start.

    Returns:
        The matching rows in their original order.

    Raises:
        DataValidationError: If no row matches.
    """
    event_times = transactions["ts"]
    is_selected = pd.Series(data=True, index=transactions.index)
    if start is not None:
        is_selected &= event_times >= pd.Timestamp(start, tz="UTC")
    if end is not None:
        is_selected &= event_times < pd.Timestamp(end, tz="UTC")
    if not is_selected.any():
        raise DataValidationError(f"the split has no transactions from {start} until {end}")
    return transactions[is_selected]


def write_labels(
    connection: psycopg.Connection, transactions: pd.DataFrame, delay: timedelta
) -> int:
    """Store the labels of transactions in one database transaction.

    Args:
        connection: Open connection to the database with the labels table.
        transactions: Rows with trans_num, is_fraud and ts; not modified.
        delay: Event time from a transaction until its label may be used.

    Returns:
        Number of labels added or changed. A label from an earlier replay is replaced if it differs,
        because an injector can change the label and the time of a transaction.
    """
    columns = ["trans_num", "is_fraud", "ts"]
    rows = (
        (trans_num, bool(is_fraud), ts, ts + delay)
        for trans_num, is_fraud, ts in transactions[columns].itertuples(index=False, name=None)
    )
    with connection.transaction(), connection.cursor() as cursor:
        cursor.executemany(INSERT_LABEL, rows)
        return cursor.rowcount


def assign_new_ids(transactions: pd.DataFrame, token: str) -> pd.DataFrame:
    """Copy transactions under IDs of their own, so that consumers do not take them for repeats.

    Args:
        transactions: Rows with trans_num and card_id; not modified.
        token: Text that no other run uses; at most 50 letters, digits, ``-`` or ``_``.

    Returns:
        The rows with trans_num ``<token>-<row number>``, and one new card for each card.
    """
    new_cards = {
        card_id: hashlib.sha256((token + card_id).encode()).hexdigest()
        for card_id in transactions["card_id"].unique()
    }
    return transactions.assign(
        trans_num=[f"{token}-{number}" for number in range(len(transactions))],
        card_id=transactions["card_id"].map(new_cards),
    )


def build_events(transactions: pd.DataFrame) -> Iterator[TransactionEvent]:
    """Turn table rows into events, without the label.

    Args:
        transactions: Rows in the form that ingestion writes; not modified.

    Yields:
        One event per row, in the same order.

    Raises:
        pydantic.ValidationError: If a row breaks TransactionEvent.
    """
    # Only the fields of the model are read, so is_fraud is left out here.
    columns = list(TransactionEvent.model_fields)
    for row in transactions[columns].itertuples(index=False, name=None):
        yield TransactionEvent.model_validate(dict(zip(columns, row, strict=True)))


def publish_events(
    events: Iterable[TransactionEvent],
    producer: Producer,
    topic: Topic,
    speed: float | None,
    serialize: EventSerializer = TransactionEvent.model_dump_json,
) -> int:
    """Send events to Kafka in the given order and wait until the broker has them all.

    Args:
        events: Events in ts order.
        producer: Idempotent producer, so that a retry neither repeats nor reorders messages.
        topic: Topic to send to.
        speed: Simulated seconds per real second; None sends without pauses.
        serialize: Turns an event into the body of its message.

    Returns:
        Number of events sent.

    Raises:
        EventDeliveryError: If the broker did not accept a message. Sending stops at the first
            failure that is reported, so messages after the failed one may have been delivered.
    """
    errors: list[KafkaError] = []

    def collect_error(error: KafkaError | None, _message: Message) -> None:
        if error is not None:
            errors.append(error)

    sent_count = 0
    started_at = time.monotonic()
    first_ts: datetime | None = None
    try:
        for event in events:
            first_ts = first_ts or event.ts
            if speed is not None:
                delay = (event.ts - first_ts).total_seconds() / speed
                wait_until(started_at + delay, producer)
            send_event(event, serialize(event), producer, topic, collect_error)
            sent_count += 1
            producer.poll(0)
            if errors:
                break
    finally:
        # Also after Ctrl+C, so that messages still in the buffer are not lost.
        producer.flush()
    if errors:
        raise EventDeliveryError(f"{topic.name} did not accept a message: {errors[0].str()}")
    return sent_count


def wait_until(due_at: float, producer: Producer) -> None:
    """Wait for the time to send the next event, while handling delivery reports.

    Args:
        due_at: Time on the monotonic clock; a time in the past returns at once.
        producer: Producer whose reports are handled.
    """
    while (remaining := due_at - time.monotonic()) > 0:
        producer.poll(min(remaining, MAX_POLL_SECONDS))


def send_event(
    event: TransactionEvent,
    value: str,
    producer: Producer,
    topic: Topic,
    on_delivery: DeliveryCallback,
) -> None:
    """Put one event into the producer's buffer, waiting while the buffer is full.

    Args:
        event: Event to send; its card_id is the key.
        value: Body of the message.
        producer: Producer that sends it in the background.
        topic: Topic to send to.
        on_delivery: Called with the outcome of the delivery.
    """
    while True:
        try:
            producer.produce(
                topic.name,
                key=event.card_id,
                value=value,
                headers={SENT_AT_HEADER: str(read_wall_clock_ns())},
                on_delivery=on_delivery,
            )
        except BufferError:
            producer.poll(MAX_POLL_SECONDS)
        else:
            return


def parse_speed(text: str) -> float | None:
    """Read the --speed argument.

    Args:
        text: A positive number or ``max``.

    Returns:
        Simulated seconds per real second; None for no pauses.

    Raises:
        argparse.ArgumentTypeError: If the text is neither.
    """
    if text == MAX_SPEED:
        return None
    try:
        speed = float(text)
    except ValueError:
        speed = math.nan
    if not (math.isfinite(speed) and speed > 0):
        raise argparse.ArgumentTypeError(f"{text!r} is neither a positive number nor {MAX_SPEED!r}")
    return speed


def main(arguments: Sequence[str] | None = None) -> None:
    """Parse the command line, store the labels and replay the transactions.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = argparse.ArgumentParser(description="Replay transactions as a live Kafka stream.")
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT_PATH)
    parser.add_argument(
        "--profile", default=DEFAULT_PROFILE, help="split boundaries in config/split.yaml"
    )
    parser.add_argument("--split", choices=SPLIT_NAMES, default="replay")
    parser.add_argument(
        "--speed",
        type=parse_speed,
        default=MAX_SPEED,
        help="simulated seconds per real second, or max for no pauses (default)",
    )
    parser.add_argument("--start", type=date.fromisoformat, help="first simulated day, YYYY-MM-DD")
    parser.add_argument(
        "--end", type=date.fromisoformat, help="day after the last simulated day, YYYY-MM-DD"
    )
    parser.add_argument("--inject", choices=INJECTOR_NAMES, help="drift to add to the stream")
    parser.add_argument(
        "--inject-start", type=date.fromisoformat, help="first simulated day with drift, YYYY-MM-DD"
    )
    options = parser.parse_args(arguments)
    if (options.inject is None) != (options.inject_start is None):
        parser.error("--inject and --inject-start need each other")

    splits = split_by_time(validate(pd.read_parquet(options.input)), options.profile)
    transactions = splits[options.split]
    serialize: EventSerializer = TransactionEvent.model_dump_json
    if options.inject == MALFORMED:
        serialize = MessageCorrupter(options.inject_start, load_injection_config())
    elif options.inject is not None:
        # Before the period is selected, so the drift is the same however the replay is divided.
        transactions = inject_rows(
            options.inject,
            transactions,
            splits["train"],
            options.inject_start,
            load_injection_config(),
        )
    transactions = select_period(transactions, options.start, options.end)
    settings = Settings()
    producer = create_kafka_producer(settings)
    check_topic(producer, TRANSACTIONS)

    logger = get_logger("transaction_replayer")
    # Labels first, so no transaction is ever on the stream without one. Readers wait for
    # available_at, so an early label does no harm.
    with create_postgres_connection(settings) as connection:
        label_count = write_labels(connection, transactions, load_label_delay())
    logger.info("stored labels", extra={"rows": len(transactions), "written": label_count})
    sent_count = publish_events(
        build_events(transactions), producer, TRANSACTIONS, options.speed, serialize
    )
    logger.info("replayed transactions", extra={"sent": sent_count, "topic": TRANSACTIONS.name})
    if isinstance(serialize, MessageCorrupter):
        logger.info("broke messages", extra={"corrupted": serialize.corrupted_count})


if __name__ == "__main__":
    main()
