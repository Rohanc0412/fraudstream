"""Send the transactions of the demo to the scorer, one simulated day at a time.

The replayer of the pipeline sends a whole period at once. The demo has to react in between, so it
uses the same functions day by day and waits until the scorer and the label pipeline have followed.
The day on which something happens then does not depend on the speed of the machine.
"""

from collections.abc import Callable
from datetime import date, datetime, timedelta

import pandas as pd
import psycopg
from confluent_kafka import Producer

from fraudstream.data.event_models import TransactionEvent
from fraudstream.exceptions import DemoError
from fraudstream.simulation.drift_injectors import DriftInjectionConfig, inject_rows
from fraudstream.streaming.topics import TRANSACTIONS
from fraudstream.streaming.transaction_replayer import (
    EventSerializer,
    build_events,
    publish_events,
    select_period,
    write_labels,
)
from scripts.run_load_test import pace_events

ONE_DAY = timedelta(days=1)
SECONDS_PER_MINUTE = 60


class DemoStream:
    """The part of the transactions that has not been sent yet."""

    def __init__(
        self,
        transactions: pd.DataFrame,
        first_day: date,
        last_day: date,
        label_delay: timedelta,
        producer: Producer,
        connection: psycopg.Connection,
        wait_until_followed: Callable[[datetime], None],
    ) -> None:
        """Start before the first day.

        Args:
            transactions: Labelled rows in event-time order, from first_day on.
            first_day: First day to send.
            last_day: Day that must not be reached.
            label_delay: Event time until a label may be used.
            producer: Producer for the transactions topic.
            connection: Connection to the database with the labels table.
            wait_until_followed: Called with the time of the last transaction of each day; returns
                once every process has handled the day.
        """
        self._transactions = transactions
        self._next_day = first_day
        self._last_day = last_day
        self._label_delay = label_delay
        self._producer = producer
        self._connection = connection
        self._wait_until_followed = wait_until_followed
        self.sent_count = 0

    @property
    def next_day(self) -> date:
        """The day that send_day sends next."""
        return self._next_day

    def inject(
        self, name: str, start: date, train: pd.DataFrame, config: DriftInjectionConfig
    ) -> pd.DataFrame:
        """Change every transaction from a day on that has not been sent yet.

        Args:
            name: Injector that changes rows.
            start: First day to change; not before next_day.
            train: Rows that show which categories had little fraud.
            config: Settings of the injectors.

        Returns:
            The changed rows.
        """
        self._transactions = inject_rows(name, self._transactions, train, start, config)
        return self._transactions[self._transactions["ts"] >= pd.Timestamp(start, tz="UTC")]

    def send_day(
        self,
        days_per_minute: float,
        serialize: EventSerializer = TransactionEvent.model_dump_json,
    ) -> int:
        """Send one day, evenly spread, and wait until every process has handled it.

        Args:
            days_per_minute: Simulated days per real minute, as long as the scorer keeps up.
            serialize: Turns an event into the body of its message.

        Returns:
            Number of messages.

        Raises:
            DemoError: If the last day is reached.
        """
        day = self._next_day
        if day >= self._last_day:
            raise DemoError(f"nothing has happened until {day}; the data of the demo ends")
        rows = select_period(self._transactions, day, day + ONE_DAY)
        write_labels(self._connection, rows, self._label_delay)
        rate = len(rows) * days_per_minute / SECONDS_PER_MINUTE
        events = pace_events(build_events(rows), rate, seconds=float("inf"), sent=[])
        count = publish_events(events, self._producer, TRANSACTIONS, None, serialize)
        self._next_day = day + ONE_DAY
        self.sent_count += count
        self._wait_until_followed(rows["ts"].iloc[-1].to_pydatetime())
        return count

    def send_until(self, is_done: Callable[[], bool], days_per_minute: float) -> None:
        """Send day after day until something has happened.

        Args:
            is_done: Asked before each day.
            days_per_minute: See send_day.

        Raises:
            DemoError: If the last day is reached first.
        """
        while not is_done():
            self.send_day(days_per_minute)
