"""Run a pipeline once for every window of event time that the scorer has passed.

The drift and the label pipeline are processes of their own next to the scorer. Both follow event
time by reading the latest decision. This upholds the event-time rule: windows are measured on a
SimClock, so a replay gives the same windows at any speed. Prefect's own schedules use real time, so
they cannot follow a replay.
"""

import signal
from collections.abc import Callable
from datetime import datetime, timedelta
from threading import Event

import psycopg

from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock, sim_clock

SELECT_EVENT_SPAN = "SELECT min(ts), max(ts) FROM decisions"

# Called with the start and the end of a window.
type WindowRun = Callable[[datetime, datetime], object]


class EventTimeSchedule:
    """Starts one run for each window of event time that has passed."""

    def __init__(self, clock: SimClock, start: datetime, window: timedelta, run: WindowRun) -> None:
        """Plan the first window.

        Args:
            clock: Event-time clock that the caller advances.
            start: Start of the first window.
            window: Length of every window; each starts where the one before it ends.
            run: Called for each window.
        """
        self._clock = clock
        self._start = start
        self._window = window
        self._run = run

    def run_due(self) -> None:
        """Run every window that has passed since the last call, oldest first."""
        while (end := self._start + self._window) <= self._clock.now():
            self._run(self._start, end)
            self._start = end


def find_first_window(first: datetime, latest: datetime, window: timedelta) -> datetime:
    """Choose where a new schedule starts.

    Args:
        first: Event time of the oldest decision. Every window starts a whole number of windows
            after it, so a restart does not move them.
        latest: Event time of the newest decision.
        window: Length of a window.

    Returns:
        Start of the latest window that has passed, so that the gauges have values again soon after
        a restart; ``first`` if none has passed.
    """
    passed = (latest - first) // window
    return first + max(passed - 1, 0) * window


def read_event_span(connection: psycopg.Connection) -> tuple[datetime, datetime] | None:
    """Read how far the scorer is in event time.

    Args:
        connection: Open connection to the database with the decisions table.

    Returns:
        Event times of the oldest and the newest decision; None if there are no decisions.
    """
    with connection.transaction():
        row = connection.execute(SELECT_EVENT_SPAN).fetchone()
    return None if row is None or row[0] is None else (row[0], row[1])


def follow_decisions(
    connection: psycopg.Connection,
    clock: SimClock,
    window: timedelta,
    run: WindowRun,
    poll_seconds: float,
    stop: Event,
) -> None:
    """Advance the clock with the scorer and run every window that has passed.

    Args:
        connection: Open connection to the database with the decisions table.
        clock: Event-time clock to advance.
        window: Length of a window.
        run: Called for each window.
        poll_seconds: Real time between two looks at the table.
        stop: Set it to end the loop.
    """
    schedule = None
    while not stop.is_set():
        span = read_event_span(connection)
        if span is not None:
            first, latest = span
            clock.advance(latest)
            if schedule is None:
                start = find_first_window(first, latest, window)
                schedule = EventTimeSchedule(clock, start, window, run)
            schedule.run_due()
        stop.wait(poll_seconds)


def follow_until_stopped(window: timedelta, run: WindowRun, poll_seconds: float) -> None:
    """Follow the configured database until the process is told to stop.

    Args:
        window: Length of a window.
        run: Called for each window.
        poll_seconds: Real time between two looks at the decisions table.
    """
    stop = Event()
    for signal_number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signal_number, lambda *_: stop.set())
    with create_postgres_connection(Settings()) as connection:
        follow_decisions(connection, sim_clock, window, run, poll_seconds, stop)
