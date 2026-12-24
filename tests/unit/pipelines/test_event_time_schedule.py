"""Tests for the event-time schedule, with the decisions table in memory."""

import signal
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from threading import Event
from typing import Self
from unittest.mock import Mock

import pytest

from fraudstream.pipelines import event_time_schedule
from fraudstream.pipelines.event_time_schedule import (
    SELECT_EVENT_SPAN,
    EventTimeSchedule,
    find_first_window,
    follow_decisions,
    follow_until_stopped,
)
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock

pytestmark = pytest.mark.unit

WINDOW = timedelta(days=7)
START = datetime(2019, 2, 1, tzinfo=UTC)
SECOND = timedelta(seconds=1)

type Window = tuple[datetime, datetime]


class FakeScheduler:
    """Stands for the Prefect flow and records the windows it was started for."""

    def __init__(self) -> None:
        """Start without runs."""
        self.windows: list[Window] = []

    def __call__(self, start: datetime, end: datetime) -> None:
        """Record a run."""
        self.windows.append((start, end))


class FakeConnection:
    """A decisions table of which only the event times are known."""

    def __init__(self) -> None:
        """Start empty; the test adds times later."""
        self.times: list[datetime] = []

    def __enter__(self) -> Self:
        """Open."""
        return self

    def __exit__(self, *_: object) -> None:
        """Close."""

    def transaction(self) -> nullcontext[None]:
        """No transactions."""
        return nullcontext()

    def execute(self, query: str) -> Mock:
        """Run a query."""
        assert query == SELECT_EVENT_SPAN
        span = (min(self.times), max(self.times)) if self.times else (None, None)
        return Mock(fetchone=lambda: span)


def test_run_due_clock_advanced_one_window_runs_exactly_once() -> None:
    clock, scheduler = SimClock(), FakeScheduler()
    clock.advance(START)
    schedule = EventTimeSchedule(clock, START, WINDOW, scheduler)
    schedule.run_due()
    clock.advance(START + WINDOW - SECOND)
    schedule.run_due()
    assert scheduler.windows == []

    clock.advance(START + WINDOW)
    schedule.run_due()
    schedule.run_due()

    assert scheduler.windows == [(START, START + WINDOW)]


def test_run_due_clock_jumps_over_windows_runs_each_in_order() -> None:
    clock, scheduler = SimClock(), FakeScheduler()
    schedule = EventTimeSchedule(clock, START, WINDOW, scheduler)

    clock.advance(START + 2.5 * WINDOW)
    schedule.run_due()

    middle = START + WINDOW
    assert scheduler.windows == [(START, middle), (middle, middle + WINDOW)]


def test_run_due_failed_run_is_repeated() -> None:
    clock, run = SimClock(), Mock(side_effect=[OSError, None])
    schedule = EventTimeSchedule(clock, START, WINDOW, run)
    clock.advance(START + WINDOW)

    with pytest.raises(OSError):  # noqa: PT011 - raised by the mock
        schedule.run_due()
    schedule.run_due()

    assert [call.args for call in run.call_args_list] == [(START, START + WINDOW)] * 2


@pytest.mark.parametrize(("windows_passed", "skipped"), [(0.5, 0), (1, 0), (1.5, 0), (3.5, 2)])
def test_find_first_window_starts_with_latest_that_passed(
    windows_passed: float, skipped: int
) -> None:
    start = find_first_window(START, START + windows_passed * WINDOW, WINDOW)

    assert start == START + skipped * WINDOW


def test_follow_decisions_runs_windows_as_decisions_arrive() -> None:
    connection, scheduler, stop = FakeConnection(), FakeScheduler(), Event()
    # What the scorer has reached at each look at the table; the first look finds it empty.
    arrivals = [START, START + WINDOW, START + WINDOW + SECOND, START + 2 * WINDOW]
    windows_after_look = []

    def wait(_seconds: float) -> None:
        windows_after_look.append(len(scheduler.windows))
        if arrivals:
            connection.times.append(arrivals.pop(0))
        else:
            stop.set()

    fake_stop = Mock(is_set=stop.is_set, wait=wait)
    follow_decisions(connection, SimClock(), WINDOW, scheduler, 1, fake_stop)

    assert windows_after_look == [0, 0, 1, 1, 2]


def test_follow_until_stopped_signal_ends_loop(
    monkeypatch: pytest.MonkeyPatch, settings: Settings
) -> None:
    connection, handlers, windows = FakeConnection(), {}, []
    connection.times = [START, START + WINDOW]
    monkeypatch.setattr(event_time_schedule, "Settings", lambda: settings)
    monkeypatch.setattr(event_time_schedule, "create_postgres_connection", lambda _: connection)
    monkeypatch.setattr(event_time_schedule, "sim_clock", SimClock())
    monkeypatch.setattr(event_time_schedule.signal, "signal", handlers.__setitem__)

    def run(start: datetime, end: datetime) -> None:
        windows.append((start, end))
        handlers[signal.SIGTERM]()

    follow_until_stopped(WINDOW, run, poll_seconds=60)

    assert windows == [(START, START + WINDOW)]
    assert set(handlers) == {signal.SIGTERM, signal.SIGINT}
