"""Event-time clock: the only source of "now" for pipeline logic.

The scoring consumer advances the clock to each event's time after scoring it. Windows, label
delays, drift windows and rollout durations read it, so a replay gives the same results at any
speed. Wall-clock time is allowed only in serving and metrics code, for latency.
"""

import threading
from datetime import UTC, datetime

from fraudstream.exceptions import ClockNotStartedError, DataValidationError


class SimClock:
    """Thread-safe clock that holds the latest event time seen and never moves backwards."""

    def __init__(self) -> None:
        """Create a clock that has seen no events."""
        self._lock = threading.Lock()
        self._now: datetime | None = None

    def now(self) -> datetime:
        """Return the latest event time.

        Returns:
            A timezone-aware UTC time.

        Raises:
            ClockNotStartedError: If no event has advanced the clock yet.
        """
        with self._lock:
            if self._now is None:
                raise ClockNotStartedError("the clock has no time before the first event")
            return self._now

    def advance(self, ts: datetime) -> None:
        """Move the clock forward to an event's time; an earlier time changes nothing.

        Args:
            ts: Timezone-aware event time.

        Raises:
            DataValidationError: If the time has no timezone.
        """
        if ts.utcoffset() is None:
            raise DataValidationError("event time must have a timezone")
        event_time = ts.astimezone(UTC)
        with self._lock:
            if self._now is None or event_time > self._now:
                self._now = event_time

    def reset(self) -> None:
        """Forget the current time. For tests only."""
        with self._lock:
            self._now = None


sim_clock = SimClock()
"""The clock shared by everything in this process."""
