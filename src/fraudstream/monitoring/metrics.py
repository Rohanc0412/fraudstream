"""Measurements of the running system: the only home of metrics.

It holds the one wall-clock read that the pipeline stages may use. The replayer stamps each message
with it, so that the time from sending to decision can be measured. Everything else runs on event
time.
"""

import time


def read_wall_clock_ns() -> int:
    """Read the real time, for latency only.

    Returns:
        Nanoseconds since 1970-01-01 00:00 UTC.
    """
    return time.time_ns()
