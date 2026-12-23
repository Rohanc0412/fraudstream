"""Tests for the metrics module."""

import time

import pytest

from fraudstream.monitoring.metrics import read_wall_clock_ns


@pytest.mark.unit
def test_read_wall_clock_ns_returns_current_time() -> None:
    before = time.time_ns()

    now = read_wall_clock_ns()

    assert before <= now <= time.time_ns()
