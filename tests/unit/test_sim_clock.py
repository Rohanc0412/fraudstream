"""Tests for the event-time clock and the rule that nothing else tells the time."""

import ast
import random
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

import fraudstream
from fraudstream.exceptions import ClockNotStartedError, DataValidationError
from fraudstream.sim_clock import SimClock, sim_clock

PACKAGE_ROOT = Path(fraudstream.__file__).parent
NOON = datetime(2019, 1, 1, 12, tzinfo=UTC)
WALL_CLOCK_READS = {
    "datetime.datetime.now",
    "datetime.datetime.today",
    "datetime.datetime.utcnow",
    "datetime.date.today",
    "time.time",
    "time.time_ns",
    "pandas.Timestamp.now",
    "pandas.Timestamp.today",
    "pandas.Timestamp.utcnow",
}


def find_wall_clock_reads(source: str) -> list[str]:
    """List wall-clock functions that code refers to, seeing through import aliases."""
    nodes = list(ast.walk(ast.parse(source)))
    full_names: dict[str, str] = {}
    for node in nodes:
        if isinstance(node, ast.Import):
            for alias in node.names:
                full_names[alias.asname or alias.name] = alias.name
        elif isinstance(node, ast.ImportFrom):
            for alias in node.names:
                full_names[alias.asname or alias.name] = f"{node.module}.{alias.name}"
    references = [ast.unparse(node) for node in nodes if isinstance(node, ast.Name | ast.Attribute)]
    resolved = []
    for reference in references:
        first, dot, rest = reference.partition(".")
        resolved.append(f"{full_names.get(first, first)}{dot}{rest}")
    return [name for name in resolved if name in WALL_CLOCK_READS]


def may_read_wall_clock(module: Path) -> bool:
    """Tell whether a module measures latency, the one use of wall-clock time."""
    path = module.relative_to(PACKAGE_ROOT)
    return path.parts[0] == "serving" or path == Path("monitoring/metrics.py")


@pytest.fixture
def shared_clock() -> Iterator[SimClock]:
    """The process-wide clock, reset before and after the test."""
    sim_clock.reset()
    yield sim_clock
    sim_clock.reset()


@pytest.mark.unit
def test_now_before_first_event_raises() -> None:
    with pytest.raises(ClockNotStartedError):
        SimClock().now()


@pytest.mark.unit
def test_advance_later_time_moves_clock() -> None:
    clock = SimClock()
    clock.advance(NOON)

    clock.advance(NOON + timedelta(seconds=1))

    assert clock.now() == NOON + timedelta(seconds=1)


@pytest.mark.unit
def test_advance_earlier_time_leaves_now_unchanged() -> None:
    clock = SimClock()
    clock.advance(NOON)

    clock.advance(NOON - timedelta(hours=1))

    assert clock.now() == NOON


@pytest.mark.unit
def test_advance_other_timezone_is_stored_as_utc() -> None:
    clock = SimClock()

    clock.advance(datetime(2019, 1, 1, 7, tzinfo=timezone(timedelta(hours=-5))))

    assert clock.now() == NOON
    assert clock.now().tzinfo is UTC


@pytest.mark.unit
def test_advance_time_without_timezone_raises() -> None:
    with pytest.raises(DataValidationError, match="timezone"):
        SimClock().advance(NOON.replace(tzinfo=None))


@pytest.mark.unit
def test_advance_concurrent_calls_end_at_max() -> None:
    clock = SimClock()
    times = [NOON + timedelta(seconds=second) for second in range(5_000)]
    random.Random(3).shuffle(times)  # noqa: S311 - test order, not cryptography

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(clock.advance, times))

    assert clock.now() == max(times)


@pytest.mark.unit
def test_reset_shared_clock_forgets_time(shared_clock: SimClock) -> None:
    shared_clock.advance(NOON)

    shared_clock.reset()

    with pytest.raises(ClockNotStartedError):
        shared_clock.now()


@pytest.mark.unit
@pytest.mark.parametrize(
    "source",
    [
        "from datetime import datetime\ndatetime.now()",
        "import datetime as dt\ndt.datetime.now(dt.UTC)",
        "import time\ntime.time()",
        "from time import time as read_time\nread_time()",
        "from datetime import datetime\nfield(default_factory=datetime.now)",
        "import pandas as pd\npd.Timestamp.now()",
    ],
)
def test_find_wall_clock_reads_wall_clock_is_reported(source: str) -> None:
    assert len(find_wall_clock_reads(source)) == 1


@pytest.mark.unit
def test_find_wall_clock_reads_other_clocks_are_ignored() -> None:
    source = '"""Not datetime.now()."""\nimport time\ntime.perf_counter()\nclock.now()'

    assert find_wall_clock_reads(source) == []


@pytest.mark.unit
def test_wall_clock_outside_serving_and_metrics_is_absent() -> None:
    offenders = {
        module.relative_to(PACKAGE_ROOT).as_posix(): reads
        for module in PACKAGE_ROOT.rglob("*.py")
        if not may_read_wall_clock(module)
        and (reads := find_wall_clock_reads(module.read_text(encoding="utf-8")))
    }

    assert offenders == {}
