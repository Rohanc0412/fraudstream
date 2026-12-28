"""Tests for the load test runner. No service is contacted."""

import argparse
from itertools import islice
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest

from fraudstream.exceptions import LoadTestError
from fraudstream.streaming.topics import TRANSACTIONS
from fraudstream.streaming.transaction_replayer import build_events
from scripts import run_load_test
from scripts.run_load_test import (
    RESULTS_HEADER,
    LoadTestConfig,
    append_result,
    check_ready,
    describe_machine,
    format_latency,
    limit_backlog,
    load_config,
    pace_events,
    parse_duration,
    repeat_transactions,
    wait_for_recovery,
)

pytestmark = pytest.mark.unit

CONFIG = LoadTestConfig(
    max_lag=10,
    settled_lag=100,
    settle_seconds=60,
    steady_rate=100,
    scale_out_scorers=3,
    max_p99_increase=0.2,
)


class FakeTime:
    """Clock that only sleeping moves."""

    def __init__(self) -> None:
        """Start at zero."""
        self.now = 0.0

    def monotonic(self) -> float:
        """Seconds since the start."""
        return self.now

    def time(self) -> float:
        """The same as Unix time."""
        return self.now

    def sleep(self, seconds: float) -> None:
        """Move the clock."""
        self.now += seconds


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> FakeTime:
    """The clock of the script."""
    clock = FakeTime()
    monkeypatch.setattr(run_load_test, "time", clock)
    return clock


@pytest.mark.parametrize(("text", "seconds"), [("60s", 60), ("10m", 600)])
def test_parse_duration_valid_text_gives_seconds(text: str, seconds: int) -> None:
    assert parse_duration(text) == seconds


@pytest.mark.parametrize("text", ["59s", "10", "1h", "-60s", "1.5m", ""])
def test_parse_duration_invalid_text_raises(text: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError):
        parse_duration(text)


def test_load_config_reads_repository_file() -> None:
    config = load_config()

    assert (config.settled_lag, config.settle_seconds) == (100, 60)
    assert config.max_lag > config.settled_lag
    assert config.steady_rate > 0
    assert 1 < config.scale_out_scorers <= TRANSACTIONS.partitions
    assert 0 < config.max_p99_increase < 1


def test_repeat_transactions_second_pass_has_new_ids(clean: pd.DataFrame) -> None:
    rows = clean.head(20)

    events = list(islice(repeat_transactions(rows, "load-x"), 40))

    assert len({event.trans_num for event in events}) == 40
    assert all(event.trans_num.startswith("load-x-") for event in events)
    first, second = events[:20], events[20:]
    assert not {e.card_id for e in first} & {e.card_id for e in second}
    assert [event.amt for event in first] == [event.amt for event in second]


def test_limit_backlog_slow_scorer_never_has_more_than_max_lag_waiting(
    clean: pd.DataFrame, clock: FakeTime
) -> None:
    sent: list[Any] = []
    position = 500
    waiting = []

    def read_committed() -> int:
        # The scorer handles 100 events per second.
        return min(position + int(clock.now * 100), position + len(sent))

    events = build_events(clean.head(1_000))
    for _ in limit_backlog(events, read_committed, position, 10, stop_at=2, sent=sent):
        waiting.append(position + len(sent) - read_committed())

    assert max(waiting) == 10
    assert len(sent) == pytest.approx(210, abs=5)
    assert clock.now == pytest.approx(2, abs=0.05)


def test_limit_backlog_stopped_scorer_ends_at_deadline(
    clean: pd.DataFrame, clock: FakeTime
) -> None:
    sent: list[Any] = []

    list(limit_backlog(build_events(clean.head(50)), lambda: 0, 0, 10, stop_at=1, sent=sent))

    assert len(sent) == 10
    assert clock.now >= 1


def test_pace_events_sends_at_rate_until_time_is_over(clean: pd.DataFrame, clock: FakeTime) -> None:
    sent: list[Any] = []

    due = [
        clock.now
        for _ in pace_events(build_events(clean.head(1_000)), rate=50, seconds=2, sent=sent)
    ]

    assert len(sent) == 100
    assert due == pytest.approx([number / 50 for number in range(100)])


def test_pace_events_after_delay_returns_to_schedule(clean: pd.DataFrame, clock: FakeTime) -> None:
    due = []
    for number, _ in enumerate(pace_events(build_events(clean.head(100)), 10, 2, [])):
        due.append(clock.now)
        if number == 3:
            clock.sleep(0.5)

    # Events 4 to 7 were due during the delay, so they follow at once.
    assert due[3:10] == pytest.approx([0.3, 0.8, 0.8, 0.8, 0.8, 0.8, 0.9])
    assert len(due) == 20


def test_wait_for_recovery_returns_time_until_lag_is_below_limit(clock: FakeTime) -> None:
    seconds = wait_for_recovery(lambda: 1_000 - int(clock.now * 100), CONFIG)

    assert seconds == pytest.approx(9, abs=0.1)


def test_wait_for_recovery_lag_that_stays_raises_after_limit(clock: FakeTime) -> None:
    with pytest.raises(LoadTestError, match="lag is 100 after 60 s instead of below 100"):
        wait_for_recovery(lambda: 100, CONFIG)

    assert clock.now == pytest.approx(60, abs=0.1)


def make_ready(monkeypatch: pytest.MonkeyPatch, redpanda: float = 1, scraped: float = 3) -> None:
    """Let Prometheus report these targets."""

    def answer(_url: str, expression: str, _at: float) -> float:
        return redpanda if "redpanda" in expression else scraped

    monkeypatch.setattr(run_load_test, "query_prometheus", answer)


def test_check_ready_three_working_scorers_passes(
    monkeypatch: pytest.MonkeyPatch, clock: FakeTime
) -> None:
    make_ready(monkeypatch)
    # The group is still sharing out the partitions at first.
    working = iter([0, 1, 3])

    check_ready("url", SimpleNamespace(read_lag=lambda: 0), lambda: next(working), 3, CONFIG)

    assert clock.now == 2


@pytest.mark.parametrize(
    ("redpanda", "scraped", "working", "lag", "message"),
    [
        (0, 3, 3, 0, "cannot scrape redpanda"),
        (1, 1, 3, 0, "3 have partitions and Prometheus scrapes 1"),
        (1, 3, 1, 0, "1 have partitions and Prometheus scrapes 3"),
        (1, 3, 3, 100, "still has 100"),
    ],
)
def test_check_ready_unusable_scorers_raise(
    monkeypatch: pytest.MonkeyPatch,
    clock: FakeTime,
    redpanda: int,
    scraped: int,
    working: int,
    lag: int,
    message: str,
) -> None:
    make_ready(monkeypatch, redpanda, scraped)

    with pytest.raises(LoadTestError, match=message):
        check_ready("url", SimpleNamespace(read_lag=lambda: lag), lambda: working, 3, CONFIG)

    assert clock.now <= run_load_test.READY_SECONDS


@pytest.mark.parametrize(
    ("seconds", "text"), [(0.0234, "23 ms"), (0.9994, "999 ms"), (7.5, "7.50 s")]
)
def test_format_latency_picks_unit(seconds: float, text: str) -> None:
    assert format_latency(seconds) == text


def test_main_unknown_mode_exits() -> None:
    with pytest.raises(SystemExit):
        run_load_test.main(["--mode", "fast"])


@pytest.mark.parametrize(
    ("cpuinfo", "expected"),
    [("processor\t: 0\nmodel name\t: Fast CPU\n", "Fast CPU"), ("processor\t: 0\n", "arm64")],
)
def test_describe_machine_names_processor_and_memory(
    monkeypatch: pytest.MonkeyPatch, cpuinfo: str, expected: str
) -> None:
    output = SimpleNamespace(stdout=f"{cpuinfo}MemTotal:       16777216 kB\n")
    monkeypatch.setattr(run_load_test.subprocess, "run", lambda *_args, **_options: output)
    monkeypatch.setattr(run_load_test.platform, "machine", lambda: "arm64")

    assert describe_machine().startswith(f"{expected}, 1 threads, 16.0 GiB for containers, ")


def test_append_result_adds_row_at_end_of_its_table(tmp_path: Path) -> None:
    path = tmp_path / "results.md"
    path.write_text(f"# R\n\n{RESULTS_HEADER}\n| --- |\n| old |\n\n## Next\n", encoding="utf-8")

    append_result(path, ["new", "row"])

    expected = f"# R\n\n{RESULTS_HEADER}\n| --- |\n| old |\n| new | row |\n\n## Next\n"
    assert path.read_text(encoding="utf-8") == expected


def test_append_result_without_table_raises(tmp_path: Path) -> None:
    path = tmp_path / "results.md"
    path.write_text("# R\n", encoding="utf-8")

    with pytest.raises(LoadTestError, match="has no table"):
        append_result(path, ["new"])


def test_results_page_has_the_table() -> None:
    assert RESULTS_HEADER in run_load_test.RESULTS_PATH.read_text(encoding="utf-8").splitlines()
