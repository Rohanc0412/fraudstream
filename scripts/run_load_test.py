"""Measure the running scorer under load, and append the result to the docs.

The modes send the replay split for a fixed time, wait until the scorer has caught up, read the
results from Prometheus and add a row to docs/results.md:

- capacity: how many transactions per second one scorer sustains. The broker takes events far faster
  than the scorer scores them, so the replay pauses while load_test.max_lag of its transactions
  wait. The scorer is always busy, and the latency is mostly time in that queue.
- steady: the latency at a normal load, load_test.steady_rate events per second evenly spaced.
- scale-out: capacity again, with load_test.scale_out_scorers containers in the same consumer group.
  Afterwards one container is left.

Every pass over the split has its own transaction and card IDs. The scorer would skip transactions
that it knows from an earlier replay. Decisions and card states of the test are deleted at the end.

Usage: uv run python -m scripts.run_load_test [--mode capacity|steady|scale-out] [--duration 10m]
[--input PATH] [--profile NAME] [--split NAME] [--results PATH] (needs make scorer)
"""

import argparse
import platform
import re
import subprocess
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import nullcontext
from datetime import date
from itertools import count
from pathlib import Path
from typing import NamedTuple
from uuid import uuid4

import pandas as pd
import yaml

from fraudstream.clients.kafka import (
    create_kafka_admin_client,
    create_kafka_consumer,
    create_kafka_producer,
)
from fraudstream.clients.mlflow import create_mlflow_client
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.clients.redis import create_redis_client
from fraudstream.data.event_models import TransactionEvent
from fraudstream.data.ingest import DEFAULT_OUTPUT_PATH as DEFAULT_INPUT_PATH
from fraudstream.data.time_split import DEFAULT_PROFILE, SPLIT_NAMES, split_by_time
from fraudstream.exceptions import LoadTestError
from fraudstream.features.state_store import RedisStore
from fraudstream.monitoring.metrics import MONITORING_CONFIG_PATH
from fraudstream.registry.model_aliases import CHAMPION, ModelAliases
from fraudstream.settings import Settings
from fraudstream.streaming.scoring_consumer import GROUP_ID
from fraudstream.streaming.topics import TRANSACTIONS, check_topic
from fraudstream.streaming.transaction_replayer import assign_new_ids, build_events, publish_events
from fraudstream.training.train_baseline import load_model_config
from scripts.prometheus_queries import measure, query_prometheus
from scripts.scorer_group import (
    REPO_ROOT,
    TIMEOUT_SECONDS,
    GroupProgress,
    count_working_scorers,
    scaled_scorers,
)

CAPACITY, STEADY, SCALE_OUT = "capacity", "steady", "scale-out"
MODES = (CAPACITY, STEADY, SCALE_OUT)
RESULTS_PATH = REPO_ROOT / "docs" / "results.md"
RESULTS_HEADER = (
    "| Date | Mode | Scorers | Load | Data | Duration | Model version | Events/s | p50 latency "
    "| p99 latency | Peak lag | Recovery | Machine |"
)
SECONDS_PER_UNIT = {"s": 1, "m": 60}
# Prometheus scrapes every 15 s, and a rate over fewer than four samples is rough.
MIN_DURATION_SECONDS = 60
PAUSE_SECONDS = 0.02
# Several scrapes, and the time until Prometheus notices new containers.
READY_SECONDS = 90


class LoadTestConfig(NamedTuple):
    """Limits from config/monitoring.yaml.

    Attributes:
        max_lag: Transactions of the test that may wait at the same time.
        settled_lag: Lag below which the scorer counts as caught up.
        settle_seconds: Longest time for that after the replay.
        steady_rate: Events per second in the mode steady.
        scale_out_scorers: Containers in the mode scale-out.
        max_p99_increase: Largest increase of the p99 over the first steady run in the results.
    """

    max_lag: int
    settled_lag: int
    settle_seconds: float
    steady_rate: float
    scale_out_scorers: int
    max_p99_increase: float


def load_config(path: Path = MONITORING_CONFIG_PATH) -> LoadTestConfig:
    """Read the limits of the load test.

    Args:
        path: YAML file with the section ``load_test``.

    Returns:
        The limits.
    """
    return LoadTestConfig(**yaml.safe_load(path.read_text(encoding="utf-8"))["load_test"])


def parse_duration(text: str) -> int:
    """Read the --duration argument.

    Args:
        text: Whole seconds or minutes, such as ``60s`` or ``10m``.

    Returns:
        The duration in seconds.

    Raises:
        argparse.ArgumentTypeError: If the text has another form or the duration is too short.
    """
    match = re.fullmatch(r"(\d+)([sm])", text)
    seconds = int(match[1]) * SECONDS_PER_UNIT[match[2]] if match else 0
    if seconds < MIN_DURATION_SECONDS:
        raise argparse.ArgumentTypeError(
            f"{text!r} is not a duration of at least {MIN_DURATION_SECONDS}s, such as 90s or 10m"
        )
    return seconds


def repeat_transactions(transactions: pd.DataFrame, token: str) -> Iterator[TransactionEvent]:
    """Go through the transactions again and again, each time with new cards.

    Args:
        transactions: Rows in ts order.
        token: Start of every trans_num, different in each run.

    Yields:
        Events without end.
    """
    for number in count():
        yield from build_events(assign_new_ids(transactions, f"{token}-{number}"))


def limit_backlog(
    events: Iterable[TransactionEvent],
    read_committed: Callable[[], int],
    first_position: int,
    max_lag: int,
    stop_at: float,
    sent: list[TransactionEvent],
) -> Iterator[TransactionEvent]:
    """Pass events on as fast as the scorer allows, until the time is over.

    Args:
        events: Events to send.
        read_committed: Gives the position of the scorer.
        first_position: Position that the scorer has once it has processed all earlier messages.
        max_lag: Number of events that may wait. Events still in the producer's buffer count too.
        stop_at: End of the replay on the monotonic clock.
        sent: Gets every event that is passed on.

    Yields:
        The same events in the same order.
    """
    allowance = 0
    for event in events:
        while allowance <= 0:
            if time.monotonic() >= stop_at:
                return
            allowance = max_lag - (first_position + len(sent) - read_committed())
            if allowance <= 0:
                time.sleep(PAUSE_SECONDS)
        if time.monotonic() >= stop_at:
            return
        allowance -= 1
        sent.append(event)
        yield event


def pace_events(
    events: Iterable[TransactionEvent], rate: float, seconds: float, sent: list[TransactionEvent]
) -> Iterator[TransactionEvent]:
    """Pass events on at a fixed rate, no matter how fast the scorer is.

    Each event has its own due time, so a late one does not delay those after it.

    Args:
        events: Events to send.
        rate: Events per second.
        seconds: Length of the replay, from the first event.
        sent: Gets every event that is passed on.

    Yields:
        The same events in the same order.
    """
    started_at = None
    for number, event in enumerate(events):
        # Not before the first event exists, because preparing the first pass takes a moment.
        started_at = time.monotonic() if started_at is None else started_at
        if number >= rate * seconds:
            return
        time.sleep(max(started_at + number / rate - time.monotonic(), 0))
        sent.append(event)
        yield event


def wait_for_recovery(read_lag: Callable[[], int], config: LoadTestConfig) -> float:
    """Wait after the replay until the scorer has caught up.

    Args:
        read_lag: Gives the consumer lag.
        config: The lag to reach, and the time limit.

    Returns:
        Seconds that it took.

    Raises:
        LoadTestError: If the lag is still too high at the time limit.
    """
    started_at = time.monotonic()
    while (lag := read_lag()) >= config.settled_lag:
        if time.monotonic() - started_at > config.settle_seconds:
            raise LoadTestError(
                f"lag is {lag} after {config.settle_seconds} s instead of below "
                f"{config.settled_lag}"
            )
        time.sleep(PAUSE_SECONDS)
    return time.monotonic() - started_at


def format_latency(seconds: float) -> str:
    """Write a latency in the unit that suits its size.

    Args:
        seconds: The latency.

    Returns:
        Milliseconds below one second, else seconds with two decimals.
    """
    return f"{seconds * 1000:.0f} ms" if seconds < 1 else f"{seconds:.2f} s"


def describe_machine() -> str:
    """Name the hardware that the scorer container sees, and the host's operating system.

    Returns:
        Processor, threads, memory for containers and operating system.
    """
    proc = subprocess.run(
        ["docker", "compose", "exec", "-T", "scorer", "cat", "/proc/cpuinfo", "/proc/meminfo"],  # noqa: S607
        cwd=REPO_ROOT,
        check=True,
        stdout=subprocess.PIPE,
        encoding="utf-8",
        timeout=TIMEOUT_SECONDS,
    ).stdout
    # Processors without this line, such as arm64 ones, are named by their architecture.
    model = re.search(r"^model name\s*:\s*(.+)$", proc, re.MULTILINE)
    threads = len(re.findall(r"^processor\s*:", proc, re.MULTILINE))
    memory = re.search(r"^MemTotal:\s*(\d+) kB$", proc, re.MULTILINE)
    if memory is None:
        raise LoadTestError("the scorer container has no MemTotal in /proc/meminfo")
    return (
        f"{model[1].strip() if model else platform.machine()}, {threads} threads, "
        f"{int(memory[1]) / 1024**2:.1f} GiB for containers, "
        f"{platform.system()} {platform.release()}"
    )


def append_result(path: Path, cells: Sequence[str]) -> None:
    """Add a row at the end of the load test table.

    Args:
        path: Markdown file with a table that starts with RESULTS_HEADER.
        cells: One text per column.

    Raises:
        LoadTestError: If the file has no such table.
    """
    lines = path.read_text(encoding="utf-8").splitlines()
    if RESULTS_HEADER not in lines:
        raise LoadTestError(f"{path} has no table with the columns of the load test")
    end = lines.index(RESULTS_HEADER)
    while end < len(lines) and lines[end].startswith("|"):
        end += 1
    lines.insert(end, f"| {' | '.join(cells)} |")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def delete_test_data(settings: Settings, token: str, sent: Sequence[TransactionEvent]) -> None:
    """Remove what the scorer stored for the test. Its Kafka messages stay until they expire.

    Args:
        settings: Connection settings.
        token: Start of every trans_num of this run.
        sent: Every event of this run.
    """
    with create_postgres_connection(settings) as connection:
        connection.execute("DELETE FROM decisions WHERE starts_with(trans_num, %s)", (token,))
        connection.execute("DELETE FROM shadow_scores WHERE starts_with(trans_num, %s)", (token,))
    with create_redis_client(settings) as client:
        RedisStore(client).delete(
            {event.card_id for event in sent}, [event.trans_num for event in sent]
        )


def check_ready(
    url: str,
    progress: GroupProgress,
    count_working: Callable[[], int],
    scorers: int,
    config: LoadTestConfig,
) -> None:
    """Stop before a test that would measure something else.

    Args:
        url: Base URL of Prometheus.
        progress: Position of the scorers.
        count_working: Gives the number of scorers with partitions.
        scorers: Number of scorers that the test needs.
        config: The lag that counts as caught up.

    Raises:
        LoadTestError: If Redpanda is not scraped, if the number of scorers is wrong, or if they
            still work on older messages.
    """
    if query_prometheus(url, 'min(up{job="redpanda"})', time.time()) != 1:
        raise LoadTestError("Prometheus cannot scrape redpanda; run make up")
    # Only scrapes from now on: a container that was just replaced still counts as up for a while.
    up = 'up{job="scorer"}'
    scraped = f"count({up} == 1 and timestamp({up}) >= {time.time():.3f}) or vector(0)"
    deadline = time.monotonic() + READY_SECONDS
    while (found := (count_working(), query_prometheus(url, scraped, time.time()))) != (
        scorers,
        scorers,
    ):
        if time.monotonic() >= deadline:
            raise LoadTestError(
                f"the test needs {scorers} scorer(s), but {found[0]} have partitions and "
                f"Prometheus scrapes {found[1]:.0f}; run make scorer"
            )
        time.sleep(1)
    lag = progress.read_lag()
    if lag >= config.settled_lag:
        raise LoadTestError(f"the scorer still has {lag} older transactions to process")


def run_load_test(
    mode: str, scorers: int, duration: int, transactions: pd.DataFrame, config: LoadTestConfig
) -> list[str]:
    """Replay transactions, measure, and delete what the test stored.

    Args:
        mode: One of MODES.
        scorers: Number of scorers, which must run already.
        duration: Length of the replay in seconds.
        transactions: Rows to send, in ts order.
        config: The limits.

    Returns:
        The cells from Events/s to Recovery.
    """
    settings = Settings()
    producer = create_kafka_producer(settings)
    check_topic(producer, TRANSACTIONS)
    admin = create_kafka_admin_client(settings)
    consumer = create_kafka_consumer(settings, GROUP_ID)
    token = f"load-{uuid4().hex[:12]}"
    sent: list[TransactionEvent] = []
    progress = GroupProgress(consumer)
    check_ready(
        settings.prometheus_url, progress, lambda: count_working_scorers(admin), scorers, config
    )
    try:
        print(f"{mode}: sending for {duration} s as {token}-*", flush=True)
        events = repeat_transactions(transactions, token)
        if mode == STEADY:
            events = pace_events(events, config.steady_rate, duration, sent)
        else:
            events = limit_backlog(
                events,
                progress.read_committed,
                first_position=progress.read_end(),
                max_lag=config.max_lag,
                stop_at=time.monotonic() + duration,
                sent=sent,
            )
        publish_events(events, producer, TRANSACTIONS, speed=None)
        ended_at = time.time()
        recovery_seconds = wait_for_recovery(progress.read_lag, config)
        result = measure(settings.prometheus_url, duration, ended_at)
    finally:
        try:
            # To the last event, because the scorer would store it again after the deletion.
            wait_for_recovery(progress.read_lag, config._replace(settled_lag=1))
        finally:
            consumer.close()
            delete_test_data(settings, token, sent)
    print(f"sent {len(sent)} transactions", flush=True)
    return [
        f"{result.events_per_second:.0f}",
        format_latency(result.p50_seconds),
        format_latency(result.p99_seconds),
        f"{result.peak_lag:.0f}",
        f"{recovery_seconds:.1f} s",
    ]


def main(arguments: Sequence[str] | None = None) -> None:
    """Run the load test and append its row.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = argparse.ArgumentParser(description="Load test of the scoring consumer.")
    parser.add_argument("--mode", choices=MODES, default=CAPACITY)
    parser.add_argument("--duration", type=parse_duration, default="10m", help="such as 90s or 10m")
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT_PATH)
    parser.add_argument(
        "--profile", default=DEFAULT_PROFILE, help="split boundaries in config/split.yaml"
    )
    parser.add_argument("--split", choices=SPLIT_NAMES, default="replay")
    parser.add_argument("--results", type=Path, default=RESULTS_PATH, help="Markdown file")
    options = parser.parse_args(arguments)

    config = load_config()
    transactions = split_by_time(pd.read_parquet(options.input), options.profile)[options.split]
    champion = ModelAliases(
        create_mlflow_client(Settings()), load_model_config().registered_model_name
    ).get(CHAMPION)
    is_scale_out = options.mode == SCALE_OUT
    scorers = config.scale_out_scorers if is_scale_out else 1
    with scaled_scorers(scorers) if is_scale_out else nullcontext():
        machine = describe_machine()
        measured = run_load_test(options.mode, scorers, options.duration, transactions, config)
    is_steady = options.mode == STEADY
    cells = [
        date.today().isoformat(),
        options.mode,
        str(scorers),
        f"{config.steady_rate:g} per second" if is_steady else f"{config.max_lag} waiting",
        f"`{options.profile}`, `{options.split}`",
        f"{options.duration} s",
        str(champion),
        *measured,
        machine,
    ]
    append_result(options.results, cells)
    print(f"{RESULTS_HEADER}\n| {' | '.join(cells)} |")


if __name__ == "__main__":
    main()
