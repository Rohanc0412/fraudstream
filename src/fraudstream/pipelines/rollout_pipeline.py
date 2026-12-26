"""Give a retrained model more and more of the traffic, then make it the champion.

The retrain trigger starts this Prefect flow after a retraining has passed the promotion gate and
set the alias challenger: shadow mode, then a growing canary share, with a health check between the
steps. It only writes the two rollout keys in Redis and the alias champion; the scorer does the
routing. It upholds the event-time rule: a step lasts a number of days on the SimClock, which
follows the latest decision. Any end other than a promotion gives all traffic back to the champion.
Every state change is a row in ``rollout_events``.

Usage: uv run python -m fraudstream.pipelines.rollout_pipeline [--model-name NAME]
"""

import argparse
import math
from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path
from threading import Event
from typing import Final, NamedTuple

import psycopg
import yaml
from prefect import flow, task
from prefect.cache_policies import NO_CACHE
from psycopg.types.json import Jsonb
from redis import Redis

from fraudstream.clients.mlflow import select_server
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.clients.redis import create_redis_client
from fraudstream.exceptions import ConfigurationError, ModelRegistryError
from fraudstream.logging_config import get_logger
from fraudstream.monitoring.metrics import NANOSECONDS_PER_SECOND, read_wall_clock_ns
from fraudstream.monitoring.rollout_health import (
    HealthLimits,
    StepMetrics,
    StepWindow,
    find_problems,
    load_health_limits,
    measure_step,
)
from fraudstream.pipelines.event_time_schedule import read_event_span
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases
from fraudstream.serving.model_router import (
    BUCKET_COUNT,
    ROLLOUT_CONFIG_PATH,
    RolloutControls,
    write_rollout_controls,
)
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock, sim_clock
from fraudstream.training.train_baseline import load_model_config

SHADOW: Final = "shadow"
CANARY: Final = "canary"
PROMOTE: Final = "promote"
STOP: Final = "stop"
CHAMPION_ONLY = RolloutControls(canary_pct=0, is_shadow_on=False)

INSERT_EVENT = """
    INSERT INTO rollout_events (time, model_version, step, pct, metrics, result)
    VALUES (%s, %s, %s, %s, %s, %s)
"""


class RolloutConfig(NamedTuple):
    """Steps of a rollout from config/rollout.yaml.

    Attributes:
        shadow_days: Days of event time in shadow mode.
        canary_pcts: Shares of the challenger, one per step.
        canary_days: Days of event time at each share.
        poll_seconds: Real time between two looks at the decisions table.
    """

    shadow_days: int
    canary_pcts: list[int]
    canary_days: int
    poll_seconds: float


class Step(NamedTuple):
    """One step of a rollout.

    Attributes:
        name: SHADOW or CANARY.
        canary_pct: Share of the transactions that the challenger decides.
        duration: Event time until the health check.
    """

    name: str
    canary_pct: int
    duration: timedelta


class Rollout(NamedTuple):
    """What every step of one rollout needs.

    Attributes:
        connection: Open connection to the database with the decisions and rollout_events tables.
        redis_client: Client for the rollout keys.
        model_version: Version that is rolled out.
        clock: Event-time clock; the decisions advance it.
    """

    connection: psycopg.Connection
    redis_client: "Redis[str]"
    model_version: str
    clock: SimClock


def load_rollout_config(path: Path = ROLLOUT_CONFIG_PATH) -> RolloutConfig:
    """Read the steps of a rollout.

    Args:
        path: YAML file with a ``steps`` mapping.

    Returns:
        The steps.

    Raises:
        ConfigurationError: If a duration is not positive, or the shares do not rise from above 0 to
            exactly 100.
    """
    config = RolloutConfig(**yaml.safe_load(path.read_text(encoding="utf-8"))["steps"])
    pcts = config.canary_pcts
    is_rising = pcts == sorted(set(pcts)) and pcts[:1] > [0] and pcts[-1:] == [BUCKET_COUNT]
    if min(config.shadow_days, config.canary_days, config.poll_seconds) <= 0 or not is_rising:
        raise ConfigurationError(
            f"{path} needs steps with durations above 0 and canary_pcts that rise to 100"
        )
    return config


def read_event_time(rollout: Rollout) -> datetime:
    """Advance the clock to the latest decision.

    Args:
        rollout: The running rollout.

    Returns:
        Event time that the scorer has reached.

    Raises:
        ClockNotStartedError: If there are no decisions yet.
    """
    span = read_event_span(rollout.connection)
    if span is not None:
        rollout.clock.advance(span[1])
    return rollout.clock.now()


def record_event(
    rollout: Rollout,
    step: str,
    canary_pct: int,
    result: str,
    details: dict[str, object] | None = None,
) -> datetime:
    """Add a row to rollout_events.

    Args:
        rollout: The running rollout.
        step: SHADOW, CANARY, PROMOTE or STOP.
        canary_pct: Share of the challenger after the change.
        result: What happened.
        details: Metrics of the step, for the row of a health check.

    Returns:
        Event time of the row.
    """
    now = read_event_time(rollout)
    metrics = None if details is None else Jsonb(details)
    with rollout.connection.transaction():
        rollout.connection.execute(
            INSERT_EVENT, (now, rollout.model_version, step, canary_pct, metrics, result)
        )
    get_logger("rollout_pipeline").info(
        "changed rollout",
        extra={
            "now": now.isoformat(),
            "model_version": rollout.model_version,
            "step": step,
            "canary_pct": canary_pct,
            "result": result,
            "metrics": details,
        },
    )
    return now


def give_traffic_to_champion(rollout: Rollout, step: str, result: str) -> None:
    """Turn the canary and shadow mode off, at the end of every rollout.

    Args:
        rollout: The running rollout.
        step: PROMOTE or STOP.
        result: ``promoted`` or ``stopped``.
    """
    write_rollout_controls(rollout.redis_client, CHAMPION_ONLY)
    record_event(rollout, step, CHAMPION_ONLY.canary_pct, result)


@task(name="start_step", cache_policy=NO_CACHE)
def start_step(rollout: Rollout, step: Step) -> datetime:
    """Set the share of the challenger. Shadow mode is on in every step.

    Args:
        rollout: The running rollout.
        step: Step to start.

    Returns:
        Event time at which the step started. The scorer follows within 100 transactions.
    """
    controls = RolloutControls(step.canary_pct, is_shadow_on=True)
    write_rollout_controls(rollout.redis_client, controls)
    return record_event(rollout, step.name, step.canary_pct, "started")


@task(name="wait_for_event_time", cache_policy=NO_CACHE)
def wait_for_event_time(rollout: Rollout, end: datetime, poll_seconds: float, stop: Event) -> bool:
    """Wait until the scorer has reached an event time.

    Args:
        rollout: The running rollout.
        end: Event time to wait for.
        poll_seconds: Real time between two looks at the decisions table.
        stop: Set it to give up.

    Returns:
        Whether the time was reached; False if told to stop before.
    """
    while not stop.is_set():
        if read_event_time(rollout) >= end:
            return True
        stop.wait(poll_seconds)
    return False


# Retried, because one missed answer of Prometheus says nothing about the challenger.
@task(name="measure", cache_policy=NO_CACHE, retries=3, retry_delay_seconds=5)
def measure(rollout: Rollout, prometheus_url: str, window: StepWindow) -> StepMetrics:
    """Collect the metrics of a step that is over.

    Args:
        rollout: The running rollout.
        prometheus_url: Base URL of the Prometheus that scrapes the scorers.
        window: The part of the stream that the step covers.

    Returns:
        The metrics.
    """
    return measure_step(rollout.connection, prometheus_url, window, rollout.model_version)


@task(name="check_health", cache_policy=NO_CACHE)
def check_health(rollout: Rollout, step: Step, metrics: StepMetrics, limits: HealthLimits) -> bool:
    """Decide whether the rollout may go on, and record why.

    At 100% the champion decides nothing, so there is nothing to compare: the metrics are recorded
    with the result ``completed``.

    Args:
        rollout: The running rollout.
        step: Step that is over.
        metrics: Its metrics.
        limits: Limits of the health check.

    Returns:
        Whether the next step may start.
    """
    is_compared = step.canary_pct < BUCKET_COUNT
    problems = find_problems(metrics, limits, step.canary_pct) if is_compared else []
    result = "completed" if not is_compared else "failed" if problems else "passed"
    details = {**metrics._asdict(), "problems": problems}
    record_event(rollout, step.name, step.canary_pct, result, details)
    return not problems


def run_step(
    rollout: Rollout,
    step: Step,
    limits: HealthLimits,
    prometheus_url: str,
    poll_seconds: float,
    stop: Event,
) -> bool:
    """Start a step, wait until it is over and check it.

    Args:
        rollout: The running rollout.
        step: Step to run.
        limits: Limits of the health check.
        prometheus_url: Base URL of the Prometheus that scrapes the scorers.
        poll_seconds: Real time between two looks at the decisions table.
        stop: Set it to give up.

    Returns:
        Whether the next step may start.
    """
    started_ns = read_wall_clock_ns()
    start = start_step(rollout, step)
    end = start + step.duration
    if not wait_for_event_time(rollout, end, poll_seconds, stop):
        return False
    elapsed_seconds = math.ceil((read_wall_clock_ns() - started_ns) / NANOSECONDS_PER_SECOND)
    window = StepWindow(start, end, elapsed_seconds)
    metrics = measure(rollout, prometheus_url, window)
    return check_health(rollout, step, metrics, limits)


@task(name="promote", cache_policy=NO_CACHE)
def promote(rollout: Rollout, aliases: ModelAliases, swap_seconds: float, stop: Event) -> None:
    """Make the challenger the champion, then end the canary.

    Args:
        rollout: The running rollout.
        aliases: Aliases of the registered model.
        swap_seconds: Real time after which every scorer has loaded the new champion. Without the
            wait, a canary share of 0 would give the traffic to the old one again.
        stop: Set it to end the wait early.
    """
    aliases.promote(rollout.model_version)
    record_event(rollout, PROMOTE, BUCKET_COUNT, "started")
    stop.wait(swap_seconds)
    give_traffic_to_champion(rollout, PROMOTE, "promoted")


@flow(name="rollout-pipeline")
def rollout_pipeline(model_name: str | None = None, stop: Event | None = None) -> bool:
    """Roll out the version behind the alias challenger, step by step.

    Args:
        model_name: Registered model; None uses the one in config/model.yaml.
        stop: Set it to end the rollout without a promotion.

    Returns:
        Whether the challenger became champion.

    Raises:
        ModelRegistryError: If there is no challenger, or it is the champion already.
        ClockNotStartedError: If the scorer has made no decision yet.
    """
    config, limits = load_rollout_config(), load_health_limits()
    model_config, settings = load_model_config(), Settings()
    stop = stop or Event()
    model_name = model_name or model_config.registered_model_name
    aliases = ModelAliases(select_server(settings), model_name)
    version = aliases.get(CHALLENGER)
    if version is None or version == aliases.get(CHAMPION):
        raise ModelRegistryError(f"{model_name} has no {CHALLENGER} that is not {CHAMPION}")

    steps = [Step(SHADOW, 0, timedelta(days=config.shadow_days))]
    steps += [Step(CANARY, pct, timedelta(days=config.canary_days)) for pct in config.canary_pcts]
    with (
        create_postgres_connection(settings) as connection,
        create_redis_client(settings) as redis_client,
    ):
        rollout = Rollout(connection, redis_client, version, sim_clock)
        read_event_time(rollout)  # Without any decision, fail before the first change.
        try:
            for step in steps:
                if not run_step(
                    rollout, step, limits, settings.prometheus_url, config.poll_seconds, stop
                ):
                    give_traffic_to_champion(rollout, STOP, "stopped")
                    return False
            # Twice the interval, so that a look at the aliases that was under way does not count.
            promote(rollout, aliases, 2 * model_config.alias_poll_seconds, stop)
        except BaseException:  # Also Ctrl+C: no canary may go on without anyone watching it.
            give_traffic_to_champion(rollout, STOP, "stopped")
            raise
    return True


def main(arguments: Sequence[str] | None = None) -> None:
    """Roll out the current challenger, for example after an interrupted rollout.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = argparse.ArgumentParser(description="Roll out the challenger step by step.")
    parser.add_argument(
        "--model-name",
        default=load_model_config().registered_model_name,
        help="registered model whose challenger is rolled out; default in config/model.yaml",
    )
    rollout_pipeline(parser.parse_args(arguments).model_name)


if __name__ == "__main__":
    main()
