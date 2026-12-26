"""Give a retrained model more and more of the traffic, then make it the champion.

The retrain trigger starts this Prefect flow after a retraining has passed the promotion gate and
set the alias challenger: shadow mode, then a growing canary share, with a health check between the
steps. It only writes the two rollout keys in Redis and the alias champion; the scorer does the
routing. It upholds the event-time rule: a step lasts a number of days on the SimClock, which
follows the latest decision. Any end other than a promotion gives all traffic back to the champion
and leaves the aliases as they are. Real time counts only for noticing that event time stands still.
Every state change is a row in ``rollout_events``.

Usage: uv run python -m fraudstream.pipelines.rollout_pipeline [--model-name NAME]
"""

import argparse
import math
from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path
from threading import Event
from typing import NamedTuple

import yaml
from prefect import flow, task
from prefect.cache_policies import NO_CACHE

from fraudstream.clients.mlflow import select_server
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.clients.redis import create_redis_client
from fraudstream.exceptions import ConfigurationError, ModelRegistryError
from fraudstream.monitoring.metrics import (
    GATE_BYPASSED,
    NANOSECONDS_PER_SECOND,
    PIPELINE_ERROR,
    ROLLOUT_PORT,
    SCORER_STALLED,
    read_wall_clock_ns,
    serve_rollout_metrics,
    wait_for_last_scrape,
)
from fraudstream.monitoring.rollout_health import (
    HealthLimits,
    StepMetrics,
    StepWindow,
    find_problems,
    load_health_limits,
    measure_step,
)
from fraudstream.pipelines.rollout_events import (
    CANARY,
    PROMOTE,
    SHADOW,
    STOP_REQUESTED,
    Rollout,
    end_without_promotion,
    give_traffic_to_champion,
    read_event_time,
    record_event,
)
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases
from fraudstream.registry.model_loader import GATE_BYPASSED_TAG
from fraudstream.serving.model_router import (
    BUCKET_COUNT,
    ROLLOUT_CONFIG_PATH,
    RolloutControls,
    write_rollout_controls,
)
from fraudstream.settings import Settings
from fraudstream.sim_clock import sim_clock
from fraudstream.training.train_baseline import load_model_config


class RolloutConfig(NamedTuple):
    """Steps of a rollout from config/rollout.yaml.

    Attributes:
        shadow_days: Days of event time in shadow mode.
        canary_pcts: Shares of the challenger, one per step.
        canary_days: Days of event time at each share.
        poll_seconds: Real time between two looks at the decisions table.
        stall_timeout_seconds: Real time without progress in event time after which a canary step
            is rolled back.
    """

    shadow_days: int
    canary_pcts: list[int]
    canary_days: int
    poll_seconds: float
    stall_timeout_seconds: float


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
    durations = (
        *(config.shadow_days, config.canary_days),
        *(config.poll_seconds, config.stall_timeout_seconds),
    )
    if min(durations) <= 0 or not is_rising:
        raise ConfigurationError(
            f"{path} needs steps with durations above 0 and canary_pcts that rise to 100"
        )
    return config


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
def wait_for_event_time(
    rollout: Rollout,
    end: datetime,
    poll_seconds: float,
    stall_timeout_seconds: float | None,
    stop: Event,
) -> str | None:
    """Wait until the scorer has reached an event time.

    Args:
        rollout: The running rollout.
        end: Event time to wait for.
        poll_seconds: Real time between two looks at the decisions table.
        stall_timeout_seconds: Real time without progress after which to give up; None waits on.
        stop: Set it to give up.

    Returns:
        None once the time is reached; else SCORER_STALLED or STOP_REQUESTED.
    """
    latest: datetime | None = None
    advanced_ns = 0
    while not stop.is_set():
        now = read_event_time(rollout)
        if now >= end:
            return None
        if now != latest:
            latest, advanced_ns = now, read_wall_clock_ns()
        elif stall_timeout_seconds is not None:
            stalled_seconds = (read_wall_clock_ns() - advanced_ns) / NANOSECONDS_PER_SECOND
            if stalled_seconds >= stall_timeout_seconds:
                return SCORER_STALLED
        stop.wait(poll_seconds)
    return STOP_REQUESTED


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
def check_health(
    rollout: Rollout, step: Step, metrics: StepMetrics, limits: HealthLimits
) -> str | None:
    """Decide whether the rollout may go on, and record why.

    At 100% the champion decides nothing, so there is nothing to compare: the metrics are recorded
    with the result ``completed``.

    Args:
        rollout: The running rollout.
        step: Step that is over.
        metrics: Its metrics.
        limits: Limits of the health check.

    Returns:
        None if the next step may start; else the first problem. The row has all of them.
    """
    is_compared = step.canary_pct < BUCKET_COUNT
    problems = find_problems(metrics, limits, step.canary_pct) if is_compared else []
    result = "completed" if not is_compared else "failed" if problems else "passed"
    details = {**metrics._asdict(), "problems": problems}
    record_event(rollout, step.name, step.canary_pct, result, details)
    return problems[0] if problems else None


def run_step(
    rollout: Rollout,
    step: Step,
    config: RolloutConfig,
    limits: HealthLimits,
    prometheus_url: str,
    stop: Event,
) -> str | None:
    """Start a step, wait until it is over and check it.

    Args:
        rollout: The running rollout.
        step: Step to run.
        config: How often to look at the decisions, and how long they may stand still.
        limits: Limits of the health check.
        prometheus_url: Base URL of the Prometheus that scrapes the scorers.
        stop: Set it to give up.

    Returns:
        None if the next step may start; else why the rollout must end.
    """
    started_ns = read_wall_clock_ns()
    start = start_step(rollout, step)
    end = start + step.duration
    # In shadow mode the challenger decides nothing, so a standstill is not its doing.
    stall_timeout = config.stall_timeout_seconds if step.name == CANARY else None
    reason = wait_for_event_time(rollout, end, config.poll_seconds, stall_timeout, stop)
    if reason is not None:
        return reason
    elapsed_seconds = math.ceil((read_wall_clock_ns() - started_ns) / NANOSECONDS_PER_SECOND)
    window = StepWindow(start, end, elapsed_seconds)
    metrics = measure(rollout, prometheus_url, window)
    return check_health(rollout, step, metrics, limits)


@task(name="finish_promotion", cache_policy=NO_CACHE)
def finish_promotion(rollout: Rollout, swap_seconds: float, stop: Event) -> None:
    """End the canary after the challenger has become champion.

    Whatever happens here is no rollback, because the alias has moved already.

    Args:
        rollout: The running rollout.
        swap_seconds: Real time after which every scorer has loaded the new champion. Without the
            wait, a canary share of 0 would give the traffic to the old one again.
        stop: Set it to end the wait early.
    """
    try:
        record_event(rollout, PROMOTE, BUCKET_COUNT, "started")
        stop.wait(swap_seconds)
    finally:
        give_traffic_to_champion(rollout, PROMOTE, "promoted")


@flow(name="rollout-pipeline")
def rollout_pipeline(
    model_name: str | None = None, stop: Event | None = None, is_demo: bool = False
) -> bool:
    """Roll out the version behind the alias challenger, step by step.

    Args:
        model_name: Registered model; None uses the one in config/model.yaml.
        stop: Set it to end the rollout without a promotion.
        is_demo: Show a rollback with a version that bypassed the promotion gate. The rollout
            starts with the first canary step, because the shadow step would already stop a bad
            version, and never ends with a promotion.

    Returns:
        Whether the challenger became champion.

    Raises:
        ModelRegistryError: If there is no challenger, it is the champion already, or it bypassed
            the promotion gate and this is no demo.
        ClockNotStartedError: If the scorer has made no decision yet.
    """
    config, limits = load_rollout_config(), load_health_limits()
    model_config, settings = load_model_config(), Settings()
    stop = stop or Event()
    model_name = model_name or model_config.registered_model_name
    client = select_server(settings)
    aliases = ModelAliases(client, model_name)
    version = aliases.get(CHALLENGER)
    if version is None or version == aliases.get(CHAMPION):
        raise ModelRegistryError(f"{model_name} has no {CHALLENGER} that is not {CHAMPION}")
    if not is_demo and GATE_BYPASSED_TAG in client.get_model_version(model_name, version).tags:
        raise ModelRegistryError(f"{model_name} version {version} bypassed the promotion gate")

    steps = [] if is_demo else [Step(SHADOW, 0, timedelta(days=config.shadow_days))]
    steps += [Step(CANARY, pct, timedelta(days=config.canary_days)) for pct in config.canary_pcts]
    with (
        create_postgres_connection(settings) as connection,
        create_redis_client(settings) as redis_client,
    ):
        rollout = Rollout(connection, redis_client, version, sim_clock)
        read_event_time(rollout)  # Without any decision, fail before the first change.
        reason: str | None = None
        try:
            for step in steps:
                reason = run_step(rollout, step, config, limits, settings.prometheus_url, stop)
                if reason is not None:
                    break
            else:
                if is_demo:
                    reason = GATE_BYPASSED
                else:
                    aliases.promote(version)
        except BaseException as error:  # No canary may go on without anyone watching it.
            is_failure = isinstance(error, Exception)  # Ctrl+C is not one.
            end_without_promotion(rollout, PIPELINE_ERROR if is_failure else STOP_REQUESTED)
            raise
        if reason is not None:
            end_without_promotion(rollout, reason)
            return False
        # Twice the interval, so that a look at the aliases that was under way does not count.
        finish_promotion(rollout, 2 * model_config.alias_poll_seconds, stop)
    return True


def roll_out_by_hand(model_name: str, is_demo: bool = False) -> bool:
    """Run one rollout in a process of its own, with its metrics open to Prometheus.

    Args:
        model_name: Registered model whose challenger is rolled out.
        is_demo: Passed on to rollout_pipeline.

    Returns:
        Whether the challenger became champion.

    Raises:
        OSError: If another rollout started by hand is running.
    """
    serve_rollout_metrics(ROLLOUT_PORT)
    try:
        is_promoted = rollout_pipeline(model_name, is_demo=is_demo)
    except Exception:
        wait_for_last_scrape()
        raise
    if not is_promoted:
        wait_for_last_scrape()
    return is_promoted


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
    roll_out_by_hand(parser.parse_args(arguments).model_name)


if __name__ == "__main__":
    main()
