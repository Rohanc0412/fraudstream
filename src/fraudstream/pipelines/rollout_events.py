"""Change who gets the traffic during a rollout, and record every change.

The rollout pipeline calls this at the start and end of each step. Every rollout ends with
give_traffic_to_champion, whether it promotes, is stopped or is rolled back. The rows of
``rollout_events`` carry event time, taken from the latest decision.
"""

from datetime import datetime
from typing import Final, NamedTuple

import psycopg
from psycopg.types.json import Jsonb
from redis import Redis

from fraudstream.logging_config import get_logger
from fraudstream.monitoring.metrics import ROLLBACKS
from fraudstream.pipelines.event_time_schedule import read_event_span
from fraudstream.serving.model_router import RolloutControls, write_rollout_controls
from fraudstream.sim_clock import SimClock

SHADOW: Final = "shadow"
CANARY: Final = "canary"
PROMOTE: Final = "promote"
STOP: Final = "stop"
# Why a step ended if someone stopped the rollout. That is no rollback, so it is not counted.
STOP_REQUESTED: Final = "stop_requested"
CHAMPION_ONLY = RolloutControls(canary_pct=0, is_shadow_on=False)

INSERT_EVENT = """
    INSERT INTO rollout_events (time, model_version, step, pct, metrics, result, reason)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
"""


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
    reason: str | None = None,
) -> datetime:
    """Add a row to rollout_events.

    Args:
        rollout: The running rollout.
        step: SHADOW, CANARY, PROMOTE or STOP.
        canary_pct: Share of the challenger after the change.
        result: What happened.
        details: Metrics of the step, for the row of a health check.
        reason: Why the rollout was rolled back, for the row of a rollback.

    Returns:
        Event time of the row.
    """
    now = read_event_time(rollout)
    metrics = None if details is None else Jsonb(details)
    with rollout.connection.transaction():
        rollout.connection.execute(
            INSERT_EVENT, (now, rollout.model_version, step, canary_pct, metrics, result, reason)
        )
    get_logger("rollout_pipeline").info(
        "changed rollout",
        extra={
            "now": now.isoformat(),
            "model_version": rollout.model_version,
            "step": step,
            "canary_pct": canary_pct,
            "result": result,
            "reason": reason,
            "metrics": details,
        },
    )
    return now


def give_traffic_to_champion(
    rollout: Rollout, step: str, result: str, reason: str | None = None
) -> None:
    """Turn the canary and shadow mode off, at the end of every rollout.

    Args:
        rollout: The running rollout.
        step: PROMOTE or STOP.
        result: ``promoted``, ``stopped`` or ``rolled_back``.
        reason: Why it was rolled back, one of ROLLBACK_REASONS.
    """
    write_rollout_controls(rollout.redis_client, CHAMPION_ONLY)
    # Before the row, so that a rollback also counts while Postgres is away.
    if reason is not None:
        ROLLBACKS.labels(reason).inc()
    record_event(rollout, step, CHAMPION_ONLY.canary_pct, result, reason=reason)


def end_without_promotion(rollout: Rollout, reason: str) -> None:
    """Give all traffic to the champion and say why. The aliases stay as they are.

    Args:
        rollout: The running rollout.
        reason: STOP_REQUESTED or one of ROLLBACK_REASONS.
    """
    if reason == STOP_REQUESTED:
        give_traffic_to_champion(rollout, STOP, "stopped")
    else:
        give_traffic_to_champion(rollout, STOP, "rolled_back", reason)
