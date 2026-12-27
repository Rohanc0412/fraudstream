"""Compare the challenger with the champion over one step of a rollout.

The rollout pipeline calls this at the end of each step. Decline rates come from Postgres, because
only the tables have event time and the decisions of shadow mode. Latency and errors come from the
scorer's metrics in Prometheus. The limit for the decline rate is the one of the promotion gate, so
both stages agree on how many customers a model may turn away.
"""

from datetime import datetime
from pathlib import Path
from typing import NamedTuple

import psycopg
import yaml

from fraudstream.exceptions import ConfigurationError
from fraudstream.monitoring.metrics import (
    CHALLENGER_LOAD,
    DECLINE_RATE,
    ERROR_RATE,
    P99_LATENCY,
    SHADOW_SCORING,
    TOO_FEW_DECISIONS,
    query_prometheus,
)
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION
from fraudstream.serving.model_router import ROLLOUT_CONFIG_PATH
from fraudstream.training.promotion_gate import load_gate_config

COUNT_DECISIONS = """
    SELECT model_role, count(*), count(*) FILTER (WHERE decision = 'decline')
    FROM decisions
    WHERE ts > %s AND ts <= %s
    GROUP BY model_role
"""
# Shadow mode is on in every step, so this covers all transactions of the window, also those that
# the challenger decided. At a share of 10%, its own decisions alone would be too few for a rate.
COUNT_SHADOW = """
    SELECT count(*), count(*) FILTER (WHERE decision = 'decline')
    FROM shadow_scores
    WHERE ts > %s AND ts <= %s AND model_version = %s
"""
P99_QUERY = (
    "histogram_quantile(0.99, sum by (le) "
    '(increase(event_to_decision_seconds_bucket{{model_role="{role}"}}[{seconds}s])))'
)
# An error that the champion causes stops the scorer, so only the challenger has a rate.
CHALLENGER_ERRORS = (
    f'sum(increase(scoring_errors_total{{{{kind=~"{SHADOW_SCORING}|{CHALLENGER_LOAD}"}}}}'
    "[{seconds}s]))"
)


class HealthLimits(NamedTuple):
    """Limits of the health check.

    Attributes:
        max_p99_ratio: Largest p99 latency of the challenger relative to the champion's.
        min_p99_increase_seconds: How far the challenger's p99 must also be above the champion's to
            count as a problem.
        max_error_rate: Largest share of transactions on which the challenger may fail.
        min_decisions: Fewest transactions per model.
        max_decline_increase: How far the challenger's decline rate may be above the champion's; the
            max_false_decline_increase of the promotion gate.
    """

    max_p99_ratio: float
    min_p99_increase_seconds: float
    max_error_rate: float
    min_decisions: int
    max_decline_increase: float


class StepWindow(NamedTuple):
    """The part of the stream that a step covers.

    Attributes:
        start: Event time at which the step started, excluded.
        end: Event time at which it ended, included.
        elapsed_seconds: Real time it took; only for the queries of latency and errors.
    """

    start: datetime
    end: datetime
    elapsed_seconds: int


class StepMetrics(NamedTuple):
    """What the health check compares. None means unknown.

    Attributes:
        champion_count: Transactions that the champion decided.
        challenger_count: Transactions that the challenger decided.
        challenger_share: Share of all decisions that the challenger made.
        scored_count: Transactions that the challenger scored, whether it decided them or not.
        champion_decline_rate: Share of its decisions in which the champion declined.
        challenger_decline_rate: Share of the scored transactions that the challenger declined or
            would have declined.
        champion_p99_seconds: p99 of the time from sending to decision for the champion.
        challenger_p99_seconds: The same for the challenger; None in the shadow step, where it
            decides nothing.
        challenger_error_rate: Errors caused by the challenger per transaction it should score.
    """

    champion_count: int
    challenger_count: int
    challenger_share: float | None
    scored_count: int
    champion_decline_rate: float | None
    challenger_decline_rate: float | None
    champion_p99_seconds: float | None
    challenger_p99_seconds: float | None
    challenger_error_rate: float | None


def load_health_limits(path: Path = ROLLOUT_CONFIG_PATH) -> HealthLimits:
    """Read the limits of the health check.

    Args:
        path: YAML file with a ``health_check`` mapping.

    Returns:
        The limits, with the decline limit of the promotion gate.

    Raises:
        ConfigurationError: If a ratio or count is not positive, the latency increase is negative,
            or the error rate is not from 0 to below 1.
    """
    values = yaml.safe_load(path.read_text(encoding="utf-8"))["health_check"]
    limits = HealthLimits(
        **values, max_decline_increase=load_gate_config().max_false_decline_increase
    )
    is_valid = (
        min(limits.max_p99_ratio, limits.min_decisions) > 0
        and limits.min_p99_increase_seconds >= 0
        and 0 <= limits.max_error_rate < 1
    )
    if not is_valid:
        raise ConfigurationError(
            f"{path} needs health_check values above 0, a min_p99_increase_seconds of at least 0"
            " and a max_error_rate from 0 to below 1"
        )
    return limits


def measure_step(
    connection: psycopg.Connection,
    prometheus_url: str,
    window: StepWindow,
    challenger_version: str,
) -> StepMetrics:
    """Collect the metrics of a step that is over.

    Args:
        connection: Open connection to the database with the decisions and shadow_scores tables.
        prometheus_url: Base URL of the Prometheus that scrapes the scorers.
        window: The part of the stream to measure.
        challenger_version: Version that is rolled out.

    Returns:
        The metrics.

    Raises:
        OSError: If Prometheus does not answer.
    """
    period = (window.start, window.end)
    with connection.transaction():
        rows = connection.execute(COUNT_DECISIONS, period).fetchall()
        shadow = connection.execute(COUNT_SHADOW, (*period, challenger_version)).fetchone()
    by_role = {role: (count, declined) for role, count, declined in rows}
    champion, challenger = (by_role.get(role, (0, 0)) for role in (CHAMPION, CHALLENGER))
    scored_count, scored_declines = shadow or (0, 0)

    seconds = window.elapsed_seconds
    champion_p99, challenger_p99 = (
        query_prometheus(prometheus_url, P99_QUERY.format(role=role, seconds=seconds))
        for role in (CHAMPION, CHALLENGER)
    )
    errors = query_prometheus(prometheus_url, CHALLENGER_ERRORS.format(seconds=seconds))
    return StepMetrics(
        champion_count=champion[0],
        challenger_count=challenger[0],
        challenger_share=_divide(challenger[0], champion[0] + challenger[0]),
        scored_count=scored_count,
        champion_decline_rate=_divide(champion[1], champion[0]),
        challenger_decline_rate=_divide(scored_declines, scored_count),
        champion_p99_seconds=champion_p99,
        challenger_p99_seconds=challenger_p99,
        challenger_error_rate=None if errors is None else _divide(errors, errors + scored_count),
    )


def find_problems(metrics: StepMetrics, limits: HealthLimits, canary_pct: int) -> list[str]:
    """Compare the metrics of a step with the limits.

    Args:
        metrics: Output of measure_step.
        limits: Limits of the health check.
        canary_pct: Share of the step; 0 is the shadow step, which has no latency to compare.

    Returns:
        Every reason against the next step: ``too_few_decisions``, ``error_rate``, ``p99_latency``
        and ``decline_rate``. A value that is needed but unknown counts as a problem, so a rollout
        never goes on unchecked.
    """
    # In the shadow step, the challenger is meant to decide nothing.
    challenger_count = metrics.scored_count if canary_pct == 0 else metrics.challenger_count
    is_enough = min(metrics.champion_count, challenger_count) >= limits.min_decisions
    is_healthy = {
        TOO_FEW_DECISIONS: is_enough,
        ERROR_RATE: metrics.challenger_error_rate is not None
        and metrics.challenger_error_rate <= limits.max_error_rate,
        P99_LATENCY: canary_pct == 0
        or (
            metrics.champion_p99_seconds is not None
            and metrics.challenger_p99_seconds is not None
            and metrics.challenger_p99_seconds
            <= max(  # Over both limits, because a ratio of two small p99s is mostly noise.
                limits.max_p99_ratio * metrics.champion_p99_seconds,
                metrics.champion_p99_seconds + limits.min_p99_increase_seconds,
            )
        ),
        DECLINE_RATE: metrics.champion_decline_rate is not None
        and metrics.challenger_decline_rate is not None
        and metrics.challenger_decline_rate - metrics.champion_decline_rate
        <= limits.max_decline_increase,
    }
    return [name for name, is_met in is_healthy.items() if not is_met]


def _divide(part: float, whole: float) -> float | None:
    return part / whole if whole else None
