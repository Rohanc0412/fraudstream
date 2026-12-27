"""Tests for the health check of a rollout, with Postgres and Prometheus answering from memory."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, Mock

import pytest

from fraudstream.exceptions import ConfigurationError
from fraudstream.monitoring import rollout_health
from fraudstream.monitoring.rollout_health import (
    COUNT_DECISIONS,
    COUNT_SHADOW,
    StepMetrics,
    StepWindow,
    find_problems,
    load_health_limits,
    measure_step,
)
from fraudstream.training.promotion_gate import load_gate_config

pytestmark = pytest.mark.unit

LIMITS = load_health_limits()
START = datetime(2020, 9, 2, tzinfo=UTC)
WINDOW = StepWindow(START, START + timedelta(days=3), 90)
HEALTHY = StepMetrics(9_000, 1_000, 0.1, 10_000, 0.004, 0.006, 0.04, 0.042, 0.0)
# At the champion's p99 of 40 ms, the increase is the limit that counts, not the ratio.
SLOWEST_P99 = 0.04 + LIMITS.min_p99_increase_seconds


def measure(
    monkeypatch: pytest.MonkeyPatch, errors: float | None = 0.0
) -> tuple[StepMetrics, list[str]]:
    """Measure a window with 900 decisions of the champion, 100 of the challenger, all shadowed."""
    answers = {
        COUNT_DECISIONS: Mock(fetchall=lambda: [("champion", 900, 9), ("challenger", 100, 2)]),
        COUNT_SHADOW: Mock(fetchone=lambda: (1_000, 15)),
    }
    connection, queries = MagicMock(), []
    connection.execute.side_effect = lambda query, _: answers[query]

    def query(_url: str, expression: str) -> float | None:
        queries.append(expression)
        if "scoring_errors_total" in expression:
            return errors
        return 0.06 if "challenger" in expression else 0.04

    monkeypatch.setattr(rollout_health, "query_prometheus", query)
    metrics = measure_step(connection, "http://prometheus", WINDOW, "4")
    asked = {call.args[0]: call.args[1] for call in connection.execute.call_args_list}
    assert asked == {
        COUNT_DECISIONS: (WINDOW.start, WINDOW.end),
        COUNT_SHADOW: (WINDOW.start, WINDOW.end, "4"),
    }
    return metrics, queries


def test_measure_step_uses_every_score_of_challenger_for_its_decline_rate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    metrics, queries = measure(monkeypatch, errors=1.0)

    assert metrics == StepMetrics(900, 100, 0.1, 1_000, 0.01, 0.015, 0.04, 0.06, 1 / 1_001)
    assert all("[90s]" in query for query in queries)
    assert 'kind=~"shadow_scoring|challenger_load"' in queries[-1]


def test_measure_step_without_prometheus_data_is_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    metrics, _ = measure(monkeypatch, errors=None)

    assert metrics.challenger_error_rate is None


def test_find_problems_healthy_step_has_none() -> None:
    assert find_problems(HEALTHY, LIMITS, canary_pct=10) == []


@pytest.mark.parametrize(
    ("changes", "problem"),
    [
        ({"challenger_count": LIMITS.min_decisions - 1}, "too_few_decisions"),
        ({"champion_count": LIMITS.min_decisions - 1}, "too_few_decisions"),
        ({"challenger_error_rate": LIMITS.max_error_rate * 1.01}, "error_rate"),
        ({"challenger_error_rate": None}, "error_rate"),
        ({"challenger_p99_seconds": SLOWEST_P99 * 1.01}, "p99_latency"),
        ({"challenger_p99_seconds": None}, "p99_latency"),
        ({"champion_p99_seconds": None}, "p99_latency"),
        ({"challenger_decline_rate": 0.004 + LIMITS.max_decline_increase * 1.01}, "decline_rate"),
        ({"challenger_decline_rate": None}, "decline_rate"),
    ],
)
def test_find_problems_names_the_value_beyond_its_limit(
    changes: dict[str, float | None], problem: str
) -> None:
    assert find_problems(HEALTHY._replace(**changes), LIMITS, canary_pct=10) == [problem]


def test_find_problems_values_at_limits_pass() -> None:
    metrics = HEALTHY._replace(
        challenger_count=LIMITS.min_decisions,
        challenger_error_rate=LIMITS.max_error_rate,
        challenger_p99_seconds=SLOWEST_P99,
        champion_decline_rate=0.0,
        challenger_decline_rate=LIMITS.max_decline_increase,
    )

    assert find_problems(metrics, LIMITS, canary_pct=10) == []


def test_find_problems_large_ratio_of_small_latencies_passes() -> None:
    # Measured in CI with a healthy challenger: 1.9 times the champion's p99, but only 13 ms more.
    metrics = HEALTHY._replace(champion_p99_seconds=0.0146, challenger_p99_seconds=0.0274)

    assert find_problems(metrics, LIMITS, canary_pct=10) == []


@pytest.mark.parametrize(("ratio", "problems"), [(0.99, []), (1.01, ["p99_latency"])])
def test_find_problems_large_latencies_are_limited_by_ratio(
    ratio: float, problems: list[str]
) -> None:
    metrics = HEALTHY._replace(
        champion_p99_seconds=1.0, challenger_p99_seconds=LIMITS.max_p99_ratio * ratio
    )

    assert find_problems(metrics, LIMITS, canary_pct=10) == problems


@pytest.mark.parametrize(("increase", "problems"), [(0.0035, []), (0.0327, ["decline_rate"])])
def test_find_problems_retraining_passes_and_forced_bad_challenger_fails(
    increase: float, problems: list[str]
) -> None:
    # Measured increases: a model retrained after tactic_shift, and make force-bad-challenger.
    metrics = HEALTHY._replace(challenger_decline_rate=0.004 + increase)

    assert find_problems(metrics, LIMITS, canary_pct=10) == problems


def test_find_problems_fewer_declines_than_champion_pass() -> None:
    metrics = HEALTHY._replace(champion_decline_rate=0.5, challenger_decline_rate=0.0)

    assert find_problems(metrics, LIMITS, canary_pct=10) == []


def test_find_problems_shadow_step_needs_scores_but_no_decisions_or_latency() -> None:
    metrics = HEALTHY._replace(challenger_count=0, challenger_p99_seconds=None)

    assert find_problems(metrics, LIMITS, canary_pct=0) == []
    unscored = metrics._replace(scored_count=LIMITS.min_decisions - 1)
    assert find_problems(unscored, LIMITS, canary_pct=0) == ["too_few_decisions"]


def test_load_health_limits_decline_limit_is_the_one_of_the_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gate_config = load_gate_config()._replace(max_false_decline_increase=0.123)
    monkeypatch.setattr(rollout_health, "load_gate_config", lambda: gate_config)

    assert load_health_limits().max_decline_increase == 0.123


@pytest.mark.parametrize(
    "values",
    [
        "max_p99_ratio: 0, min_p99_increase_seconds: 0, max_error_rate: 0, min_decisions: 1",
        "max_p99_ratio: 1.5, min_p99_increase_seconds: -1, max_error_rate: 0, min_decisions: 1",
        "max_p99_ratio: 1.5, min_p99_increase_seconds: 0, max_error_rate: 1, min_decisions: 1",
        "max_p99_ratio: 1.5, min_p99_increase_seconds: 0, max_error_rate: 0, min_decisions: 0",
    ],
)
def test_load_health_limits_invalid_value_raises(tmp_path: Path, values: str) -> None:
    path = tmp_path / "rollout.yaml"
    path.write_text(f"health_check: {{ {values} }}", encoding="utf-8")

    with pytest.raises(ConfigurationError, match="health_check"):
        load_health_limits(path)
