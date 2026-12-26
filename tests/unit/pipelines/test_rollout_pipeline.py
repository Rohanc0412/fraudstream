"""Tests for the rollout flow with fake metrics, a fake Redis and Postgres and MLflow in memory."""

from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event
from typing import Any, Self
from unittest.mock import Mock, call

import pytest
from fakeredis import FakeRedis

from fraudstream.exceptions import ClockNotStartedError, ConfigurationError, ModelRegistryError
from fraudstream.monitoring import metrics
from fraudstream.monitoring.rollout_health import StepMetrics, load_health_limits
from fraudstream.pipelines import rollout_pipeline as pipeline
from fraudstream.pipelines.event_time_schedule import SELECT_EVENT_SPAN
from fraudstream.pipelines.rollout_events import INSERT_EVENT
from fraudstream.pipelines.rollout_pipeline import load_rollout_config
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION
from fraudstream.registry.model_loader import GATE_BYPASSED_TAG
from fraudstream.serving.model_router import read_rollout_controls
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("prefect_server")]

START = datetime(2020, 9, 2, tzinfo=UTC)
HALF_DAY = timedelta(hours=12)
CONFIG = load_rollout_config()
LIMITS = load_health_limits()
HEALTHY = StepMetrics(9_000, 1_000, 0.1, 10_000, 0.004, 0.006, 0.04, 0.042, 0.0)
TOO_MANY_DECLINES = HEALTHY._replace(challenger_decline_rate=0.5)
BREACHES = {
    "too_few_decisions": HEALTHY._replace(challenger_count=LIMITS.min_decisions - 1),
    "error_rate": HEALTHY._replace(challenger_error_rate=LIMITS.max_error_rate * 2),
    "p99_latency": HEALTHY._replace(challenger_p99_seconds=0.04 * LIMITS.max_p99_ratio * 2),
    "decline_rate": TOO_MANY_DECLINES,
}


def count_rollbacks() -> dict[str, float]:
    """Rollbacks so far, by reason, without the reasons that never occurred."""
    return {
        sample.labels["reason"]: sample.value
        for metric in metrics.ROLLBACKS.collect()
        for sample in metric.samples
        if sample.name == "rollbacks_total" and sample.value > 0
    }


class World:
    """The services around the rollout. Event time moves half a day at every look at it."""

    def __init__(self) -> None:
        """Start with champion 3, challenger 4 and all traffic at the champion."""
        self.now: datetime | None = START
        self.stalls_at: datetime | None = None
        self.events: list[tuple[Any, ...]] = []
        self.controls_at_event: list[tuple[int, bool]] = []
        self.redis = FakeRedis(decode_responses=True)
        self.aliases = {CHAMPION: "3", CHALLENGER: "4"}
        self.version_tags: dict[str, str] = {}
        self.registry = Mock()
        self.registry.get_model_version.side_effect = lambda *_: Mock(tags=self.version_tags)
        self.registry.get_registered_model.side_effect = lambda _: Mock(aliases=self.aliases)
        self.registry.set_registered_model_alias.side_effect = lambda _, alias, version: (
            self.aliases.update({alias: version})
        )

    def __enter__(self) -> Self:
        """Open the connection."""
        return self

    def __exit__(self, *_: object) -> None:
        """Close the connection."""

    def transaction(self) -> nullcontext[None]:
        """No transactions."""
        return nullcontext()

    def execute(self, query: str, parameters: tuple[Any, ...] = ()) -> Mock:
        """Run a query."""
        if query == INSERT_EVENT:
            self.events.append(parameters)
            self.controls_at_event.append(read_rollout_controls(self.redis))
            return Mock()
        assert query == SELECT_EVENT_SPAN
        if self.now is None:
            return Mock(fetchone=lambda: (None, None))
        if self.stalls_at is None or self.now < self.stalls_at:
            self.now += HALF_DAY
        latest = self.now
        return Mock(fetchone=lambda: (START, latest))

    def steps(self) -> list[tuple[str, int, str]]:
        """Step, share and result of every row."""
        return [(step, pct, result) for _, _, step, pct, _, result, _ in self.events]


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch, settings: Settings) -> World:
    """Services that the flow finds instead of the real ones."""
    world = World()
    metrics.ROLLBACKS.clear()
    monkeypatch.setattr(pipeline, "Settings", lambda: settings)
    monkeypatch.setattr(pipeline, "select_server", lambda _: world.registry)
    monkeypatch.setattr(pipeline, "create_postgres_connection", lambda _: world)
    monkeypatch.setattr(pipeline, "create_redis_client", lambda _: world.redis)
    monkeypatch.setattr(pipeline, "sim_clock", SimClock())
    monkeypatch.setattr(
        pipeline, "load_rollout_config", lambda: CONFIG._replace(poll_seconds=0.001)
    )
    # Real time stands still, so only the tests of a stall reach the timeout.
    monkeypatch.setattr(pipeline, "read_wall_clock_ns", lambda: 0)
    model_config = pipeline.load_model_config()._replace(alias_poll_seconds=0.001)
    monkeypatch.setattr(pipeline, "load_model_config", lambda: model_config)
    return world


def use_metrics(monkeypatch: pytest.MonkeyPatch, *answers: object) -> Mock:
    """Give each step the next metrics."""
    measure_step = Mock(side_effect=answers)
    monkeypatch.setattr(pipeline, "measure_step", measure_step)
    return measure_step


def test_rollout_healthy_path_ends_promoted_with_steps_in_order(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    use_metrics(monkeypatch, *[HEALTHY] * 4)

    is_promoted = pipeline.rollout_pipeline("watched")

    assert is_promoted
    assert world.steps() == [
        ("shadow", 0, "started"),
        ("shadow", 0, "passed"),
        ("canary", 10, "started"),
        ("canary", 10, "passed"),
        ("canary", 50, "started"),
        ("canary", 50, "passed"),
        ("canary", 100, "started"),
        ("canary", 100, "completed"),
        ("promote", 100, "started"),
        ("promote", 0, "promoted"),
    ]
    assert world.aliases[CHAMPION] == "4"
    assert read_rollout_controls(world.redis) == (0, False)
    # What the scorer reads is what the rows say; shadow mode stays on until the end.
    assert world.controls_at_event == [
        *((pct, True) for _, pct, _ in world.steps()[:-1]),
        (0, False),
    ]
    assert {version for _, version, *_ in world.events} == {"4"}


def test_rollout_steps_last_their_days_in_event_time(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    measure_step = use_metrics(monkeypatch, *[HEALTHY] * 4)

    pipeline.rollout_pipeline("watched")

    started = [time for time, *_, result, _ in world.events if result == "started"]
    checked = [time for time, *_, result, _ in world.events if result in {"passed", "completed"}]
    days = [CONFIG.shadow_days, *[CONFIG.canary_days] * 3]
    windows = [call.args[2] for call in measure_step.call_args_list]
    expected = [
        (start, start + timedelta(days=length))
        for start, length in zip(started[:4], days, strict=True)
    ]
    assert [(window.start, window.end) for window in windows] == expected
    assert all(time >= end for time, (_, end) in zip(checked, expected, strict=True))


@pytest.mark.parametrize("healthy_steps", [0, 1, 2])
def test_rollout_failed_check_gives_traffic_back_to_champion(
    world: World, monkeypatch: pytest.MonkeyPatch, healthy_steps: int
) -> None:
    use_metrics(monkeypatch, *[HEALTHY] * healthy_steps, TOO_MANY_DECLINES)

    is_promoted = pipeline.rollout_pipeline("watched")

    assert not is_promoted
    assert [result for *_, result in world.steps()[-2:]] == ["failed", "rolled_back"]
    assert world.steps()[-1] == ("stop", 0, "rolled_back")
    details = world.events[-2][4].obj
    assert details["problems"] == ["decline_rate"]
    assert details["challenger_decline_rate"] == 0.5
    assert world.aliases[CHAMPION] == "3"
    assert read_rollout_controls(world.redis) == (0, False)


@pytest.mark.parametrize("reason", BREACHES)
def test_rollout_each_limit_breach_rolls_back_with_its_reason(
    world: World, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    use_metrics(monkeypatch, HEALTHY, BREACHES[reason])

    is_promoted = pipeline.rollout_pipeline("watched")

    failed, rolled_back = world.events[-2:]
    assert not is_promoted
    assert world.steps()[-2:] == [("canary", 10, "failed"), ("stop", 0, "rolled_back")]
    assert (failed[-1], rolled_back[-1]) == (None, reason)
    # The next look at the event time already finds the champion alone.
    assert rolled_back[0] - failed[0] == HALF_DAY
    assert world.controls_at_event[-1] == (0, False)
    assert world.aliases == {CHAMPION: "3", CHALLENGER: "4"}
    assert count_rollbacks() == {reason: 1}


def test_rollout_several_breaches_count_once_with_the_first_reason(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    use_metrics(monkeypatch, TOO_MANY_DECLINES._replace(scored_count=1))

    pipeline.rollout_pipeline("watched")

    assert world.events[-1][-1] == "too_few_decisions"
    assert world.events[-2][4].obj["problems"] == ["too_few_decisions", "decline_rate"]
    assert count_rollbacks() == {"too_few_decisions": 1}


def test_rollout_stalled_canary_rolls_back_after_timeout(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    use_metrics(monkeypatch, HEALTHY)
    world.stalls_at = START + timedelta(days=CONFIG.shadow_days + 2)
    looks: list[int] = []

    def read_clock() -> int:
        # One second of real time per look, from the first one.
        looks.append(len(looks))
        return int(looks[-1] * metrics.NANOSECONDS_PER_SECOND)

    monkeypatch.setattr(pipeline, "read_wall_clock_ns", read_clock)

    is_promoted = pipeline.rollout_pipeline("watched")

    assert not is_promoted
    assert world.steps()[-2:] == [("canary", 10, "started"), ("stop", 0, "rolled_back")]
    assert world.events[-1][-1] == "scorer_stalled"
    assert len(looks) > CONFIG.stall_timeout_seconds
    assert world.aliases == {CHAMPION: "3", CHALLENGER: "4"}
    assert read_rollout_controls(world.redis) == (0, False)
    assert count_rollbacks() == {"scorer_stalled": 1}


@pytest.mark.parametrize("pause_seconds", [0.9, 1.0])
def test_wait_for_event_time_measures_pause_from_last_progress(
    monkeypatch: pytest.MonkeyPatch, pause_seconds: float
) -> None:
    timeout = 100.0
    is_too_long = pause_seconds == 1.0
    # Event time moves at the first two looks and at the last; the third is within the pause.
    times = iter([START, START + HALF_DAY, START + HALF_DAY, START + 2 * HALF_DAY])
    clock = iter([0.0, 50.0, 50.0 + pause_seconds * timeout])
    monkeypatch.setattr(pipeline, "read_event_time", lambda _: next(times))
    monkeypatch.setattr(
        pipeline,
        "read_wall_clock_ns",
        lambda: next(clock) * metrics.NANOSECONDS_PER_SECOND,
    )
    end = START + 2 * HALF_DAY

    reason = pipeline.wait_for_event_time.fn(Mock(), end, 0.001, timeout, Event())

    assert reason == ("scorer_stalled" if is_too_long else None)


def test_rollout_stalled_shadow_step_waits(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.stalls_at = START + timedelta(days=1)
    stop, looks = Event(), []

    def read_clock() -> int:
        return int(len(looks) * CONFIG.stall_timeout_seconds * metrics.NANOSECONDS_PER_SECOND)

    def stop_after_five(rollout: Any) -> datetime:
        looks.append(rollout)
        if len(looks) == 5:
            stop.set()
        return START

    monkeypatch.setattr(pipeline, "read_wall_clock_ns", read_clock)
    monkeypatch.setattr(pipeline, "read_event_time", stop_after_five)

    pipeline.rollout_pipeline("watched", stop)

    assert len(looks) == 5
    assert world.steps() == [("shadow", 0, "started"), ("stop", 0, "stopped")]


def test_rollout_told_to_stop_gives_traffic_back_to_champion(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    stop = Event()

    def stop_after_shadow(*_: object) -> StepMetrics:
        stop.set()
        return HEALTHY

    monkeypatch.setattr(pipeline, "measure_step", stop_after_shadow)

    is_promoted = pipeline.rollout_pipeline("watched", stop)

    assert not is_promoted
    assert world.steps()[-2:] == [("canary", 10, "started"), ("stop", 0, "stopped")]
    assert count_rollbacks() == {}
    assert world.aliases[CHAMPION] == "3"
    assert read_rollout_controls(world.redis) == (0, False)


@pytest.mark.parametrize(
    ("error", "result", "reason"),
    [
        (RuntimeError("Postgres is away"), "rolled_back", "pipeline_error"),
        (KeyboardInterrupt(), "stopped", None),
    ],
)
def test_rollout_error_gives_traffic_back_to_champion_and_raises(
    world: World,
    monkeypatch: pytest.MonkeyPatch,
    error: BaseException,
    result: str,
    reason: str | None,
) -> None:
    use_metrics(monkeypatch, HEALTHY, HEALTHY)
    monkeypatch.setattr(pipeline, "check_health", Mock(side_effect=[None, error]))

    with pytest.raises(type(error)):
        pipeline.rollout_pipeline("watched")

    assert world.steps()[-1] == ("stop", 0, result)
    assert world.events[-1][-1] == reason
    assert count_rollbacks() == ({} if reason is None else {reason: 1})
    assert world.aliases[CHAMPION] == "3"
    assert read_rollout_controls(world.redis) == (0, False)


def test_rollout_error_while_postgres_is_away_still_counts_rollback(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    def lose_postgres(*_: object) -> None:
        monkeypatch.setattr(world, "transaction", Mock(side_effect=ConnectionError))
        raise RuntimeError

    monkeypatch.setattr(pipeline, "measure_step", lose_postgres)
    monkeypatch.setattr(pipeline, "measure", pipeline.measure.with_options(retries=0))

    with pytest.raises(ConnectionError):
        pipeline.rollout_pipeline("watched")

    assert read_rollout_controls(world.redis) == (0, False)
    assert count_rollbacks() == {"pipeline_error": 1}


def test_rollout_error_after_alias_moved_is_no_rollback(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    use_metrics(monkeypatch, *[HEALTHY] * 4)
    record_event = pipeline.record_event

    def fail_at_promotion(rollout: Any, step: str, *arguments: Any) -> datetime:
        if step == "promote":
            raise RuntimeError
        return record_event(rollout, step, *arguments)

    monkeypatch.setattr(pipeline, "record_event", fail_at_promotion)

    with pytest.raises(RuntimeError):
        pipeline.rollout_pipeline("watched")

    assert world.aliases[CHAMPION] == "4"
    assert world.steps()[-1] == ("promote", 0, "promoted")
    assert read_rollout_controls(world.redis) == (0, False)
    assert count_rollbacks() == {}


def test_rollout_demo_starts_with_canary_and_never_promotes(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.version_tags = {GATE_BYPASSED_TAG: "true"}
    use_metrics(monkeypatch, *[HEALTHY] * 3)

    is_promoted = pipeline.rollout_pipeline("watched", is_demo=True)

    assert not is_promoted
    assert world.steps()[0] == ("canary", 10, "started")
    assert world.steps()[-1] == ("stop", 0, "rolled_back")
    assert world.events[-1][-1] == "gate_bypassed"
    assert world.aliases == {CHAMPION: "3", CHALLENGER: "4"}


def test_rollout_of_version_that_bypassed_gate_raises_and_changes_nothing(world: World) -> None:
    world.version_tags = {GATE_BYPASSED_TAG: "true"}

    with pytest.raises(ModelRegistryError, match="version 4 bypassed the promotion gate"):
        pipeline.rollout_pipeline("watched")

    assert world.events == []
    assert world.redis.keys() == []


@pytest.mark.parametrize("aliases", [{CHAMPION: "3"}, {CHAMPION: "4", CHALLENGER: "4"}])
def test_rollout_without_new_challenger_raises_and_changes_nothing(
    world: World, aliases: dict[str, str]
) -> None:
    world.aliases = aliases

    with pytest.raises(ModelRegistryError, match="watched has no challenger"):
        pipeline.rollout_pipeline("watched")

    assert world.events == []
    assert world.redis.keys() == []


def test_rollout_without_any_decision_raises_and_changes_nothing(world: World) -> None:
    world.now = None

    with pytest.raises(ClockNotStartedError):
        pipeline.rollout_pipeline("watched")

    assert world.events == []
    assert world.redis.keys() == []


def test_main_rolls_out_the_named_model(monkeypatch: pytest.MonkeyPatch) -> None:
    flow, serve = Mock(return_value=True), Mock()
    monkeypatch.setattr(pipeline, "rollout_pipeline", flow)
    monkeypatch.setattr(pipeline, "serve_rollout_metrics", serve)

    pipeline.main(["--model-name", "other"])

    flow.assert_called_once_with("other", is_demo=False)
    assert serve.call_args == call(metrics.ROLLOUT_PORT)


@pytest.mark.parametrize(
    ("outcome", "is_awaited"),
    [(True, False), (False, True), (RuntimeError(), True), (KeyboardInterrupt(), False)],
)
def test_roll_out_by_hand_lets_prometheus_read_a_rollback(
    monkeypatch: pytest.MonkeyPatch, outcome: bool | BaseException, is_awaited: bool
) -> None:
    wait = Mock()
    monkeypatch.setattr(pipeline, "rollout_pipeline", Mock(side_effect=[outcome]))
    monkeypatch.setattr(pipeline, "serve_rollout_metrics", Mock())
    monkeypatch.setattr(pipeline, "wait_for_last_scrape", wait)

    if isinstance(outcome, BaseException):
        with pytest.raises(type(outcome)):
            pipeline.roll_out_by_hand("watched")
    else:
        assert pipeline.roll_out_by_hand("watched") is outcome

    assert wait.called is is_awaited


def test_load_rollout_config_project_steps_follow_the_design() -> None:
    assert CONFIG.shadow_days == 3
    assert CONFIG.canary_pcts == [10, 50, 100]


@pytest.mark.parametrize(
    ("days", "pcts"),
    [(0, "[10, 100]"), (3, "[]"), (3, "[50, 10, 100]"), (3, "[0, 100]"), (3, "[10, 50]")],
)
def test_load_rollout_config_invalid_steps_raise(tmp_path: Path, days: int, pcts: str) -> None:
    path = tmp_path / "rollout.yaml"
    path.write_text(
        f"steps: {{ shadow_days: {days}, canary_pcts: {pcts}, canary_days: 3,"
        " poll_seconds: 5, stall_timeout_seconds: 120 }",
        encoding="utf-8",
    )

    with pytest.raises(ConfigurationError, match="canary_pcts that rise to 100"):
        load_rollout_config(path)
