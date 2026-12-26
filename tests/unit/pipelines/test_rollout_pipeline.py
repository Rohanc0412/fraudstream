"""Tests for the rollout flow with fake metrics, a fake Redis and Postgres and MLflow in memory."""

from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event
from typing import Any, Self
from unittest.mock import Mock

import pytest
from fakeredis import FakeRedis

from fraudstream.exceptions import ClockNotStartedError, ConfigurationError, ModelRegistryError
from fraudstream.monitoring.rollout_health import StepMetrics
from fraudstream.pipelines import rollout_pipeline as pipeline
from fraudstream.pipelines.event_time_schedule import SELECT_EVENT_SPAN
from fraudstream.pipelines.rollout_pipeline import INSERT_EVENT, load_rollout_config
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION
from fraudstream.serving.model_router import read_rollout_controls
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("prefect_server")]

START = datetime(2020, 9, 2, tzinfo=UTC)
HALF_DAY = timedelta(hours=12)
CONFIG = load_rollout_config()
HEALTHY = StepMetrics(9_000, 1_000, 0.1, 10_000, 0.004, 0.006, 0.04, 0.042, 0.0)
TOO_MANY_DECLINES = HEALTHY._replace(challenger_decline_rate=0.5)


class World:
    """The services around the rollout. Event time moves half a day at every look at it."""

    def __init__(self) -> None:
        """Start with champion 3, challenger 4 and all traffic at the champion."""
        self.now: datetime | None = START
        self.events: list[tuple[Any, ...]] = []
        self.controls_at_event: list[tuple[int, bool]] = []
        self.redis = FakeRedis(decode_responses=True)
        self.aliases = {CHAMPION: "3", CHALLENGER: "4"}
        self.registry = Mock()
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
        self.now += HALF_DAY
        latest = self.now
        return Mock(fetchone=lambda: (START, latest))

    def steps(self) -> list[tuple[str, int, str]]:
        """Step, share and result of every row."""
        return [(step, pct, result) for _, _, step, pct, _, result in self.events]


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch, settings: Settings) -> World:
    """Services that the flow finds instead of the real ones."""
    world = World()
    monkeypatch.setattr(pipeline, "Settings", lambda: settings)
    monkeypatch.setattr(pipeline, "select_server", lambda _: world.registry)
    monkeypatch.setattr(pipeline, "create_postgres_connection", lambda _: world)
    monkeypatch.setattr(pipeline, "create_redis_client", lambda _: world.redis)
    monkeypatch.setattr(pipeline, "sim_clock", SimClock())
    monkeypatch.setattr(
        pipeline, "load_rollout_config", lambda: CONFIG._replace(poll_seconds=0.001)
    )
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

    started = [time for time, *_, result in world.events if result == "started"]
    checked = [time for time, *_, result in world.events if result in {"passed", "completed"}]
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
    assert [result for *_, result in world.steps()[-2:]] == ["failed", "stopped"]
    assert world.steps()[-1] == ("stop", 0, "stopped")
    details = world.events[-2][4].obj
    assert details["problems"] == ["decline_rate"]
    assert details["challenger_decline_rate"] == 0.5
    assert world.aliases[CHAMPION] == "3"
    assert read_rollout_controls(world.redis) == (0, False)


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
    assert world.aliases[CHAMPION] == "3"
    assert read_rollout_controls(world.redis) == (0, False)


@pytest.mark.parametrize("error", [RuntimeError("Postgres is away"), KeyboardInterrupt()])
def test_rollout_error_gives_traffic_back_to_champion_and_raises(
    world: World, monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    use_metrics(monkeypatch, HEALTHY, HEALTHY)
    monkeypatch.setattr(pipeline, "check_health", Mock(side_effect=[True, error]))

    with pytest.raises(type(error)):
        pipeline.rollout_pipeline("watched")

    assert world.steps()[-1] == ("stop", 0, "stopped")
    assert world.aliases[CHAMPION] == "3"
    assert read_rollout_controls(world.redis) == (0, False)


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
    flow = Mock()
    monkeypatch.setattr(pipeline, "rollout_pipeline", flow)

    pipeline.main(["--model-name", "other"])

    flow.assert_called_once_with("other")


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
        f"steps: {{ shadow_days: {days}, canary_pcts: {pcts}, canary_days: 3, poll_seconds: 5 }}",
        encoding="utf-8",
    )

    with pytest.raises(ConfigurationError, match="canary_pcts that rise to 100"):
        load_rollout_config(path)
