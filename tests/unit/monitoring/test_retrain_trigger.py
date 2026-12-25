"""Tests for the retrain trigger, with the gauges, the registry and Postgres in memory."""

import signal
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Self
from unittest.mock import Mock

import pytest
import yaml
from mlflow import MlflowClient

from fraudstream.exceptions import ConfigurationError, ModelRegistryError
from fraudstream.monitoring import retrain_trigger
from fraudstream.monitoring.drift_detector import load_drift_config
from fraudstream.monitoring.metrics import DRIFT_PORT, LABEL_PORT, MONITORING_CONFIG_PATH
from fraudstream.monitoring.retrain_trigger import (
    INSERT_TRIGGER,
    SELECT_LATEST_TRIGGER,
    Baseline,
    GaugeReader,
    RetrainTrigger,
    find_signals,
    load_baseline,
    load_trigger_config,
)
from fraudstream.registry.model_aliases import ModelAliases
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock

pytestmark = pytest.mark.unit

CONFIG = load_trigger_config()
BASELINE = Baseline("3", 0.95)
LOWEST_CAPTURE = (1 - CONFIG.max_capture_drop) * BASELINE.capture_rate
START = datetime(2020, 9, 2, tzinfo=UTC)
DAY = timedelta(days=1)
COOLDOWN = timedelta(days=CONFIG.cooldown_days)
CLEAN = {"drift_share": 0.33, "score_psi": 0.01, "capture_rate": 0.95, "fraud_in_window": 300}


class FakeConnection:
    """The retrain_triggers table in memory."""

    def __init__(self) -> None:
        """Start empty."""
        self.rows: list[tuple[object, ...]] = []

    def __enter__(self) -> Self:
        """Open."""
        return self

    def __exit__(self, *_: object) -> None:
        """Close."""

    def transaction(self) -> nullcontext[None]:
        """No transactions."""
        return nullcontext()

    def execute(self, query: str, parameters: tuple[object, ...]) -> Mock:
        """Run a query."""
        if query == INSERT_TRIGGER:
            self.rows.append(parameters)
            return Mock()
        assert query == SELECT_LATEST_TRIGGER
        (now,) = parameters
        latest = max((row[0] for row in self.rows if row[0] <= now), default=None)
        return Mock(fetchone=lambda: (latest,))


def make_gauges(now: datetime = START, **values: float) -> dict[str, float]:
    """Gauges of both pipelines, measured at the same event time."""
    times = dict.fromkeys(retrain_trigger.TIME_GAUGES.values(), now.timestamp())
    return {**CLEAN, **times, **values}


def make_trigger(connection: FakeConnection, retrain: Mock) -> RetrainTrigger:
    """A trigger that has seen nothing yet, as after a start of the process."""
    return RetrainTrigger(connection, lambda: BASELINE, CONFIG, retrain, SimClock())


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("drift_share", CONFIG.max_drift_share + 0.01),
        ("score_psi", CONFIG.max_score_psi + 0.01),
        ("capture_rate", LOWEST_CAPTURE - 0.01),
    ],
)
def test_check_each_signal_alone_fires_and_is_recorded(name: str, value: float) -> None:
    connection, retrain = FakeConnection(), Mock()

    has_fired = make_trigger(connection, retrain).check(make_gauges(**{name: value}))

    assert has_fired
    retrain.assert_called_once_with(START)
    values = {**CLEAN, name: value}
    assert connection.rows == [
        (
            *(START, [name], values["drift_share"], values["score_psi"], values["capture_rate"]),
            *(BASELINE.capture_rate, BASELINE.model_version),
        )
    ]


def test_check_clean_metrics_does_not_fire() -> None:
    connection, retrain = FakeConnection(), Mock()
    trigger = make_trigger(connection, retrain)

    fired = [trigger.check(make_gauges(START + day * DAY)) for day in range(28)]

    assert not any(fired)
    assert connection.rows == []
    retrain.assert_not_called()


def test_check_second_signal_waits_for_end_of_cooldown() -> None:
    connection, retrain = FakeConnection(), Mock()
    trigger = make_trigger(connection, retrain)
    times = [START, START + DAY, START + COOLDOWN - DAY, START + COOLDOWN]

    fired = [trigger.check(make_gauges(now, drift_share=0.6)) for now in times]

    assert fired == [True, False, False, True]
    assert [call.args for call in retrain.call_args_list] == [(START,), (START + COOLDOWN,)]


def test_check_cooldown_holds_after_restart() -> None:
    connection, retrain = FakeConnection(), Mock()
    make_trigger(connection, retrain).check(make_gauges(drift_share=0.6))

    has_fired = make_trigger(connection, retrain).check(make_gauges(START + DAY, drift_share=0.6))

    assert not has_fired
    assert len(connection.rows) == 1


def test_check_row_of_later_replay_does_not_suppress() -> None:
    connection, retrain = FakeConnection(), Mock()
    connection.rows = [(START + DAY,)]

    assert make_trigger(connection, retrain).check(make_gauges(drift_share=0.6))


def test_check_same_measurement_is_compared_once() -> None:
    load = Mock(return_value=BASELINE)
    trigger = RetrainTrigger(FakeConnection(), load, CONFIG, Mock(), SimClock())

    for _ in range(3):
        trigger.check(make_gauges())

    load.assert_called_once_with()


def test_check_failed_training_leaves_row() -> None:
    connection = FakeConnection()
    trigger = make_trigger(connection, Mock(side_effect=RuntimeError("training failed")))

    with pytest.raises(RuntimeError, match="training failed"):
        trigger.check(make_gauges(score_psi=1.5))

    assert len(connection.rows) == 1


def test_find_signals_values_at_limits_do_not_fire() -> None:
    gauges = make_gauges(
        drift_share=CONFIG.max_drift_share,
        score_psi=CONFIG.max_score_psi,
        capture_rate=LOWEST_CAPTURE,
    )

    assert find_signals(gauges, BASELINE.capture_rate, CONFIG) == []


def test_find_signals_unknown_values_do_not_fire() -> None:
    assert find_signals({"fraud_in_window": 300}, BASELINE.capture_rate, CONFIG) == []
    assert find_signals({}, BASELINE.capture_rate, CONFIG) == []


@pytest.mark.parametrize(
    ("fraud_count", "signals"),
    [(CONFIG.min_fraud - 1, []), (CONFIG.min_fraud, ["capture_rate"])],
)
def test_find_signals_capture_rate_needs_enough_fraud(fraud_count: int, signals: list[str]) -> None:
    gauges = make_gauges(capture_rate=0.5, fraud_in_window=fraud_count)

    assert find_signals(gauges, BASELINE.capture_rate, CONFIG) == signals


def test_find_signals_returns_every_signal_beyond_its_limit() -> None:
    gauges = make_gauges(drift_share=0.6, score_psi=1.5, capture_rate=0.1)

    signals = find_signals(gauges, BASELINE.capture_rate, CONFIG)

    assert signals == ["drift_share", "score_psi", "capture_rate"]


def test_gauge_reader_goes_on_when_one_pipeline_is_down(monkeypatch: pytest.MonkeyPatch) -> None:
    def fetch(port_name: str, _path: Path) -> dict[str, float]:
        if port_name == DRIFT_PORT:
            raise ConnectionRefusedError
        assert port_name == LABEL_PORT
        return {"capture_rate": 0.9}

    logger = Mock()
    monkeypatch.setattr(retrain_trigger, "fetch_pipeline_gauges", fetch)
    monkeypatch.setattr(retrain_trigger, "get_logger", lambda _: logger)
    reader = GaugeReader()

    assert [reader.read(), reader.read()] == [{"capture_rate": 0.9}] * 2
    logger.warning.assert_called_once()


@pytest.fixture
def model_name(offline_client: MlflowClient, request: pytest.FixtureRequest) -> str:
    """A registered model without versions."""
    offline_client.create_registered_model(request.node.name)
    return str(request.node.name)


def create_champion(client: MlflowClient, model_name: str, tags: dict[str, str]) -> None:
    """Give a model a champion that has only tags."""
    version = client.create_model_version(model_name, "file:///unused", tags=tags).version
    ModelAliases(client, model_name).promote(str(version))


def test_load_baseline_reads_tag_of_current_champion(
    offline_client: MlflowClient, model_name: str
) -> None:
    create_champion(offline_client, model_name, {"capture_rate": "0.98"})
    create_champion(offline_client, model_name, {"capture_rate": "0.91"})

    assert load_baseline(offline_client, model_name) == Baseline("2", 0.91)


def test_load_baseline_champion_without_tag_raises(
    offline_client: MlflowClient, model_name: str
) -> None:
    create_champion(offline_client, model_name, {})

    with pytest.raises(ModelRegistryError, match="version 1 has no capture_rate"):
        load_baseline(offline_client, model_name)


def test_load_baseline_without_champion_raises(
    offline_client: MlflowClient, model_name: str
) -> None:
    with pytest.raises(ModelRegistryError, match="has no champion"):
        load_baseline(offline_client, model_name)


def test_load_trigger_config_uses_alert_threshold_of_drift_pipeline() -> None:
    assert CONFIG.max_drift_share == load_drift_config().share_alert_threshold


@pytest.mark.parametrize(("name", "value"), [("cooldown_days", 0), ("max_capture_drop", 1)])
def test_load_trigger_config_invalid_value_raises(tmp_path: Path, name: str, value: int) -> None:
    content = yaml.safe_load(MONITORING_CONFIG_PATH.read_text(encoding="utf-8"))
    content["retrain_trigger"][name] = value
    path = tmp_path / "monitoring.yaml"
    path.write_text(yaml.safe_dump(content), encoding="utf-8")

    with pytest.raises(ConfigurationError, match="retrain_trigger values"):
        load_trigger_config(path)


def test_main_retrains_watched_model_until_stopped(
    monkeypatch: pytest.MonkeyPatch, settings: Settings
) -> None:
    connection, handlers = FakeConnection(), {}
    flow = Mock(side_effect=lambda **_: handlers[signal.SIGTERM]())
    monkeypatch.setattr(retrain_trigger, "Settings", lambda: settings)
    monkeypatch.setattr(retrain_trigger, "select_server", Mock())
    monkeypatch.setattr(retrain_trigger, "load_baseline", lambda *_: BASELINE)
    monkeypatch.setattr(retrain_trigger, "create_postgres_connection", lambda _: connection)
    monkeypatch.setattr(retrain_trigger, "sim_clock", SimClock())
    monkeypatch.setattr(retrain_trigger, "training_pipeline", flow)
    monkeypatch.setattr(retrain_trigger.signal, "signal", handlers.__setitem__)
    monkeypatch.setattr(GaugeReader, "read", lambda _: make_gauges(capture_rate=0.1))

    retrain_trigger.main(["--model-name", "other"])

    flow.assert_called_once_with(model_name="other", now=START)
    assert len(connection.rows) == 1
    assert set(handlers) == {signal.SIGTERM, signal.SIGINT}
