"""Tests for the retrain trigger, with the gauges, the registry and Postgres in memory."""

import signal
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event
from typing import Self
from unittest.mock import Mock, call

import pytest
import yaml

from fraudstream.exceptions import ConfigurationError
from fraudstream.monitoring import retrain_trigger
from fraudstream.monitoring.alert_webhook import load_webhook_port
from fraudstream.monitoring.drift_detector import load_drift_config
from fraudstream.monitoring.metrics import (
    DRIFT_PORT,
    LABEL_PORT,
    MONITORING_CONFIG_PATH,
    TRIGGER_PORT,
)
from fraudstream.monitoring.retrain_trigger import (
    INSERT_TRIGGER,
    SELECT_LATEST_TRIGGER,
    GaugeReader,
    RetrainTrigger,
    find_signals,
    load_trigger_config,
)
from fraudstream.registry.model_loader import Baseline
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


@pytest.mark.parametrize(
    ("challenger", "is_rolled_out"), [("4", True), ("3", False), (None, False)]
)
def test_retrain_and_roll_out_starts_rollout_only_after_gate_pass(
    monkeypatch: pytest.MonkeyPatch, challenger: str | None, is_rolled_out: bool
) -> None:
    rollout, stop, client = Mock(), Event(), Mock()
    client.get_registered_model.return_value.aliases = (
        {} if challenger is None else {"challenger": challenger}
    )
    monkeypatch.setattr(retrain_trigger, "training_pipeline", Mock(return_value="4"))
    monkeypatch.setattr(retrain_trigger, "rollout_pipeline", rollout)

    retrain_trigger.retrain_and_roll_out(client, "watched", stop, START)

    assert rollout.call_args_list == ([call("watched", stop)] if is_rolled_out else [])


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
    serve = Mock()
    monkeypatch.setattr(retrain_trigger, "serve_alert_webhook", serve)
    serve_metrics = Mock()
    monkeypatch.setattr(retrain_trigger, "serve_rollout_metrics", serve_metrics)
    monkeypatch.setattr(retrain_trigger, "training_pipeline", flow)
    monkeypatch.setattr(retrain_trigger.signal, "signal", handlers.__setitem__)
    monkeypatch.setattr(GaugeReader, "read", lambda _: make_gauges(capture_rate=0.1))

    retrain_trigger.main(["--model-name", "other"])

    flow.assert_called_once_with(model_name="other", now=START)
    serve.assert_called_once_with(load_webhook_port())
    serve_metrics.assert_called_once_with(TRIGGER_PORT)
    assert len(connection.rows) == 1
    assert set(handlers) == {signal.SIGTERM, signal.SIGINT}
