"""Start a retraining when the live system has drifted or catches less fraud.

A process of its own next to the drift and label pipelines. It reads the gauges that they serve and
computes no metric itself. When it fires, it stores a row in ``retrain_triggers`` and runs the
training pipeline on the latest months of labelled data. If the new version passes the promotion
gate, the rollout pipeline follows. It upholds the event-time rule: the gauges carry the event time
of their values, and the cooldown is counted on a SimClock.

It also logs the alerts that Alertmanager sends (alert_webhook.py), but never acts on them.

Usage: uv run python -m fraudstream.monitoring.retrain_trigger [--model-name NAME]
"""

import argparse
import signal
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from threading import Event
from typing import NamedTuple

import psycopg
import yaml
from mlflow import MlflowClient

from fraudstream.clients.mlflow import select_server
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.exceptions import ConfigurationError
from fraudstream.logging_config import get_logger
from fraudstream.monitoring.alert_webhook import load_webhook_port, serve_alert_webhook
from fraudstream.monitoring.drift_detector import load_drift_config
from fraudstream.monitoring.metrics import (
    DRIFT_PORT,
    LABEL_PORT,
    MONITORING_CONFIG_PATH,
    TRIGGER_PORT,
    fetch_pipeline_gauges,
    serve_rollout_metrics,
)
from fraudstream.pipelines.rollout_pipeline import rollout_pipeline
from fraudstream.pipelines.training_pipeline import training_pipeline
from fraudstream.registry.model_aliases import CHALLENGER, ModelAliases
from fraudstream.registry.model_loader import Baseline, load_baseline
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock, sim_clock
from fraudstream.training.train_baseline import load_model_config

# Signals have the names of the gauges they come from.
DRIFT_SHARE = "drift_share"
SCORE_PSI = "score_psi"
CAPTURE_RATE = "capture_rate"
# Not a signal: the number of frauds behind capture_rate.
FRAUD_IN_WINDOW = "fraud_in_window"
# Event time of the values, by the port of the pipeline that serves them.
TIME_GAUGES = {DRIFT_PORT: "drift_measured_at_seconds", LABEL_PORT: "live_measured_at_seconds"}

# Rows after now belong to an earlier replay.
SELECT_LATEST_TRIGGER = "SELECT max(fired_at) FROM retrain_triggers WHERE fired_at <= %s"
INSERT_TRIGGER = """
    INSERT INTO retrain_triggers
        (fired_at, signals, drift_share, score_psi, capture_rate, capture_baseline, model_version)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
"""

# Called with the event time of the trigger.
type Retrain = Callable[[datetime], object]


class TriggerConfig(NamedTuple):
    """Limits of the trigger from config/monitoring.yaml.

    Attributes:
        max_drift_share: A higher drift_share fires; the alert threshold of the drift pipeline.
        max_score_psi: A higher score_psi fires.
        max_capture_drop: Fires if capture_rate is more than this share below the baseline.
        min_fraud: Fewest frauds for which capture_rate is compared; one missed fraud among three
            says nothing.
        cooldown_days: Days of event time after a trigger in which no other one fires.
        poll_seconds: Real time between two looks at the gauges.
    """

    max_drift_share: float
    max_score_psi: float
    max_capture_drop: float
    min_fraud: int
    cooldown_days: int
    poll_seconds: float


def load_trigger_config(path: Path = MONITORING_CONFIG_PATH) -> TriggerConfig:
    """Read the limits of the trigger.

    Args:
        path: YAML file with the mappings ``retrain_trigger`` and ``drift``.

    Returns:
        The limits.

    Raises:
        ConfigurationError: If a value is not positive, or the capture drop is 1 or more, which no
            capture rate can exceed.
    """
    values = yaml.safe_load(path.read_text(encoding="utf-8"))["retrain_trigger"]
    config = TriggerConfig(load_drift_config(path).share_alert_threshold, **values)
    if min(config) <= 0 or config.max_capture_drop >= 1:
        raise ConfigurationError(
            f"{path} needs retrain_trigger values above 0 and a max_capture_drop below 1"
        )
    return config


def find_signals(
    gauges: dict[str, float], baseline_capture_rate: float, config: TriggerConfig
) -> list[str]:
    """Compare the measured values with their limits.

    Args:
        gauges: Value by name; an unknown value is missing and never fires.
        baseline_capture_rate: The champion's capture rate on holdout.
        config: Limits of the trigger.

    Returns:
        Names of the signals beyond their limit; empty if all is well.
    """
    min_capture_rate = (1 - config.max_capture_drop) * baseline_capture_rate
    has_enough_fraud = gauges.get(FRAUD_IN_WINDOW, 0) >= config.min_fraud
    is_beyond = {
        DRIFT_SHARE: gauges.get(DRIFT_SHARE, 0.0) > config.max_drift_share,
        SCORE_PSI: gauges.get(SCORE_PSI, 0.0) > config.max_score_psi,
        CAPTURE_RATE: has_enough_fraud
        and gauges.get(CAPTURE_RATE, min_capture_rate) < min_capture_rate,
    }
    return [name for name, is_signal in is_beyond.items() if is_signal]


class RetrainTrigger:
    """Checks each new measurement once, and fires at most once per cooldown."""

    def __init__(
        self,
        connection: psycopg.Connection,
        load_current_baseline: Callable[[], Baseline],
        config: TriggerConfig,
        retrain: Retrain,
        clock: SimClock,
    ) -> None:
        """Prepare the trigger.

        Args:
            connection: Open connection to the database with the retrain_triggers table.
            load_current_baseline: Reads the champion's baseline; called for each measurement,
                because the champion can change.
            config: Limits of the trigger.
            retrain: Starts the training and the rollout, and returns when both are over.
            clock: Event-time clock; the measurements advance it.
        """
        self._connection = connection
        self._load_baseline = load_current_baseline
        self._config = config
        self._retrain = retrain
        self._clock = clock
        self._checked_times: list[float | None] = []
        self._logger = get_logger("retrain_trigger")

    def check(self, gauges: dict[str, float]) -> bool:
        """Fire if a new measurement is beyond a limit and no cooldown is running.

        The row is stored before the training starts, so it stays if the training fails.

        Args:
            gauges: Latest values of both pipelines with their TIME_GAUGES.

        Returns:
            Whether it fired.
        """
        times = [gauges.get(name) for name in TIME_GAUGES.values()]
        if times == self._checked_times:
            return False
        for seconds in times:
            if seconds is not None:
                self._clock.advance(datetime.fromtimestamp(seconds, UTC))
        self._checked_times = times

        baseline = self._load_baseline()
        signals = find_signals(gauges, baseline.capture_rate, self._config)
        if not signals:
            return False
        now = self._clock.now()
        values = {name: gauges.get(name) for name in (DRIFT_SHARE, SCORE_PSI, CAPTURE_RATE)}
        details = {
            "fired_at": now.isoformat(),
            "signals": signals,
            **values,
            "capture_baseline": baseline.capture_rate,
            "model_version": baseline.model_version,
        }
        with self._connection.transaction():
            row = self._connection.execute(SELECT_LATEST_TRIGGER, (now,)).fetchone()
            latest = None if row is None else row[0]
            is_cooling_down = latest is not None and now - latest < timedelta(
                days=self._config.cooldown_days
            )
            if not is_cooling_down:
                self._connection.execute(
                    INSERT_TRIGGER,
                    (now, signals, *values.values(), baseline.capture_rate, baseline.model_version),
                )
        if is_cooling_down:
            self._logger.info("suppressed trigger", extra=details)
            return False
        self._logger.warning("fired trigger", extra=details)
        self._retrain(now)
        return True


class GaugeReader:
    """Reads both pipelines, and goes on with one while the other does not run."""

    def __init__(self, path: Path = MONITORING_CONFIG_PATH) -> None:
        """Start without knowing which pipelines run.

        Args:
            path: YAML file with the ports of the pipelines.
        """
        self._path = path
        self._silent_ports: set[str] = set()
        self._logger = get_logger("retrain_trigger")

    def read(self) -> dict[str, float]:
        """Fetch the latest values.

        Returns:
            Value by name; those of a pipeline that does not answer are missing.
        """
        gauges: dict[str, float] = {}
        for port_name in TIME_GAUGES:
            try:
                gauges |= fetch_pipeline_gauges(port_name, self._path)
            except OSError as error:
                # Logged once per outage, not at every look.
                if port_name not in self._silent_ports:
                    self._logger.warning(
                        "cannot read pipeline", extra={"port": port_name, "reason": str(error)}
                    )
                self._silent_ports.add(port_name)
            else:
                self._silent_ports.discard(port_name)
        return gauges


def retrain_and_roll_out(client: MlflowClient, model_name: str, stop: Event, now: datetime) -> None:
    """Train a new version and, if it passes the promotion gate, roll it out.

    Args:
        client: Client for the store that holds the model.
        model_name: Name of the model in the registry.
        stop: Set it to end the rollout without a promotion.
        now: Event time of the trigger.
    """
    version = training_pipeline(model_name=model_name, now=now)
    # Only a version that passed the gate becomes challenger.
    if ModelAliases(client, model_name).get(CHALLENGER) == version:
        rollout_pipeline(model_name, stop)


def main(arguments: Sequence[str] | None = None) -> None:
    """Watch the gauges and retrain when needed, until the process is told to stop.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = argparse.ArgumentParser(description="Retrain when the live system has drifted.")
    parser.add_argument(
        "--model-name",
        default=load_model_config().registered_model_name,
        help="registered model to watch and retrain; default in config/model.yaml",
    )
    options = parser.parse_args(arguments)
    config = load_trigger_config()
    stop = Event()
    for signal_number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signal_number, lambda *_: stop.set())

    settings = Settings()
    client = select_server(settings)
    read_baseline = partial(load_baseline, client, options.model_name)
    read_baseline()  # A champion without one must fail now, not at the first drift.
    serve_alert_webhook(load_webhook_port())
    serve_rollout_metrics(TRIGGER_PORT)
    reader = GaugeReader()
    with create_postgres_connection(settings) as connection:
        trigger = RetrainTrigger(
            connection,
            read_baseline,
            config,
            partial(retrain_and_roll_out, client, options.model_name, stop),
            sim_clock,
        )
        while not stop.is_set():
            trigger.check(reader.read())
            stop.wait(config.poll_seconds)


if __name__ == "__main__":
    main()
