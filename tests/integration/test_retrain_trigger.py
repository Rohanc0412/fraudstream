"""Integration test: the real flows, gauges, Postgres and MLflow lead to a retraining, or do not."""

import socket
from collections.abc import Callable, Iterator
from datetime import date, datetime, timedelta
from functools import partial
from pathlib import Path
from unittest.mock import Mock

import mlflow
import pandas as pd
import psycopg
import pytest
import yaml
from mlflow import MlflowClient
from prefect.testing.utilities import prefect_test_harness
from psycopg.types.json import Jsonb

from fraudstream.clients.postgres import apply_migrations, create_postgres_connection
from fraudstream.data.time_split import RecentWindow
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import FEATURE_NAMES, select_model_inputs
from fraudstream.monitoring import metrics
from fraudstream.monitoring.drift_detector import (
    load_drift_config,
)
from fraudstream.monitoring.retrain_trigger import (
    GaugeReader,
    RetrainTrigger,
    load_baseline,
    load_trigger_config,
)
from fraudstream.pipelines import training_pipeline as training
from fraudstream.pipelines.drift_pipeline import drift_pipeline
from fraudstream.pipelines.label_pipeline import label_pipeline
from fraudstream.registry.model_aliases import ModelAliases
from fraudstream.registry.model_loader import LoadedModel, load_version, score
from fraudstream.serving.model_router import decide
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock
from fraudstream.simulation.drift_injectors import (
    TACTIC_SHIFT,
    inject_rows,
    load_injection_config,
)
from fraudstream.streaming.scoring_consumer import INSERT_DECISION
from fraudstream.streaming.transaction_replayer import load_label_delay, write_labels
from fraudstream.training.thresholds import capture_rate
from fraudstream.training.train_baseline import fit_model

pytestmark = pytest.mark.integration

START = date(2019, 1, 1)
INJECT_START = date(2019, 1, 15)
WEEK = timedelta(days=load_drift_config().drift_window_days)
# Each covers labels too: the first ones are released on day 30.
CHECKED_WEEKS = (5, 6, 7, 8)
# The fixture has too few labelled days for the lengths in config/model.yaml.
SHORT_WINDOW = RecentWindow(window_months=1, val_days=5, holdout_days=5)

type Watch = Callable[[pd.DataFrame, Callable[[datetime], object]], list[datetime]]


@pytest.fixture(scope="module")
def champion(clean: pd.DataFrame, model_name: str) -> LoadedModel:
    """A champion trained on the clean fixture, with its drift reference and capture rate."""
    client = MlflowClient()
    table = compute_feature_table(clean)
    booster = fit_model(select_model_inputs(table), table["is_fraud"], {"num_boost_round": 30})
    scores = score(booster, table)
    tags = {"decline_threshold": "0.2", "review_threshold": "0.1"}
    tags["capture_rate"] = str(capture_rate(table["is_fraud"], scores, 0.1))
    experiment = client.get_experiment_by_name(model_name)
    assert experiment is not None
    with mlflow.start_run(experiment_id=experiment.experiment_id):
        training.save_drift_reference.fn(table, scores, max_rows=10_000, seed=42)
        version = training.register.fn(booster, model_name, tags)
    ModelAliases(client, model_name).promote(version)
    return load_version(client, model_name, version)


@pytest.fixture
def connection(temporary_schema: Settings) -> Iterator[psycopg.Connection]:
    """Connection to empty tables of its own."""
    with create_postgres_connection(temporary_schema) as connection:
        apply_migrations(connection)
        connection.commit()
        yield connection


@pytest.fixture(scope="module")
def prefect_server() -> Iterator[None]:
    """A Prefect server with a temporary database, so runs stay out of the developer's own."""
    with prefect_test_harness():
        yield


@pytest.fixture(scope="module")
def ports(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Serves the gauges of both pipelines on free ports; the file names them."""
    with socket.socket() as first, socket.socket() as second:
        for probe in (first, second):
            probe.bind(("127.0.0.1", 0))
        names = {
            metrics.DRIFT_PORT: first.getsockname()[1],
            metrics.LABEL_PORT: second.getsockname()[1],
        }
    path = tmp_path_factory.mktemp("ports") / "monitoring.yaml"
    path.write_text(yaml.safe_dump({"metrics": names}), encoding="utf-8")
    metrics.serve_drift_metrics(path)
    metrics.serve_label_metrics(path)
    return path


def store_decisions(
    connection: psycopg.Connection, table: pd.DataFrame, model: LoadedModel
) -> None:
    """Store what the scorer would decide."""
    decisions = [
        (trans_num, ts, Jsonb(features), points, decide(points, model), model.version, "champion")
        for trans_num, ts, features, points in zip(
            table["trans_num"],
            table["ts"],
            table[list(FEATURE_NAMES)].to_dict("records"),
            score(model.booster, table).tolist(),
            strict=True,
        )
    ]
    with connection.transaction(), connection.cursor() as cursor:
        cursor.executemany(INSERT_DECISION, decisions)


@pytest.fixture
def watch(
    connection: psycopg.Connection,
    champion: LoadedModel,
    model_name: str,
    ports: Path,
    prefect_server: None,  # noqa: ARG001 - requested for its server
) -> Watch:
    """Lets the pipelines and the trigger follow a stream, and returns when the trigger fired."""

    def run(transactions: pd.DataFrame, retrain: Callable[[datetime], object]) -> list[datetime]:
        write_labels(connection, transactions, load_label_delay())
        store_decisions(connection, compute_feature_table(transactions), champion)
        baseline = partial(load_baseline, MlflowClient(), model_name)
        trigger = RetrainTrigger(connection, baseline, load_trigger_config(), retrain, SimClock())
        reader = GaugeReader(ports)
        start = pd.Timestamp(START, tz="UTC").to_pydatetime()
        fired_at = []
        for week in CHECKED_WEEKS:
            end = start + week * WEEK
            drift_pipeline(end - WEEK, end, model_name=model_name)
            label_pipeline(end)
            if trigger.check(reader.read()):
                fired_at.append(end)
        return fired_at

    return run


def test_trigger_four_clean_weeks_never_fires(
    clean: pd.DataFrame, connection: psycopg.Connection, watch: Watch
) -> None:
    retrain = Mock()

    fired_at = watch(clean, retrain)

    assert fired_at == []
    retrain.assert_not_called()
    assert connection.execute("SELECT count(*) FROM retrain_triggers").fetchone() == (0,)
    # The capture rate was known and compared, not merely missing.
    fraud_count = metrics.LABEL_REGISTRY.get_sample_value("fraud_in_window")
    assert fraud_count is not None
    assert fraud_count >= load_trigger_config().min_fraud


def test_trigger_tactic_shift_fires_on_capture_rate_and_retrains(
    clean: pd.DataFrame,
    connection: psycopg.Connection,
    watch: Watch,
    champion: LoadedModel,
    model_name: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = load_injection_config()
    shifted = inject_rows(TACTIC_SHIFT, clean, clean, INJECT_START, config)
    input_path = tmp_path / "transactions.parquet"
    clean.to_parquet(input_path, index=False)
    # Keeps the run out of the developer's experiment.
    model_config = training.load_model_config()._replace(experiment_name=model_name)
    monkeypatch.setattr(training, "load_model_config", lambda: model_config)
    monkeypatch.setattr(training, "load_recent_window", lambda: SHORT_WINDOW)
    gate = Mock(wraps=training.gate)
    monkeypatch.setattr(training, "gate", gate)
    new_versions = []

    def retrain(now: datetime) -> None:
        new_versions.append(
            training.training_pipeline(
                input_path, tmp_path / "features", "fixture", 1, model_name=model_name, now=now
            )
        )

    fired_at = watch(shifted, retrain)

    rows = connection.execute(
        "SELECT fired_at, signals, drift_share, capture_rate, capture_baseline, model_version"
        " FROM retrain_triggers"
    ).fetchall()
    ((time, signals, drift_share, live_rate, baseline, version),) = rows
    assert [time] == fired_at
    assert signals == ["capture_rate"]
    assert drift_share <= load_drift_config().share_alert_threshold
    assert live_rate < 0.8 * baseline
    assert version == champion.version
    days_to_fire = (time - pd.Timestamp(INJECT_START, tz="UTC")).days
    assert load_label_delay().days < days_to_fire <= 2 * load_label_delay().days
    ((new_version),) = new_versions
    client = MlflowClient()
    run = client.get_run(client.get_model_version(model_name, new_version).run_id)
    assert run.info.status == "FINISHED"
    assert run.data.params["split_profile"] == "recent"
    assert run.data.params["retrained_at"] == time.isoformat()
    # The gate judges on the latest days with released labels, as they were on the stream.
    gated = gate.call_args.args[2]
    labelled_until = pd.Timestamp(time) - load_label_delay()
    is_recent = shifted["ts"].between(
        labelled_until - pd.Timedelta(days=SHORT_WINDOW.holdout_days), labelled_until
    )
    assert gated["ts"].tolist() == shifted.loc[is_recent, "ts"].tolist()
    assert gated["amt"].tolist() == shifted.loc[is_recent, "amt"].tolist()
