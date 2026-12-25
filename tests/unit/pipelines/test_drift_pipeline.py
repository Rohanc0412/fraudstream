"""Tests for the drift pipeline, with Postgres in memory and offline MLflow and Prefect stores."""

import math
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple, Self
from unittest.mock import Mock

import mlflow
import numpy as np
import pandas as pd
import pytest
from mlflow import MlflowClient

from fraudstream.exceptions import ModelRegistryError
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import FEATURE_NAMES
from fraudstream.monitoring.drift_detector import (
    DRIFT_REFERENCE_PATH,
    DriftReference,
    load_drift_config,
    write_reference,
)
from fraudstream.monitoring.metrics import DRIFT_REGISTRY
from fraudstream.pipelines import drift_pipeline as pipeline
from fraudstream.registry.model_aliases import ModelAliases
from fraudstream.settings import Settings

pytestmark = pytest.mark.unit

CONFIG = load_drift_config()
WINDOW = timedelta(days=CONFIG.drift_window_days)
START = datetime(2019, 2, 1, tzinfo=UTC)


class Row(NamedTuple):
    """The columns of a decision that the pipeline reads."""

    ts: datetime
    features: dict[str, Any]
    score: float
    model_version: str


class FakeConnection:
    """Answers the query of the pipeline from a list."""

    def __init__(self, rows: list[Row]) -> None:
        """Fill the table."""
        self.rows = rows

    def __enter__(self) -> Self:
        """Open."""
        return self

    def __exit__(self, *_: object) -> None:
        """Close."""

    def execute(self, query: str, parameters: tuple[datetime, ...]) -> Mock:
        """Run a query."""
        assert query == pipeline.SELECT_WINDOW
        start, end = parameters
        found = [tuple(row[1:]) for row in self.rows if start <= row.ts < end]
        return Mock(fetchall=lambda: found)


def read_gauge(name: str, **labels: str) -> float | None:
    """Read a drift gauge."""
    return DRIFT_REGISTRY.get_sample_value(name, labels)


@pytest.fixture(scope="module")
def table(clean: pd.DataFrame) -> pd.DataFrame:
    """Feature table of the fixture."""
    return compute_feature_table(clean)


@pytest.fixture(scope="module")
def rows(table: pd.DataFrame) -> list[Row]:
    """Decisions of version 1 for one window."""
    is_in_window = (table["ts"] >= START) & (table["ts"] < START + WINDOW)
    window = table[is_in_window]
    records = window[list(FEATURE_NAMES)].to_dict("records")
    scores = make_scores(len(window))
    return [
        Row(ts.to_pydatetime(), features, score, "1")
        for ts, features, score in zip(window["ts"], records, scores.tolist(), strict=True)
    ]


def make_scores(count: int) -> np.ndarray:
    """Made-up fraud scores, most of them close to 0."""
    return np.random.default_rng(42).beta(0.1, 10, size=count)


def create_champion(client: MlflowClient, name: str) -> str:
    """Register version 1 of a model, make it the champion and return the ID of its run."""
    with mlflow.start_run() as run:
        pass
    client.create_registered_model(name)
    client.create_model_version(name, f"runs:/{run.info.run_id}/model", run.info.run_id)
    ModelAliases(client, name).promote("1")
    return run.info.run_id


@pytest.fixture(scope="module")
def champion(
    table: pd.DataFrame, offline_client: MlflowClient, tmp_path_factory: pytest.TempPathFactory
) -> str:
    """Name of a model whose champion was trained on the rows before the window."""
    folder = tmp_path_factory.mktemp("reference")
    train = table.loc[table["ts"] < START, list(FEATURE_NAMES)]
    write_reference(DriftReference(train, make_scores(5_000)), folder)
    run_id = create_champion(offline_client, "with-reference")
    offline_client.log_artifacts(run_id, str(folder), DRIFT_REFERENCE_PATH)
    return "with-reference"


@pytest.fixture
def run_flow(
    monkeypatch: pytest.MonkeyPatch,
    settings: Settings,
    offline_client: MlflowClient,
    prefect_server: None,  # noqa: ARG001 - requested for its server
) -> Callable[[list[Row], str], None]:
    """Runs the flow for the window from START, on the given decisions and model."""

    def run(rows: list[Row], model_name: str) -> None:
        monkeypatch.setattr(pipeline, "Settings", lambda: settings)
        monkeypatch.setattr(pipeline, "select_server", lambda _: offline_client)
        monkeypatch.setattr(pipeline, "create_postgres_connection", lambda _: FakeConnection(rows))
        pipeline.drift_pipeline(START, START + WINDOW, model_name=model_name)

    return run


def test_drift_pipeline_exports_drift_of_window(
    run_flow: Callable[[list[Row], str], None], rows: list[Row], champion: str
) -> None:
    tripled = [
        row._replace(features={**row.features, "amt": row.features["amt"] * 3}) for row in rows
    ]

    run_flow(tripled, champion)

    assert read_gauge("feature_drift", feature="amt") >= CONFIG.feature_threshold
    assert read_gauge("feature_drift", feature="hour") < CONFIG.feature_threshold
    assert read_gauge("drift_share") >= 1 / len(FEATURE_NAMES)
    assert read_gauge("score_psi") < 0.1
    assert read_gauge("drift_measured_at_seconds") == (START + WINDOW).timestamp()


def test_drift_pipeline_scores_of_other_version_give_no_score_psi(
    run_flow: Callable[[list[Row], str], None], rows: list[Row], champion: str
) -> None:
    run_flow([row._replace(model_version="7") for row in rows], champion)

    assert math.isnan(read_gauge("score_psi"))
    assert not math.isnan(read_gauge("drift_share"))


def test_drift_pipeline_too_few_decisions_clears_gauges(
    run_flow: Callable[[list[Row], str], None], rows: list[Row], champion: str
) -> None:
    run_flow(rows, champion)
    assert read_gauge("feature_drift", feature="amt") is not None

    run_flow(rows[: CONFIG.min_window_rows - 1], champion)

    assert math.isnan(read_gauge("drift_share"))
    assert math.isnan(read_gauge("score_psi"))
    assert read_gauge("feature_drift", feature="amt") is None


def test_drift_pipeline_champion_without_reference_raises(
    run_flow: Callable[[list[Row], str], None], rows: list[Row], offline_client: MlflowClient
) -> None:
    create_champion(offline_client, "without-reference")

    with pytest.raises(ModelRegistryError, match="version 1 has no drift_reference"):
        run_flow(rows, "without-reference")


def test_drift_pipeline_without_champion_raises(
    run_flow: Callable[[list[Row], str], None], offline_client: MlflowClient
) -> None:
    offline_client.create_registered_model("empty")

    with pytest.raises(ModelRegistryError, match="has no champion"):
        run_flow([], "empty")


def test_main_starts_exporter_and_follows_decisions(monkeypatch: pytest.MonkeyPatch) -> None:
    serve, follow = Mock(), Mock()
    monkeypatch.setattr(pipeline, "serve_drift_metrics", serve)
    monkeypatch.setattr(pipeline, "follow_until_stopped", follow)

    pipeline.main(["--model-name", "other"])

    serve.assert_called_once_with()
    window, run, poll_seconds = follow.call_args.args
    assert (window, poll_seconds) == (WINDOW, CONFIG.poll_seconds)
    assert run.keywords == {"model_name": "other"}
