"""Integration test: the drift pipeline reads real decisions and a real MLflow artifact."""

import json
from datetime import timedelta
from pathlib import Path
from threading import Event
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pytest
from prefect.testing.utilities import prefect_test_harness

from fraudstream.clients.mlflow import select_server
from fraudstream.clients.postgres import apply_migrations, create_postgres_connection
from fraudstream.data.event_models import DecisionEvent
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import FEATURE_NAMES
from fraudstream.monitoring.drift_detector import (
    DRIFT_REFERENCE_PATH,
    DriftReference,
    load_drift_config,
    write_reference,
)
from fraudstream.monitoring.metrics import DRIFT_REGISTRY
from fraudstream.pipelines.drift_pipeline import drift_pipeline
from fraudstream.pipelines.event_time_schedule import SELECT_EVENT_SPAN, follow_decisions
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock
from tests.fixtures.stored_decisions import insert_decisions

pytestmark = pytest.mark.integration

WINDOW = timedelta(days=load_drift_config().drift_window_days)


def test_follow_decisions_exports_drift_of_stored_window(
    clean: pd.DataFrame, temporary_schema: Settings, model_name: str, tmp_path: Path
) -> None:
    table = compute_feature_table(clean)
    end = table["ts"].min() + WINDOW
    # One decision after the window, so that the window has passed.
    stored = table.head(int((table["ts"] < end).sum()) + 1)
    window = stored.iloc[:-1]
    scores = np.random.default_rng(42).beta(0.1, 10, size=len(stored))
    client = select_server(temporary_schema)
    write_reference(DriftReference(window[list(FEATURE_NAMES)], scores[:-1]), tmp_path)
    run_id = client.get_model_version(model_name, "1").run_id
    client.log_artifacts(run_id, str(tmp_path), DRIFT_REFERENCE_PATH)

    # JSON made by pandas, because its number types are unknown to the json module.
    features = json.loads(
        stored[list(FEATURE_NAMES)].to_json(orient="records", double_precision=15)
    )
    decisions = [
        DecisionEvent(
            trans_num=trans_num,
            ts=ts,
            features=values,
            score=score,
            decision="approve",
            model_version="1",
            model_role="champion",
        )
        for trans_num, ts, values, score in zip(
            stored["trans_num"], stored["ts"], features, scores.tolist(), strict=True
        )
    ]
    runs = Mock(side_effect=lambda *times: drift_pipeline(*times, model_name=model_name))
    stop = Event()
    with prefect_test_harness(), create_postgres_connection(temporary_schema) as connection:
        apply_migrations(connection)
        insert_decisions(connection, decisions)
        plan = connection.execute(f"EXPLAIN {SELECT_EVENT_SPAN}").fetchall()
        connection.commit()

        # Ends after one look at the table.
        one_look = Mock(is_set=stop.is_set, wait=lambda _: stop.set())
        follow_decisions(connection, SimClock(), WINDOW, runs, 1, one_look)

    runs.assert_called_once_with(end - WINDOW, end)
    assert DRIFT_REGISTRY.get_sample_value("drift_share") == 0
    assert DRIFT_REGISTRY.get_sample_value("score_psi") == pytest.approx(0)
    assert "decisions_ts" in str(plan)
