"""Tests for the label pipeline, with the answers of Postgres in memory and an offline Prefect."""

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, Mock

import pytest
from mlflow.exceptions import MlflowException

from fraudstream.exceptions import ModelRegistryError
from fraudstream.monitoring.label_join import (
    COUNT_RELEASED,
    SELECT_JOINED,
    load_live_performance_config,
)
from fraudstream.monitoring.metrics import LABEL_REGISTRY
from fraudstream.pipelines import label_pipeline as pipeline
from fraudstream.registry.model_loader import Baseline
from fraudstream.settings import Settings

pytestmark = pytest.mark.unit

CONFIG = load_live_performance_config()
NOW = datetime(2019, 3, 1, tzinfo=UTC)


def test_label_pipeline_exports_metrics_of_window_until_now(
    monkeypatch: pytest.MonkeyPatch,
    settings: Settings,
    prefect_server: None,  # noqa: ARG001 - requested for its server
) -> None:
    joined = [
        (True, 0.9, "decline", 70.0, "4"),
        (True, 0.2, "approve", 5.0, "3"),
        (False, 0.1, "approve", 9.0, "3"),
    ]
    answers = {
        COUNT_RELEASED: Mock(fetchone=lambda: (12,)),
        SELECT_JOINED: Mock(fetchall=lambda: joined),
    }
    connection = MagicMock()
    connection.__enter__.return_value = connection
    connection.execute.side_effect = lambda query, _: answers[query]
    monkeypatch.setattr(pipeline, "Settings", lambda: settings)
    monkeypatch.setattr(pipeline, "create_postgres_connection", lambda _: connection)

    monkeypatch.setattr(pipeline, "select_server", Mock())
    load = Mock(return_value=Baseline("3", 0.95))
    monkeypatch.setattr(pipeline, "load_baseline", load)

    pipeline.label_pipeline(NOW, "watched")

    asked = {call.args[0]: call.args[1] for call in connection.execute.call_args_list}
    assert asked == {
        COUNT_RELEASED: (NOW,),
        SELECT_JOINED: (NOW - timedelta(days=CONFIG.window_days), NOW),
    }
    names = ("live_pr_auc", "capture_rate", "fraud_dollars_caught", "labels_released")
    assert [LABEL_REGISTRY.get_sample_value(name) for name in names] == [1.0, 0.5, 70.0, 12.0]
    assert LABEL_REGISTRY.get_sample_value("fraud_in_window") == 2
    assert LABEL_REGISTRY.get_sample_value("capture_rate_baseline") == 0.95
    by_version = [
        LABEL_REGISTRY.get_sample_value("capture_rate_by_version", {"model_version": version})
        for version in ("3", "4")
    ]
    assert by_version == [0.0, 1.0]
    assert load.call_args.args[1] == "watched"
    assert LABEL_REGISTRY.get_sample_value("live_measured_at_seconds") == NOW.timestamp()


@pytest.mark.parametrize("error", [ModelRegistryError("no champion"), MlflowException("away")])
def test_load_capture_baseline_unavailable_is_unknown(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    monkeypatch.setattr(pipeline, "load_baseline", Mock(side_effect=error))

    assert pipeline.load_capture_baseline.fn(Mock(), "watched") is None


def test_main_starts_exporter_and_runs_at_end_of_every_day(monkeypatch: pytest.MonkeyPatch) -> None:
    serve, follow, flow = Mock(), Mock(), Mock()
    monkeypatch.setattr(pipeline, "serve_label_metrics", serve)
    monkeypatch.setattr(pipeline, "follow_until_stopped", follow)
    monkeypatch.setattr(pipeline, "label_pipeline", flow)

    pipeline.main(["--model-name", "other"])

    serve.assert_called_once_with()
    window, run, poll_seconds = follow.call_args.args
    assert (window, poll_seconds) == (timedelta(days=1), CONFIG.poll_seconds)
    run(NOW - window, NOW)
    flow.assert_called_once_with(NOW, "other")
